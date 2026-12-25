using Xunit.Abstractions;

namespace KafkaStaticMembership.Tests;

/// <summary>
/// A rolling restart of a consumer group on a real broker: three consumers on six partitions, a producer writing to
/// every partition all the time, and each consumer in turn stopped, down for two seconds and started again. Measured:
/// the rebalance events the two other consumers get, and the longest time a partition goes unread.
/// </summary>
public abstract class RollingRestartTestBase(ITestOutputHelper output) : KafkaTestBase
{
    protected const int SessionTimeoutMs = 10_000;
    protected static readonly TimeSpan Downtime = TimeSpan.FromSeconds(2);

    // Consumers heartbeat every 3 s and learn about a rebalance from the heartbeat response, so each restart starts
    // at a different point of that cycle.
    static readonly TimeSpan[] WaitFirst = [TimeSpan.Zero, TimeSpan.FromMilliseconds(500), TimeSpan.FromMilliseconds(1500)];

    protected ITestOutputHelper Output { get; } = output;

    protected async Task<List<RestartResult>> RollingRestartAsync(string label, bool staticMembership, StopKind stop)
    {
        await using var group = await Group.StartAsync(Bootstrap, staticMembership, SessionTimeoutMs);
        var quietFrom = group.Clock.Elapsed - TimeSpan.FromSeconds(2);
        Output.WriteLine($"{label}: longest gap on any partition with nothing restarting {group.LongestGapMs(Enumerable.Range(0, 6), quietFrom, group.Clock.Elapsed):F0} ms");

        var results = new List<RestartResult>();
        for (var i = 0; i < 3; i++)
        {
            results.Add(await group.RestartAsync(i, stop, Downtime, WaitFirst[i]));
            Output.WriteLine($"{label}: {results[^1]}");
        }
        return results;
    }
}

public class DynamicMembershipRollingRestartTests(ITestOutputHelper output) : RollingRestartTestBase(output)
{
    [Fact]
    public async Task Dynamic_members_closing_cleanly_rebalance_the_others_on_every_restart()
    {
        var results = await RollingRestartAsync("dynamic, Close", staticMembership: false, StopKind.Close);
        Assert.All(results, r => Assert.True(r.OthersRevokedEvents >= 2, r.ToString()));   // both other members, at least once each
    }

    [Fact]
    public async Task Dynamic_members_that_die_without_leaving_stop_the_whole_group_until_the_session_times_out()
    {
        var results = await RollingRestartAsync("dynamic, no Close", staticMembership: false, StopKind.DisposeOnly);
        Assert.All(results, r => Assert.True(r.OthersRevokedEvents >= 2, r.ToString()));
        // The replacement's join starts a rebalance that cannot finish until the dead member's session has expired,
        // and with the default (eager) assignor the others have already given up their partitions by then.
        Assert.All(results, r => Assert.True(r.OtherPartitionsGapMs > 3000, r.ToString()));
    }

    [Fact]
    public async Task With_the_default_session_timeout_one_dead_dynamic_member_and_its_replacement_stop_the_group_for_most_of_45_seconds()
    {
        await using var group = await Group.StartAsync(Bootstrap, staticMembership: false, sessionTimeoutMs: null);
        var result = await group.RestartAsync(0, StopKind.DisposeOnly, Downtime);
        Output.WriteLine($"dynamic, no Close, session.timeout.ms default: {result}");
        Assert.InRange(result.OtherPartitionsGapMs, 30_000, 60_000);
    }
}

public class StaticMembershipRollingRestartTests(ITestOutputHelper output) : RollingRestartTestBase(output)
{
    [Theory]
    [InlineData(StopKind.Close)]
    [InlineData(StopKind.DisposeOnly)]
    public async Task Static_members_restart_without_a_rebalance_whether_they_close_or_not(StopKind stop)
    {
        // The same kind of group on the same broker and in the same process, but nobody restarts. On a busy machine it has gaps too.
        await using var control = await Group.StartAsync(Bootstrap, staticMembership: true, SessionTimeoutMs);
        var controlEvents = control.Members.Sum(m => m!.Events.Count);
        var results = await RollingRestartAsync(stop == StopKind.Close ? "static, Close" : "static, no Close", staticMembership: true, stop);
        var controlGaps = results.Select(r => control.LongestGapMs(Enumerable.Range(0, 6), r.From, r.To)).ToList();
        Output.WriteLine($"control group in the same three periods: longest gap {string.Join(", ", controlGaps.Select(g => $"{g:F0}"))} ms");
        Assert.All(results, r => Assert.Equal(0, r.OthersRevokedEvents + r.OthersAssignedEvents));
        Assert.Equal(controlEvents, control.Members.Sum(m => m!.Events.Count));   // the control group itself was left alone
        Assert.All(results.Zip(controlGaps), x => Assert.True(x.First.OtherPartitionsGapMs < x.Second + 1000, $"{x.First}; control group {x.Second:F0} ms"));
        // Nobody else reads the restarting member's partitions while it is down.
        Assert.All(results, r => Assert.True(r.RestartedPartitionsGapMs >= Downtime.TotalMilliseconds, r.ToString()));
    }

    [Fact]
    public async Task With_the_default_session_timeout_a_static_member_that_never_comes_back_holds_its_partitions_for_about_45_seconds()
    {
        await using var group = await Group.StartAsync(Bootstrap, staticMembership: true, sessionTimeoutMs: null);
        var unread = await group.StopForGoodAsync(2, StopKind.Close);
        Output.WriteLine($"static, Close, session.timeout.ms default: partitions unread for {unread:F0} ms");
        Assert.InRange(unread, 40_000, 60_000);
    }

    [Fact]
    public async Task A_second_consumer_with_the_same_instance_id_fences_the_first()
    {
        await using var group = await Group.StartAsync(Bootstrap, staticMembership: true, SessionTimeoutMs);
        var first = group.Members[0]!;
        var owned = first.Assignment;
        var othersEvents = group.Members.Skip(1).Sum(m => m!.Events.Count);

        var duplicate = group.NewMember(0);          // same group.instance.id while the first is still running
        try
        {
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while ((first.Errors.IsEmpty || duplicate.Assignment.Count == 0) && DateTime.UtcNow < deadline)
                await Task.Delay(100);
            await Task.Delay(TimeSpan.FromSeconds(3));

            Output.WriteLine("first: errors " + string.Join(" | ", first.Errors.Distinct()));
            Output.WriteLine($"duplicate: assignment [{string.Join(",", duplicate.Assignment)}]; errors {string.Join(" | ", duplicate.Errors.Distinct())}");
            Assert.Contains(first.Errors, e => e.StartsWith("FATAL") && e.Contains("FencedInstanceId"));
            Assert.Equal(owned, duplicate.Assignment);                                           // the newcomer takes over the same partitions
            Assert.Equal(othersEvents, group.Members.Skip(1).Sum(m => m!.Events.Count));         // and nobody else notices
        }
        finally { duplicate.Stop(StopKind.DisposeOnly); }
    }
}
