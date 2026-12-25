using Xunit.Abstractions;

namespace KafkaStaticMembership.Tests;

/// <summary>
/// One of three consumers stops and does not come back. How long do its partitions go unread before the other two
/// have them? A dynamic member that closes leaves the group; a static member never does, closed or not, so its
/// partitions wait for session.timeout.ms.
/// </summary>
public class MemberThatNeverComesBackTests(ITestOutputHelper output) : KafkaTestBase
{
    const int SessionTimeoutMs = 10_000;

    [Theory]
    [InlineData(StopKind.Close)]
    [InlineData(StopKind.DisposeOnly)]
    public async Task A_static_member_keeps_its_partitions_until_the_session_times_out(StopKind stop)
    {
        await using var group = await Group.StartAsync(Bootstrap, staticMembership: true, SessionTimeoutMs);
        var unread = await group.StopForGoodAsync(2, stop);
        output.WriteLine($"static, {Label(stop)}, session.timeout.ms {SessionTimeoutMs}: partitions unread for {unread:F0} ms");
        Assert.InRange(unread, 7_000, 20_000);
    }

    [Fact]
    public async Task A_dynamic_member_that_dies_without_closing_also_keeps_them_until_the_session_times_out()
    {
        await using var group = await Group.StartAsync(Bootstrap, staticMembership: false, SessionTimeoutMs);
        var unread = await group.StopForGoodAsync(2, StopKind.DisposeOnly);
        output.WriteLine($"dynamic, no Close, session.timeout.ms {SessionTimeoutMs}: partitions unread for {unread:F0} ms");
        Assert.InRange(unread, 7_000, 20_000);
    }

    // The others learn that a member left from their next heartbeat response, so the wait depends on where in the
    // heartbeat cycle the member closes, and on heartbeat.interval.ms (default 3000).
    [Theory]
    [InlineData(null, 0)]
    [InlineData(null, 1000)]
    [InlineData(null, 2000)]
    [InlineData(1000, 0)]
    public async Task A_dynamic_member_that_closes_hands_its_partitions_over_within_a_heartbeat_interval(int? heartbeatIntervalMs, int waitFirstMs)
    {
        await using var group = await Group.StartAsync(Bootstrap, staticMembership: false, SessionTimeoutMs, heartbeatIntervalMs);
        var unread = await group.StopForGoodAsync(2, StopKind.Close, TimeSpan.FromMilliseconds(waitFirstMs));
        output.WriteLine($"dynamic, Close, heartbeat.interval.ms {heartbeatIntervalMs?.ToString() ?? "default"}, closed {waitFirstMs} ms later in the cycle: partitions unread for {unread:F0} ms");
        Assert.InRange(unread, 0, (heartbeatIntervalMs ?? 3000) + 1500);
    }

    static string Label(StopKind stop) => stop == StopKind.Close ? "Close" : "no Close";
}
