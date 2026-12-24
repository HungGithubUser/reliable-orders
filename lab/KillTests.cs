using Xunit.Abstractions;

namespace D11.KafkaFlowTests;

// Question 1. 8,000 messages (24,000 for the kills after a commit) in one partition, 100 keys, 10 workers, handlers of 5 to 50 ms, commit interval 5 s (default).
// The process gets SIGKILL several times in a row; the last one finishes the topic. Two moments: three kills at random, 6 to 10 s after its first message, and
// twelve kills right after a commit. Only the second can show a commit that ran past an unfinished message: such a gap closes within half a second.
public sealed class KillTests(KafkaFixture kafka, ITestOutputHelper output) : IClassFixture<KafkaFixture>
{

    [Fact] public Task Kafkaflow_killed_three_times() => RunAsync("kill kafkaflow", "kafkaflow", 3);
    [Fact] public Task Kafkaflow_killed_right_after_a_commit() => RunAsync("kill kafkaflow after-commit", "kafkaflow", 12, afterCommit: true);
    [Fact] public Task Control_kafkaflow_not_killed() => RunAsync("kill control-no-kill", "kafkaflow", 0);
    [Fact] public Task Control_naive_workers_killed_right_after_a_commit() => RunAsync("kill control-naive after-commit", "naive", 12, afterCommit: true);

    async Task RunAsync(string name, string engine, int kills, bool afterCommit = false)
    {
        var Messages = afterCommit ? 24_000 : 8000;
        await using var c = new Case(kafka, output, name, partitions: 1);
        await c.CreateAsync(Messages);
        var perKill = new List<string>();
        var commitPastGap = 0;
        for (var i = 0; i < kills; i++)
        {
            var p = c.Start(c.Settings with { Engine = engine });
            await p.WaitForAsync(e => e.Kind == "start", 90);
            var clock = System.Diagnostics.Stopwatch.StartNew();
            if (afterCommit) await c.WaitForNextCommitAsync(30); else await Task.Delay(Random.Shared.Next(6000, 10_001));
            var life = clock.ElapsedMilliseconds;
            p.Signal("KILL");
            await p.WaitForExitAsync(10);
            var committed = (await c.CommittedAsync())[0];
            var done = c.Of("done").Select(e => e.Offset).ToHashSet();
            var firstOpen = 0L;
            while (done.Contains(firstOpen)) firstOpen++;
            var finishedAboveCommit = done.Count(o => o >= committed);
            if (committed > firstOpen) commitPastGap++;
            perKill.Add($"[{life} ms: committed {committed}, first unfinished {firstOpen}, finished above the commit {finishedAboveCommit}, of these above the first unfinished {done.Count(o => o > firstOpen)}]");
        }
        var last = c.Start(c.Settings with { Engine = engine });
        await last.WaitForAsync(e => e.Kind == "start", 90);
        var atEnd = (await c.SettleAsync(180))[0];
        var (lost, again, back, overlap, _) = c.Analyse(Messages);
        var highest = -1L; var outOfOrder = 0;
        foreach (var e in c.Children[^1].Events.Where(e => e.Kind == "done")) { if (e.Offset < highest) outOfOrder++; else highest = e.Offset; }
        c.Result($"lost={lost}, handled again={again}, keys that went back={back}, keys overlapping={overlap}, commits past an unfinished message={commitPastGap}/{kills}, committed at the end={atEnd}, " +
                 $"finished out of offset order in the last process={outOfOrder} of {c.Children[^1].Events.Count(e => e.Kind == "done")}; kills {string.Join(" ", perKill)}; {c.Children[0].Log.First(l => l.StartsWith("versions"))}");
        Assert.True(outOfOrder > 0);                      // the case is what it says: messages finish out of order
        if (engine == "naive") { Assert.True(lost > 0); return; }
        Assert.Equal(Messages, atEnd);
        Assert.Equal(0, lost);
        Assert.Equal(0, commitPastGap);
        Assert.Equal(0, overlap);
        if (kills == 0) { Assert.Equal(0, again); Assert.Equal(0, back); }
        else Assert.InRange(again, 1, kills * 1800 * 2);
    }
}
