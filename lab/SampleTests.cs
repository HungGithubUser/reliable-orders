using System.Diagnostics;
using Xunit;
using Xunit.Abstractions;

public class SampleTests(ITestOutputHelper output)
{
    static readonly string Round = Environment.GetEnvironmentVariable("ROUND") ?? "1";

    // What each version of the file does, 'old' is the published one. A changed line makes the test red.
    [Fact] public void Fault_missing_old() => Same(Run("old", "missing.sh", "m-old"),
        "page no-amount = amount 0, parked 0, tries 0",
        "page null-amount = amount 10, parked 1, tries 1",
        "page no-order = amount 10, parked 1, tries 3",
        "page null-order = amount 10, parked 1, tries 3",
        "page no-type = amount 10, parked 1, tries 1",
        "page null-type = amount 10, parked 1, tries 1",
        "page new = amount 0, parked 0, tries 0",
        "page good = amount 30.5, parked 0, tries 0",
        "web no-amount = amount 0, parked 0, tries 0",
        "web null-amount = amount 10, parked 1, tries 1",
        "web no-order = amount 10, parked 1, tries 3",
        "web null-order = amount 10, parked 1, tries 3",
        "web no-type = amount 10, parked 1, tries 1",
        "web null-type = amount 10, parked 1, tries 1",
        "web new = amount 0, parked 0, tries 0",
        "web good = amount 30.5, parked 0, tries 0");

    [Fact] public void Fault_missing_required() => Same(Run("required", "missing.sh", "m-required"),
        "page no-amount = amount 10, parked 1, tries 1",
        "page null-amount = amount 10, parked 1, tries 1",
        "page no-order = amount 10, parked 1, tries 1",
        "page null-order = amount 10, parked 1, tries 3",
        "page no-type = amount 10, parked 1, tries 1",
        "page null-type = amount 10, parked 1, tries 1",
        "page new = amount , parked 1, tries 1",
        "page good = amount 30.5, parked 0, tries 0",
        "web no-amount = amount 10, parked 1, tries 1",
        "web null-amount = amount 10, parked 1, tries 1",
        "web no-order = amount 10, parked 1, tries 1",
        "web null-order = amount 10, parked 1, tries 3",
        "web no-type = amount 10, parked 1, tries 1",
        "web null-type = amount 10, parked 1, tries 1",
        "web new = amount , parked 1, tries 1",
        "web good = amount 30.5, parked 0, tries 0");

    [Fact] public void Fault_missing_new() => Same(Run("new", "missing.sh", "m-new"),
        "page no-amount = amount 10, parked 1, tries 1",
        "page null-amount = amount 10, parked 1, tries 1",
        "page no-order = amount 10, parked 1, tries 1",
        "page null-order = amount 10, parked 1, tries 1",
        "page no-type = amount 10, parked 1, tries 1",
        "page null-type = amount 10, parked 1, tries 1",
        "page new = amount , parked 1, tries 1",
        "page good = amount 30.5, parked 0, tries 0",
        "web no-amount = amount 10, parked 1, tries 1",
        "web null-amount = amount 10, parked 1, tries 1",
        "web no-order = amount 10, parked 1, tries 1",
        "web null-order = amount 10, parked 1, tries 1",
        "web no-type = amount 10, parked 1, tries 1",
        "web null-type = amount 10, parked 1, tries 1",
        "web new = amount , parked 1, tries 1",
        "web good = amount 30.5, parked 0, tries 0");

    [Fact] public void Fault_rebuild_old() => Same(Run("old", "rebuild.sh", "r-old"),
        "checks, after the rebuild = changes , open 20,30,10",
        "checks, after the replay = changes , open 20,30,10",
        "upsert, after the replay = changes 20,30, open 10",
        "early replay, at the end = changes , open 20,30,10,15",
        "resolved first, before the rebuild = changes 10,20,30 and 10,30, open 0",
        "resolved first, after the rebuild = changes 10,20,30 and 10,30, open 0",
        "change first, after two replays = changes , open 20,10",
        "change first, change skipped = changes 10, open ");

    [Fact] public void Fault_rebuild_new() => Same(Run("new", "rebuild.sh", "r-new"),
        "checks, after the rebuild = changes , open 20,30,10",
        "checks, after the replay = changes 10,20,30, open ",
        "upsert, after the replay = changes 10,20,30, open ",
        "early replay, at the end = changes 10,20,30,15, open ",
        "resolved first, before the rebuild = changes 10,20,30 and 10,30, open 0",
        "resolved first, after the rebuild = changes 10,20,30 and 10,30, open 0",
        "change first, after two replays = changes , open 20,10",
        "change first, change skipped = changes 10, open ");

    [Fact] public void Fault_groups() => Same(Run("old", "groups.sh", "g"),
        "first group = Applied 20, Parked bad 1",
        "second group, same database = Parked behind 1, Skipped a duplicate 20",
        "both running, 100 more orders = applied by both together 100",
        "own database = Applied 120, Parked bad 1",
        "own schema = Applied 120, Parked bad 1",
        "orders in the schema = 120");

    [Fact] public void Fault_relay() => Same(Run("outbox", "relay.sh", "l"),
        "Kafka frozen 10 s, 3 s for the relay = in Kafka 3, marked as sent 2, applied 2",
        "Kafka frozen 10 s, 3 s for another role = in Kafka 2, marked as sent 2, applied 2",
        "Kafka frozen 10 s, 3 s for the relay, own setting = in Kafka 2, marked as sent 2, applied 2",
        "100 messages, 30 ms, marked after 40 s = 1",
        "100 messages, 30 ms, sent more than 3 times = yes",
        "setting removed, applied = 101",
        "own setting = in Kafka 101, marked as sent 101, applied 101");

    static void Same(string text, params string[] lines) { var got = text.Split('\n'); foreach (var line in lines) Assert.Contains(line, got); Assert.DoesNotContain("NOT ", text); }

    [Fact] public void New_code() => Run("new", $"reopen.sh", $"n{Round}");

    // The older tests of the sample. Counts that are the same in every round.
    [Fact]
    public void Existing_first() => Expect(Run("new", $"tests.sh {Round} odd order guard replay race outage", $"a{Round}"),
        "orders 20 | processed 20 | dead: failed 10 behind 1 open 11", "tries for X10: 3", "{\"replayed\":400,\"stillFailing\":{}}", "final amounts: 30|200", "final amounts: 20|200",
        "orders 0 | processed 0 | dead: failed 20 behind 0 open 20", "still in Kafka: 180", "orders 200 | processed 200 | dead: failed 20 behind 0 open 0", "orders 200 | processed 200 | dead: failed 200 behind 0 open 0",
        "orders 300 | processed 300 | dead: failed 300 behind 300 open 600", "orders 300 | processed 900 | dead: failed 300 behind 300 open 0", "orders whose changes were exactly 10, 20, 30: 300",
        "changes 1501, out of order 0", "orders 100 | processed 100 | dead: failed 0 behind 0 open 0");

    [Fact]
    public void Existing_second() => Expect(Run("new", $"tests.sh {Round} poll slow unblock broker move", $"b{Round}"),
        "thrown out of the group: 0 |", "orders 21 | processed 21 | dead: failed 1 behind 0 open 1", "which parked it: 1", "orders 2 | processed 2 | dead: failed 0 behind 0 open 0",
        "orders 3000 | processed 3000 | dead: failed 0 behind 0 open 0", "orders 51 | processed 53 | dead: failed 0 behind 0 open 0", "changes 10,20,30");

    static void Expect(string text, params string[] lines) { foreach (var line in lines) Assert.Contains(line, text); Assert.DoesNotContain("NOT DRAINED", text); }

    string Run(string code, string script, string name)
    {
        var lab = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../.."));
        var start = new ProcessStartInfo("bash", $"{lab}/{script}") { RedirectStandardOutput = true, RedirectStandardError = true, WorkingDirectory = lab };
        start.Environment["N"] = name;
        start.Environment["SRC"] = $"{lab}/{code}";
        using var process = Process.Start(start)!;
        var errors = process.StandardError.ReadToEndAsync();
        var reading = process.StandardOutput.ReadToEndAsync();
        if (!process.WaitForExit(TimeSpan.FromMinutes(17))) process.Kill(entireProcessTree: true);
        var text = reading.Result;
        output.WriteLine(text + errors.Result);
        Assert.Equal(0, process.ExitCode);
        return text;
    }
}
