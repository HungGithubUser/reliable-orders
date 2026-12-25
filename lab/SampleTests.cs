using System.Diagnostics;
using Xunit;
using Xunit.Abstractions;

public class SampleTests(ITestOutputHelper output)
{
    [Theory, InlineData(1), InlineData(2), InlineData(3)] public void Old_code(int round) => Run("old", $"reopen.sh", $"o{round}");
    [Theory, InlineData(1), InlineData(2), InlineData(3)] public void New_code(int round) => Run("new", $"reopen.sh", $"n{round}");

    // The older tests of the sample. Counts that are the same in every round.
    [Theory, InlineData(1), InlineData(2), InlineData(3)]
    public void Existing_first(int round) => Expect(Run("new", $"tests.sh {round} odd order guard replay race outage", $"a{round}"),
        "orders 20 | processed 20 | dead: failed 10 behind 1 open 11", "tries for X10: 3", "{\"replayed\":400,\"stillFailing\":{}}", "final amounts: 30|200", "final amounts: 20|200",
        "orders 0 | processed 0 | dead: failed 20 behind 0 open 20", "still in Kafka: 180", "orders 200 | processed 200 | dead: failed 20 behind 0 open 0", "orders 200 | processed 200 | dead: failed 200 behind 0 open 0",
        "orders 300 | processed 300 | dead: failed 300 behind 300 open 600", "orders 300 | processed 900 | dead: failed 300 behind 300 open 0", "orders whose changes were exactly 10, 20, 30: 300",
        "changes 1501, out of order 0", "orders 100 | processed 100 | dead: failed 0 behind 0 open 0");

    [Theory, InlineData(1), InlineData(2), InlineData(3)]
    public void Existing_second(int round) => Expect(Run("new", $"tests.sh {round} poll slow unblock broker move", $"b{round}"),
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
        var text = process.StandardOutput.ReadToEnd();
        process.WaitForExit();
        output.WriteLine(text + errors.Result);
        Assert.Equal(0, process.ExitCode);
        return text;
    }
}
