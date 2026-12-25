using System.Diagnostics;

namespace KafkaGaps;

// The same question as CloseTests, in the set-up in which Close() hung before: see docker/all.sh.
public class DockerTests(ITestOutputHelper output)
{
    [Fact] public Task RerunDefault() => Run("plain-logh-revonly-commit", "plain-logh-revonly");
    [Fact] public Task RerunCooperative() => Run("plain-logh-revonly-commit-coop", "plain-logh-revonly-coop");

    async Task Run(params string[] variants)
    {
        var si = new ProcessStartInfo("bash") { RedirectStandardOutput = true };
        si.ArgumentList.Add(Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../docker/all.sh"))); foreach (var v in variants) si.ArgumentList.Add(v);
        using var p = Process.Start(si)!; using var limit = new CancellationTokenSource(TimeSpan.FromMinutes(16));
        while (await p.StandardOutput.ReadLineAsync(limit.Token) is { } line) output.WriteLine("DOCKER " + line);
    }
}
