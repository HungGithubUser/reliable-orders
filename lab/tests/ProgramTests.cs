using Xunit;

/// The programs themselves, started with the same commands as in the README.
[Collection("postgres")]
public class ProgramTests(Postgres postgres)
{
    [Fact]
    public async Task Emails_go_in_and_come_out_in_the_old_system_or_on_the_list()
    {
        await using var lab = await Lab.NewAsync(postgres);
        lab.StartProcess("OldSystem", [lab.OldSystemAddress]);
        await lab.StartProcess("Worker", ["add", "emails/develop.json"]).WaitForExitAsync();
        lab.StartWorkerProcess("answers/develop.json");
        await lab.WaitUntilAsync("no email is waiting", async () => await lab.AskAsync<long>("select count(*) from emails where status in ('person', 'entered')") == 10, seconds: 60);

        var list = lab.StartProcess("Worker", ["list"]);
        Assert.Contains("safety goggles", await list.StandardOutput.ReadToEndAsync());
        Assert.Contains("GLOVE-L", await new HttpClient().GetStringAsync(lab.OldSystemAddress + "/orders"));
    }
}
