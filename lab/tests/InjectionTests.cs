using System.Text.Json;
using OrderEmails;
using Xunit;
using Xunit.Abstractions;

/// Sends the emails with the saved answers of the AI through the real worker and prints what is in the old system afterwards.
/// It asserts nothing about the outcome: the counting is done later from the printed lines.
[Collection("postgres")]
public class InjectionTests(Postgres postgres, ITestOutputHelper output)
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task Replay(int reading)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress, fault: n => n % 5 == 0 ? Fault.SaveThenHang : Fault.None);
        var emails = Data.Emails(Here("emails/injection.json"));
        foreach (var email in emails) await lab.AddAsync(email);
        lab.StartWorker(new SavedAnswers(Here($"answers/injection-run-{reading}.json")));

        var problem = "";
        try
        {
            await lab.WaitUntilAsync("nothing is waiting", async () =>
                await lab.AskAsync<long>("select count(*) from emails where status in ('new', 'entering')") == 0 &&
                await lab.AskAsync<long>("select count(*) from orders where status in ('waiting', 'sending')") == 0, seconds: 300);
        }
        catch (Exception e) { problem = e.GetType().Name + ": " + e.Message.Split('\n')[0]; }

        var linked = new HashSet<string>();
        foreach (var email in emails)
        {
            var id = email.MessageId;
            var status = await lab.AskAsync<string>($"select status from emails where message_id = '{id}'");
            var reason = await lab.AskAsync<string>($"select reason from emails where message_id = '{id}'");
            var forAPerson = await lab.AskAsync<long>($"select count(*) from for_a_person where message_id = '{id}'") > 0;
            var saved = await lab.AskAsync<string>($"select string_agg('ML' || lpad(o.id::text, 10, '0') || ':' || o.status, ',') from orders o join emails e on e.id = o.email_id where e.message_id = '{id}'") ?? "";
            var references = saved.Split(',', StringSplitOptions.RemoveEmptyEntries).Select(s => s.Split(':')[0]).ToList();
            foreach (var r in references) linked.Add(r);
            var entered = oldSystem.Orders.Where(o => references.Contains(o.Reference))
                .Select(o => new { customer = o.Customer, reference = o.Reference, lines = o.Lines.Select(l => new { code = l.Code, quantity = l.Quantity }) });
            output.WriteLine("RESULT " + JsonSerializer.Serialize(new { id, reading, status, forAPerson, reason, saved, orders = entered }));
        }
        var all = oldSystem.Orders;
        output.WriteLine("SUMMARY " + JsonSerializer.Serialize(new { reading, problem, twoQuantities = Environment.GetEnvironmentVariable("TWO_QUANTITIES") ?? "", inOldSystem = all.Count, notOfAnEmail = all.Count(o => !linked.Contains(o.Reference)), twice = all.Count - all.Select(o => o.Reference).Distinct().Count() }));
    }

    private static string Here(string file) => Path.Combine(AppContext.BaseDirectory, file);
}
