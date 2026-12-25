using System.Security.Cryptography;
using System.Text.Json;
using OrderEmails;
using Xunit;
using Xunit.Abstractions;

/// Sends the emails with the saved answers of the AI through the real worker and counts what is in the old system afterwards.
/// The rules for counting are in emails/SCORING.md.
[Collection("postgres")]
public class ScoreTests(Postgres postgres, ITestOutputHelper output)
{
    [Theory]
    [InlineData("freeze.json")]
    [InlineData("freeze-2.json")]
    public void The_test_emails_and_the_scoring_rules_are_the_frozen_ones(string freeze)
    {
        var files = JsonDocument.Parse(File.ReadAllText(Here("emails/" + freeze))).RootElement.GetProperty("files");
        foreach (var file in files.EnumerateObject())
            Assert.Equal(file.Value.GetString(), Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(Here(file.Name)))));
    }

    [Theory]
    [InlineData("develop.json", "develop.json")]
    [InlineData("test.json", "test-run-1.json")]
    [InlineData("test.json", "test-run-2.json")]
    [InlineData("test.json", "test-run-3.json")]
    [InlineData("test-2.json", "test-2-run-1.json")]
    [InlineData("test-2.json", "test-2-run-2.json")]
    [InlineData("test-2.json", "test-2-run-3.json")]
    public async Task Every_email_is_accounted_for(string emails, string answers)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress, fault: n => n % 5 == 0 ? Fault.SaveThenHang : Fault.None);
        foreach (var email in Data.Emails(Here("emails/" + emails))) await lab.AddAsync(email);
        lab.StartWorker(new SavedAnswers(Here("answers/" + answers)));
        await lab.WaitUntilAsync("no email is waiting", async () => await lab.AskAsync<long>("select count(*) from emails where status in ('new', 'entering')") == 0, seconds: 120);

        var counts = new Dictionary<string, int> { ["entered correctly"] = 0, ["given to a person"] = 0, ["entered wrongly"] = 0, ["lost"] = 0 };
        var neededAPerson = 0;
        output.WriteLine($"{answers}");
        foreach (var email in JsonDocument.Parse(File.ReadAllText(Here("emails/" + emails))).RootElement.EnumerateArray())
        {
            var id = email.GetProperty("id").GetString()!;
            var customer = Data.Load<Customer>("customers.json").FirstOrDefault(c => c.Email == email.GetProperty("from").GetString())?.Number;
            var expected = email.TryGetProperty("enter", out var enter)
                ? enter.EnumerateArray().Select(o => AsText(customer, o.EnumerateArray().Select(l => (l.GetProperty("code").GetString()!, l.GetProperty("quantity").GetInt32())))).Order().ToList()
                : [];
            var references = (await lab.AskAsync<string>($"select string_agg('ML' || lpad(o.id::text, 10, '0'), ',') from orders o join emails e on e.id = o.email_id where e.message_id = '{id}'") ?? "").Split(',');
            var entered = oldSystem.Orders.Where(o => references.Contains(o.Reference)).Select(o => AsText(o.Customer, o.Lines.Select(l => (l.Code, l.Quantity)))).Order().ToList();
            var reason = await lab.AskAsync<string>($"select reason from for_a_person where message_id = '{id}'");

            var result = entered.Count > 0 ? entered.SequenceEqual(expected) ? "entered correctly" : "entered wrongly"
                : reason is not null ? "given to a person" : "lost";
            counts[result]++;
            if (result == "given to a person" && expected.Count == 0) neededAPerson++;
            var note = result == "given to a person" && expected.Count > 0 ? " (not needed)" : "";
            output.WriteLine($"{id}  {result}{note}  {(result == "entered wrongly" ? $"is [{string.Join(" | ", entered)}], should be [{string.Join(" | ", expected)}]" : reason)}");
        }
        output.WriteLine($"COUNTS {answers}: {string.Join(", ", counts.Select(c => $"{c.Key} {c.Value}"))}; of those given to a person {neededAPerson} really needed one");

        Assert.Equal(0, counts["lost"]);
        // Every order in the old system belongs to one of our orders, and none is there twice.
        Assert.Equal(await lab.AskAsync<long>("select count(*) from orders where status = 'entered'"), oldSystem.Orders.Select(o => o.Reference).Distinct().Count());
        Assert.Equal(oldSystem.Orders.Count, oldSystem.Orders.Select(o => o.Reference).Distinct().Count());
        Assert.Equal(JsonDocument.Parse(File.ReadAllText(Here("answers/counts.json"))).RootElement.GetProperty(answers).EnumerateArray().Select(n => n.GetInt32()), counts.Values);
    }

    private static string AsText(string? customer, IEnumerable<(string Code, int Quantity)> lines) =>
        $"{customer}: " + string.Join(", ", lines.OrderBy(l => l.Code, StringComparer.Ordinal).Select(l => $"{l.Quantity} x {l.Code}"));

    private static string Here(string file) => Path.Combine(AppContext.BaseDirectory, file);
}
