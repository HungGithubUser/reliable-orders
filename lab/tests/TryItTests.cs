using System.Text.Json;
using OrderEmails;
using Xunit;
using Xunit.Abstractions;

/// For the "try it" page: a few emails, each alone, through the real worker with its saved answer.
/// This test only writes down what happened. One TRYIT line per email. Variant.Off names the check that was taken out of the code before this run.
[Collection("postgres")]
public class TryItTests(Postgres postgres, ITestOutputHelper output)
{
    // For this email the old system saves the first request and then never answers.
    private const string NoAnswerFor = "T19";

    public static IEnumerable<object[]> Emails() =>
        JsonDocument.Parse(File.ReadAllText(Here("tryit/emails.json"))).RootElement.EnumerateArray().Select(e => new object[] { e.GetProperty("id").GetString()! });

    [Theory, MemberData(nameof(Emails))]
    public async Task TryIt(string id)
    {
        var source = JsonDocument.Parse(File.ReadAllText(Here("tryit/emails.json"))).RootElement.EnumerateArray().Single(e => e.GetProperty("id").GetString() == id);
        var email = Data.Emails(Here("tryit/emails.json")).Single(e => e.MessageId == id);
        var noAnswer = id == NoAnswerFor;

        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress, fault: n => noAnswer && n == 1 ? Fault.SaveThenHang : Fault.None);
        await lab.AddAsync(email);
        lab.StartWorker(new SavedAnswers(Here("tryit/answers.json")));

        string? stopped = null;
        try
        {
            await lab.WaitUntilAsync("the email is entered or with a person", async () => await lab.StatusAsync(id) is "entered" or "person", seconds: 30);
        }
        catch (Exception problem)
        {
            stopped = $"{problem.GetType().Name}: {problem.Message}";
        }
        await Task.Delay(1500);   // time for anything that is still on its way

        var customer = Data.Load<Customer>("customers.json").FirstOrDefault(c => c.Email == email.From)?.Number;
        var expected = source.TryGetProperty("enter", out var enter)
            ? enter.EnumerateArray().Select(o => AsText(customer, o.EnumerateArray().Select(l => (l.GetProperty("code").GetString()!, l.GetProperty("quantity").GetInt32())))).Order().ToList()
            : [];
        var orders = oldSystem.Orders;
        var entered = orders.Select(o => AsText(o.Customer, o.Lines.Select(l => (l.Code, l.Quantity)))).Order().ToList();
        var reason = await lab.AskAsync<string>($"select reason from for_a_person where message_id = '{id}'");
        var twice = orders.Count != orders.Select(o => o.Reference).Distinct().Count();

        var result = twice ? "entered twice"
            : entered.Count > 0 ? entered.SequenceEqual(expected) ? "entered correctly" : "entered wrongly"
            : reason is not null ? "given to a person"
            : stopped is not null ? "worker stopped" : "lost";

        output.WriteLine("TRYIT " + JsonSerializer.Serialize(new
        {
            off = Variant.Off,
            email = id,
            result,
            needed = result == "given to a person" ? expected.Count == 0 : (bool?)null,
            reason,
            inOldSystem = orders.Select(o => new { o.Number, o.Reference, o.Customer, lines = o.Lines.Select(l => new { l.Quantity, l.CountedIn, l.Code }) }),
            shouldBe = expected,
            oldSystemDidNotAnswerFirstTime = noAnswer,
            emailStatus = await lab.StatusAsync(id),
            stopped,
        }));
    }

    private static string AsText(string? customer, IEnumerable<(string Code, int Quantity)> lines) =>
        $"{customer}: " + string.Join(", ", lines.OrderBy(l => l.Code, StringComparer.Ordinal).Select(l => $"{l.Quantity} x {l.Code}"));

    private static string Here(string file) => Path.Combine(AppContext.BaseDirectory, file);
}
