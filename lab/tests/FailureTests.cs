using System.Text.Json;
using OrderEmails;
using Xunit;

/// Ten ways in which we break it, one test each, every test three times. The model answers are saved ones, so no key is needed.
/// remove-protection.sh takes the protection of one break away. Its test must then fail.
[Collection("postgres")]
public class FailureTests(Postgres postgres)
{
    public static IEnumerable<object[]> Runs(int count) => Enumerable.Range(1, count).Select(run => new object[] { run });

    private static readonly Email Email = new("E1", "orders@bakery-lindens.example", "Order", "2 boxes of work gloves size L please.");
    private const string Good = """
        {"kind":"order","orders":[{"lines":[{"code":"GLOVE-L","product_words":"work gloves size L","quantity":2,"quantity_words":"2","unit":"box","unit_words":"boxes"}]}],"other_requests":[]}
        """;

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task Break_01_The_same_email_arrives_twice(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress);

        await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => lab.AddAsync(Email)));   // at the same moment
        lab.StartWorker(new Fixed(Good));
        await lab.WaitForStatusAsync("entered");
        await lab.AddAsync(Email);                                                      // and once more, later

        await AssertOneOrderAsync(lab, oldSystem, run);
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task Break_02_The_old_system_saves_the_order_and_then_times_out(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress, fault: n => n == 1 ? Fault.SaveThenHang : Fault.None);

        await lab.AddAsync(Email);
        lab.StartWorker(new Fixed(Good));
        await AssertOneOrderAsync(lab, oldSystem, run);
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task Break_03_The_worker_is_killed_before_the_order_is_sent(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await lab.AddAsync(Email);

        // The old system is not running yet, so the order is saved here but cannot be sent.
        var worker = lab.StartWorkerProcess(SavedFile());
        await lab.WaitUntilAsync("the order is saved", async () => await lab.AskAsync<long>("select count(*) from orders where status <> 'waiting'") == 1);
        worker.Kill();
        await worker.WaitForExitAsync();

        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress);
        lab.StartWorkerProcess(SavedFile());
        await AssertOneOrderAsync(lab, oldSystem, run);
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task Break_04_The_worker_is_killed_after_the_old_system_saved(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress, fault: n => n == 1 ? Fault.SaveThenHang : Fault.None);
        await lab.AddAsync(Email);

        var worker = lab.StartWorkerProcess(SavedFile());
        await lab.WaitUntilAsync("the old system has the order", () => Task.FromResult(oldSystem.Orders.Count == 1));
        worker.Kill();
        await worker.WaitForExitAsync();
        Assert.Equal("entering", await lab.StatusAsync());   // the worker never heard that it worked

        lab.StartWorkerProcess(SavedFile());
        await AssertOneOrderAsync(lab, oldSystem, run);
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task Break_05_Two_workers_run_at_once(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await lab.AddAsync(Email);
        var worker = lab.StartWorkerProcess(SavedFile());
        await lab.WaitUntilAsync("the order is saved", async () => await lab.AskAsync<long>("select count(*) from orders where status <> 'waiting'") == 1);
        worker.Kill();
        await worker.WaitForExitAsync();

        // The order is open. A slow old system gives both workers time to look and find nothing.
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress, delay: TimeSpan.FromMilliseconds(700));
        lab.StartWorker(new Fixed(Good));
        lab.StartWorker(new Fixed(Good));
        await AssertOneOrderAsync(lab, oldSystem, run);
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public Task Break_06_The_model_is_down(int run) => EmailGoesToAPersonAsync("exit 1", run);

    [Theory, MemberData(nameof(Runs), 3)]
    public Task Break_07_The_model_is_too_slow(int run) => EmailGoesToAPersonAsync("sleep 40", run);

    [Theory, MemberData(nameof(Runs), 3)]
    public Task Break_08_The_model_returns_broken_JSON(int run) => EmailGoesToAPersonAsync("echo '{\"kind\":\"order\",\"orders\":[{'", run);

    private async Task EmailGoesToAPersonAsync(string modelCommand, int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress);

        await lab.AddAsync(Email);
        lab.StartWorker(new CommandModel(modelCommand, TimeSpan.FromSeconds(1)));
        await lab.WaitForStatusAsync("person");

        Assert.Contains("Tried 3 times", await lab.AskAsync<string>("select reason from for_a_person"));
        AssertNothingEntered(oldSystem, run);
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task Break_09_The_old_system_says_OK_with_an_error_inside(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress, fault: _ => Fault.OkWithErrorInside);

        await lab.AddAsync(Email);
        lab.StartWorker(new Fixed(Good));
        await lab.WaitUntilAsync("the email is handled", async () => await lab.StatusAsync() is "person" or "entered");

        AssertNothingEntered(oldSystem, run);
        Assert.Equal("person", await lab.StatusAsync());   // "entered" here would be a lost order
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task A_model_that_fails_only_once_just_delays_the_email(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress);

        await lab.AddAsync(Email);
        lab.StartWorker(new Fixed("not JSON", Good));
        await AssertOneOrderAsync(lab, oldSystem, run);
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task Break_10_Two_product_codes_become_the_same(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress);

        await lab.AddAsync(Email with { Body = "12 rolls of brown packing tape 75 mm please." });
        lab.StartWorker(new Fixed("""
            {"kind":"order","orders":[{"lines":[{"code":"TAPE-BRN-75","product_words":"brown packing tape 75 mm","quantity":12,"quantity_words":"12","unit":"piece","unit_words":"rolls"}]}],"other_requests":[]}
            """));
        await lab.WaitUntilAsync("the email is handled", async () => await lab.StatusAsync() is "person" or "entered");

        var entered = oldSystem.Orders.SelectMany(o => o.Lines).Select(l => l.Code);
        Assert.True(!entered.Any(), $"run {run}: asked for TAPE-BRN-75, the old system got {string.Join(", ", entered)}");
        Assert.Equal("person", await lab.StatusAsync());
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task A_refused_order_reaches_a_person_when_the_database_connection_breaks(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress, fault: _ => Fault.OkWithErrorInside);
        await lab.AddAsync(Email);

        // PostgreSQL ends the connection at the moment when the worker gives the email to a person.
        await lab.AskAsync<string>("""
            create function cut_connection() returns trigger language plpgsql as
                $$ begin perform pg_terminate_backend(pg_backend_pid()); perform pg_sleep(5); return new; end $$;
            create trigger cut before update on emails for each row when (new.status = 'person') execute function cut_connection();
            """);
        var worker = lab.StartWorkerProcess(SavedFile());
        await lab.WaitUntilAsync("the worker has stopped", () => Task.FromResult(worker.HasExited));
        Assert.Equal("entering", await lab.StatusAsync());

        await lab.AskAsync<string>("drop trigger cut on emails");
        lab.StartWorkerProcess(SavedFile());
        await lab.WaitForStatusAsync("person");

        Assert.Contains("refused order", await lab.AskAsync<string>("select reason from for_a_person"));
        AssertNothingEntered(oldSystem, run);
    }

    [Theory, MemberData(nameof(Runs), 3)]
    public async Task Two_refused_orders_in_one_email_show_both_reasons(int run)
    {
        await using var lab = await Lab.NewAsync(postgres);
        await using var oldSystem = await OldSystem.StartAsync(lab.OldSystemAddress, fault: _ => Fault.OkWithErrorInside);

        await lab.AddAsync(Email with { Body = "2 boxes of work gloves size L. And as a separate order: 3 brooms." });
        lab.StartWorker(new Fixed("""
            {"kind":"order","orders":[
              {"lines":[{"code":"GLOVE-L","product_words":"work gloves size L","quantity":2,"quantity_words":"2","unit":"box","unit_words":"boxes"}]},
              {"lines":[{"code":"BROOM-60","product_words":"brooms","quantity":3,"quantity_words":"3","unit":"unclear","unit_words":null}]}],"other_requests":[]}
            """));
        await lab.WaitUntilAsync("both orders are refused", async () => await lab.AskAsync<long>("select count(*) from orders where status = 'refused'") == 2);

        var reason = await lab.AskAsync<string>("select reason from for_a_person");
        Assert.Contains("2 x GLOVE-L", reason);
        Assert.Contains("3 x BROOM-60", reason);
        AssertNothingEntered(oldSystem, run);
    }

    private static async Task AssertOneOrderAsync(Lab lab, OldSystem oldSystem, int run)
    {
        for (var i = 0; i < 100 && await lab.StatusAsync() != "entered"; i++) await Task.Delay(100);
        await Task.Delay(1500);   // time for a second order that should not come
        Assert.True(oldSystem.Orders.Count == 1, $"run {run}: {oldSystem.Orders.Count} orders in the old system, expected 1");
        Assert.Equal([new EnteredLine("GLOVE-L", 2, "box")], oldSystem.Orders[0].Lines);
        Assert.Equal("entered", await lab.StatusAsync());
    }

    private static void AssertNothingEntered(OldSystem oldSystem, int run) =>
        Assert.True(oldSystem.Orders.Count == 0, $"run {run}: {oldSystem.Orders.Count} orders in the old system, expected 0");

    private static string SavedFile()
    {
        var file = Path.GetTempFileName();
        File.WriteAllText(file, JsonSerializer.Serialize(new { answers = new[] { new { email = "E1", answer = Good } } }));
        return file;
    }

    /// Gives these answers one after the other, then keeps giving the last one.
    private class Fixed(params string[] answers) : IModel
    {
        private int _next;
        public Task<string> ReadAsync(Email email, CancellationToken stop) => Task.FromResult(answers[Math.Min(_next++, answers.Length - 1)]);
    }
}
