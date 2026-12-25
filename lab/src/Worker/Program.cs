using System.Text.Json;
using Npgsql;
using OrderEmails;

// worker              reads emails and enters orders until it is stopped
// add <file.json>     puts emails from a file in the database, as a mailbox would
// list                shows what waits for a person
var database = Environment.GetEnvironmentVariable("DATABASE") ?? "Host=localhost;Username=postgres;Password=postgres;Database=postgres";
var oldSystem = Environment.GetEnvironmentVariable("OLD_SYSTEM") ?? "http://localhost:5080";
await Database.CreateTablesAsync(database);

switch (args.FirstOrDefault())
{
    case "worker":
        IModel model = Environment.GetEnvironmentVariable("SAVED_ANSWERS") is { } file
            ? new SavedAnswers(file)
            : new CommandModel(Environment.GetEnvironmentVariable("MODEL_COMMAND") ?? "bash model/ask-model.sh", TimeSpan.FromSeconds(60));
        var settings = new Settings(database, oldSystem, OldSystemTimeout: TimeSpan.FromSeconds(5), ModelRetryAfter: TimeSpan.FromMinutes(1));
        await new Worker(settings, model, Data.Checks()).RunAsync(CancellationToken.None);
        break;

    case "add":
        await using (var connection = await Database.OpenAsync(database))
            foreach (var email in Data.Emails(args[1])) await new Database(connection).AddEmailAsync(email);
        break;

    case "list":
        await using (var source = NpgsqlDataSource.Create(database))
        await using (var rows = await source.CreateCommand("select message_id, sender, subject, reason from for_a_person").ExecuteReaderAsync())
            while (await rows.ReadAsync()) Console.WriteLine($"{rows[0]}  {rows[1]}  \"{rows[2]}\"\n     {rows[3]}");
        break;

    default:
        Console.WriteLine("Use: worker | add <file.json> | list");
        break;
}

public static class Data
{
    private static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);

    public static List<T> Load<T>(string name) =>
        Read<List<T>>(name);

    private static T Read<T>(string name) => JsonSerializer.Deserialize<T>(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "data", name)), Options)!;

    // TWO_QUANTITIES=1 switches on the check "two different quantities for one product go to a person".
    public static Checks Checks() => new(Load<Product>("products.json"), Load<Customer>("customers.json"), Choices(), Environment.GetEnvironmentVariable("TWO_QUANTITIES") == "1");

    public static Choices Choices() => new(Read<ChoiceWords>("choices.json"));

    public static List<Email> Emails(string file) => JsonDocument.Parse(File.ReadAllText(file)).RootElement.EnumerateArray().Select(e => new Email(
        e.GetProperty("id").GetString()!, e.GetProperty("from").GetString()!, e.GetProperty("subject").GetString()!,
        string.Join("\n", e.GetProperty("body").EnumerateArray().Select(l => l.GetString())))).ToList();
}
