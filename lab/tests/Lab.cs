using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Npgsql;
using OrderEmails;
using Testcontainers.PostgreSql;
using Xunit;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

/// One PostgreSQL for all tests.
public class Postgres : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:17-alpine").Build();
    public string Address => _container.GetConnectionString();
    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();
}

[CollectionDefinition("postgres")]
public class PostgresCollection : ICollectionFixture<Postgres>;

/// What one test needs: an empty database, a free address for the old system, and workers that can be stopped or killed.
public class Lab : IAsyncDisposable
{
    public string Database { get; private init; } = "";
    public string OldSystemAddress { get; } = $"http://127.0.0.1:{FreePort()}";

    private readonly CancellationTokenSource _stop = new();
    private readonly List<Task> _workers = [];
    private readonly List<Process> _processes = [];

    public static async Task<Lab> NewAsync(Postgres postgres)
    {
        var name = "t" + Guid.NewGuid().ToString("N");
        await using var source = NpgsqlDataSource.Create(postgres.Address);
        await source.CreateCommand($"create database {name}").ExecuteNonQueryAsync();
        var lab = new Lab { Database = new NpgsqlConnectionStringBuilder(postgres.Address) { Database = name, Pooling = false }.ToString() };
        await OrderEmails.Database.CreateTablesAsync(lab.Database);
        return lab;
    }

    public async Task AddAsync(Email email)
    {
        await using var connection = await OrderEmails.Database.OpenAsync(Database);
        await new Database(connection).AddEmailAsync(email);
    }

    /// A worker inside the test, with short waiting times.
    public void StartWorker(IModel model)
    {
        var settings = new Settings(Database, OldSystemAddress, OldSystemTimeout: TimeSpan.FromSeconds(2), ModelRetryAfter: TimeSpan.FromMilliseconds(200));
        _workers.Add(Task.Run(() => new Worker(settings, model, Data.Checks()).RunAsync(_stop.Token)));
    }

    /// A worker as a program of its own, so that the test can kill it.
    public Process StartWorkerProcess(string savedAnswers) => StartProcess("Worker", ["worker"], savedAnswers);

    public Process StartProcess(string program, string[] arguments, string savedAnswers = "")
    {
        var start = new ProcessStartInfo("dotnet", [ProgramFile(program), .. arguments]) { WorkingDirectory = AppContext.BaseDirectory, RedirectStandardOutput = arguments is ["list"] };
        start.Environment["DATABASE"] = Database;
        start.Environment["OLD_SYSTEM"] = OldSystemAddress;
        start.Environment["SAVED_ANSWERS"] = savedAnswers;
        var process = Process.Start(start)!;
        _processes.Add(process);
        return process;
    }

    public async Task<T?> AskAsync<T>(string sql)
    {
        await using var source = NpgsqlDataSource.Create(Database);
        return await source.CreateCommand(sql).ExecuteScalarAsync() is T value ? value : default;
    }

    public async Task<string> StatusAsync(string messageId = "E1") => await AskAsync<string>($"select status from emails where message_id = '{messageId}'") ?? "none";

    public async Task WaitUntilAsync(string what, Func<Task<bool>> isTrue, int seconds = 20)
    {
        for (var until = DateTime.UtcNow.AddSeconds(seconds); DateTime.UtcNow < until; await Task.Delay(50))
        {
            if (_workers.FirstOrDefault(w => w.IsFaulted) is { } broken) await broken;
            if (await isTrue()) return;
        }
        Assert.Fail($"Not within {seconds} seconds: {what}");
    }

    public Task WaitForStatusAsync(string status, string messageId = "E1") =>
        WaitUntilAsync($"email {messageId} has status {status}", async () => await StatusAsync(messageId) == status);

    public async ValueTask DisposeAsync()
    {
        foreach (var process in _processes.Where(p => !p.HasExited)) process.Kill(entireProcessTree: true);
        await _stop.CancelAsync();
        await Task.WhenAny(Task.WhenAll(_workers), Task.Delay(TimeSpan.FromSeconds(5)));
    }

    // tests/bin/Debug/net10.0 -> src/Worker/bin/Debug/net10.0/Worker.dll
    private static string ProgramFile(string program)
    {
        var bin = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", ".."));
        var build = Path.GetRelativePath(bin, AppContext.BaseDirectory);
        return Path.GetFullPath(Path.Combine(bin, "..", "..", "src", program, "bin", build, program + ".dll"));
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
