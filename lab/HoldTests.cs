using System.Globalization;
using Npgsql;
using Xunit;
using Xunit.Abstractions;

public class HoldTests(Servers s, ITestOutputHelper o) : IClassFixture<Servers>
{
    void Say(string t) => o.WriteLine("RESULT " + t);
    static string F(double d) => d.ToString("0.00", CultureInfo.InvariantCulture);
    static readonly string[] Next = ["n1", "n2", "n3"];

    async Task SaveNext(Lab l) { foreach (var n in Next) { await Task.Delay(20); await l.Save(n); } }

    async Task Check(Lab l, string name)
    {
        var f = await l.Final();
        Say($"{name}: {f.Text}");
        Assert.Equal(0, f.Lost);
        Assert.Equal(0, f.Dup);
    }

    async Task<string> Latency(Lab l, int count = 20)
    {
        var keys = Enumerable.Range(0, count).Select(i => "late" + i).ToArray();
        foreach (var k in keys) { await l.SaveFrom(l.Services[0], 0, k); await Task.Delay(500); }
        await l.UntilOk(60, keys);
        var ms = l.Ok.Where(x => keys.Contains(x.Key)).Select(x => (x.At - l.SavedAt[x.Key]).TotalMilliseconds).Order().ToList();
        return $"new outboxes {ms.Count} of {count}, ms min {ms[0]:0} median {ms[ms.Count / 2]:0} max {ms[^1]:0}";
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(2, true)]
    [InlineData(1, false)]
    [InlineData(2, false)]
    public async Task Basic(int n, bool full)
    {
        var name = $"Basic n={n} {(full ? "fullqueue" : "17MiB")}";
        await using var l = await Lab.Create(s, n, full);
        await l.SaveFrom(l.Services[0], full ? 0 : 17 * 1024 * 1024, "b:1");
        await l.AttemptRunning();
        await SaveNext(l);
        await Task.Delay(20000);
        Say($"{name}: before hold, delivered after 20 s: {l.OkCount(Next)} of 3");
        var id = await l.IdFromLog();
        Assert.Equal(id, await l.Q("""SELECT "OutboxId" FROM "OutboxState" ORDER BY "Created" LIMIT 1"""));
        var r = await l.Psql("hold.sql", id);
        var t = await l.UntilOk(40, Next);
        Say($"{name}: hold took {F(r.Seconds)} s, 3 delivered {F(t)} s later; {r.Out}");
        var before = l.Log.Lines.Count;
        Say($"{name}: {await Latency(l)}, new warnings {l.Log.Lines.Count - before}; {await l.Tables()}");
        if (full) await l.EmptyFullQueue(); else await l.Limit(134217728);
        try
        {
            var p = await l.Psql("putback.sql", id);
            Say($"{name}: put back {F(p.Seconds)} s, arrived {F(await l.UntilBad(60))} s later; {p.Out}");
            await Check(l, name);
        }
        finally { if (!full) await l.Limit(16777216); }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task During(int n)
    {
        var name = $"During n={n}";
        await using var l = await Lab.Create(s, n, true);
        await l.Save("b:1");
        await l.AttemptRunning();
        await SaveNext(l);
        var id = await l.IdFromLog();
        await Task.Delay(1500);
        await l.AttemptRunning(id);
        await Task.Delay(Random.Shared.Next(0, 8000));
        var r = await l.Psql("hold.sql", id);
        Say($"{name}: hold waited {F(r.Seconds)} s, 3 delivered {F(await l.UntilOk(40, Next))} s later; {r.Out}");
        await l.EmptyFullQueue();
        await l.Psql("putback.sql", id);
        await Check(l, name);
    }

    // The full queue gets room while the hold statement waits, so the running attempt succeeds.
    [Theory]
    [InlineData(1, true)]
    [InlineData(2, true)]
    [InlineData(1, false)]
    [InlineData(2, false)]
    public async Task Race(int n, bool withLock)
    {
        var name = $"Race n={n} {(withLock ? "exact" : "control without FOR UPDATE")}";
        await using var l = await Lab.Create(s, n, true);
        await l.Save("b:1", "after1", "after2");
        await l.AttemptRunning();
        await SaveNext(l);
        var id = await l.IdFromLog();
        await Task.Delay(1500);
        await l.AttemptRunning(id);
        await Task.Delay(500);
        var sql = Lab.Sql("hold.sql", id);
        if (!withLock) sql = string.Join('\n', sql.Split('\n').Where(x => !x.Contains("FOR UPDATE")));
        var hold = l.PsqlText(sql);
        await Task.Delay(1000);
        await l.EmptyFullQueue();
        var r = await hold;
        await Task.Delay(3000);
        Say($"{name}: hold waited {F(r.Seconds)} s; {r.Out}; tables {await l.Tables()}");
        var p = await l.Psql("putback.sql", id);
        Say($"{name}: put back; {p.Out}");
        if (withLock) await Check(l, name); else Say($"{name}: {(await l.Final()).Text}");
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(2, true)]
    [InlineData(1, false)]
    [InlineData(2, false)]
    public async Task Several(int n, bool stopped)
    {
        var name = $"Several n={n} {(stopped ? "service stopped for put-back" : "service running")}";
        const string msgs = """SELECT "SequenceNumber", md5(m::text) FROM "{0}" m WHERE "OutboxId" = '{1}' ORDER BY 1""";
        const string state = """SELECT "LastSequenceNumber", "Created", "Delivered" FROM "{0}" WHERE "OutboxId" = '{1}'""";
        await using var l = await Lab.Create(s, n, true);
        await l.Save("a1", "a2", "b:1", "a3", "a4");
        await l.AttemptRunning();
        await SaveNext(l);
        var id = await l.IdFromLog();
        await Task.Delay(12000);
        Say($"{name}: before hold a1,a2 sent {l.OkCount("a1", "a2")}, a3,a4 sent {l.OkCount("a3", "a4")}, next {l.OkCount(Next)} of 3");
        var m0 = await l.Q(string.Format(msgs, "OutboxMessage", id));
        var s0 = await l.Q(string.Format(state, "OutboxState", id));
        await l.Psql("hold.sql", id);
        Say($"{name}: 3 delivered {F(await l.UntilOk(40, Next))} s after hold");
        Assert.Equal(m0, await l.Q(string.Format(msgs, "HeldOutboxMessage", id)));
        Assert.Equal(s0, await l.Q(string.Format(state, "HeldOutboxState", id)));
        await l.EmptyFullQueue();
        if (stopped) await l.StopAll();
        var p = await l.Psql("putback.sql", id);
        if (stopped)
        {
            Assert.Equal(m0, await l.Q(string.Format(msgs, "OutboxMessage", id)));
            Assert.Equal(s0, await l.Q(string.Format(state, "OutboxState", id)));
            Say($"{name}: same after put back: state {s0}; sequence numbers {await l.Q($"""SELECT "SequenceNumber" FROM "OutboxMessage" WHERE "OutboxId" = '{id}' ORDER BY 1""")}; {await l.Q("""SELECT is_identity, identity_generation FROM information_schema.columns WHERE table_name = 'OutboxMessage' AND column_name = 'SequenceNumber'""")}");
        }
        await l.Save("fresh");
        if (stopped)
        {
            Say($"{name}: number of a new message: {await l.Q($"""SELECT max("SequenceNumber") FROM "OutboxMessage" WHERE "OutboxId" <> '{id}'""")}");
            await l.StartAll(n);
        }
        await l.UntilOk(40, "a3", "a4", "fresh");
        Say($"{name}: order {string.Join(' ', l.Ok.Select(x => x.Key))}; {p.Out}");
        await Check(l, name);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Twice(int n)
    {
        var name = $"Twice n={n}";
        await using var l = await Lab.Create(s, n, true);
        await l.Save("a1", "b:1", "a2");
        await l.AttemptRunning();
        await SaveNext(l);
        var id = await l.IdFromLog();
        await l.Psql("hold.sql", id);
        var second = await l.Psql("hold.sql", id);
        Say($"{name}: second hold {second.Out}; {await l.Tables()}");
        await l.UntilOk(40, Next);
        await l.EmptyFullQueue();
        await l.Psql("putback.sql", id);
        var again = await l.Psql("putback.sql", id);
        Say($"{name}: second put back {again.Out}");
        await Check(l, name);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Interrupted(int n)
    {
        var name = $"Interrupted n={n}";
        await using var l = await Lab.Create(s, n, true);
        await l.Save("a1", "b:1", "a2");
        await l.AttemptRunning();
        await SaveNext(l);
        var id = await l.IdFromLog();
        await Task.Delay(2000);
        var was = await l.Tables();
        // The window stays open before COMMIT, then the connection is cut.
        var open = Lab.Sql("hold.sql", id).Replace("COMMIT;", "SELECT pg_sleep(600);");
        var run = l.PsqlText(open);
        await Task.Delay(14000);
        Say($"{name}: while open, next delivered {l.OkCount(Next)} of 3, tables {await l.Tables()}");
        await l.Q("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%pg_sleep(600)%' AND pid <> pg_backend_pid()");
        Say($"{name}: cut: {(await run).Out}; tables before {was}, after {await l.Tables()}");
        await Task.Delay(3000);
        // Put-back is interrupted too.
        await l.Psql("hold.sql", id);
        await l.EmptyFullQueue();
        await l.PsqlText(Lab.Sql("putback.sql", id).Replace("COMMIT;", ""));
        Say($"{name}: put back without COMMIT, tables {await l.Tables()}");
        await l.Psql("putback.sql", id);
        await Check(l, name);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task WrongId(int n)
    {
        var name = $"WrongId n={n}";
        await using var l = await Lab.Create(s, n, true);
        await l.Save("a1", "b:1", "a2");
        await l.AttemptRunning();
        await SaveNext(l);
        var id = await l.IdFromLog();
        var was = await l.Tables();
        var unknown = await l.Psql("hold.sql", Guid.NewGuid().ToString());
        var broken = await l.Psql("hold.sql", "not-an-id");
        Say($"{name}: unknown: {unknown.Out}; not a uuid: {broken.Out}; tables {was} then {await l.Tables()}");
        // The ID of a healthy outbox that is waiting.
        var other = await l.Q("""SELECT "OutboxId" FROM "OutboxState" ORDER BY "Created" DESC LIMIT 1""");
        var healthy = await l.Psql("hold.sql", other);
        Say($"{name}: healthy outbox held: {healthy.Out}");
        await l.Psql("putback.sql", other);
        await l.Psql("hold.sql", id);
        Say($"{name}: 3 delivered {F(await l.UntilOk(40, Next))} s after the right ID");
        await l.EmptyFullQueue();
        await l.Psql("putback.sql", id);
        await Check(l, name);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Restart(int n)
    {
        var name = $"Restart n={n}";
        await using var l = await Lab.Create(s, n, true);
        await l.Save("a1", "b:1", "a2");
        await l.AttemptRunning();
        await SaveNext(l);
        var id = await l.IdFromLog();
        await l.AttemptRunning(id);
        var hold = l.Psql("hold.sql", id);
        await Task.Delay(500);
        await l.StopAll();
        await l.StartAll(n);
        var r = await hold;
        Say($"{name}: restart while hold waits: {F(r.Seconds)} s, {r.Out}, 3 delivered {F(await l.UntilOk(40, Next))} s later");
        await l.StopAll();
        await l.StartAll(n);
        await l.EmptyFullQueue();
        await l.Psql("putback.sql", id);
        await l.StopAll();
        await l.StartAll(n);
        await Check(l, name);
    }

    // What happens when the put-back is typed from the description, one statement at a time.
    [Theory]
    [InlineData("no transaction, state first")]
    [InlineData("no transaction, messages first")]
    [InlineData("transaction, held rows kept, run twice")]
    public async Task ByHand(string how)
    {
        var name = $"ByHand ({how})";
        await using var l = await Lab.Create(s, 1, true);
        await l.Save("a1", "b:1", "a2");
        await l.AttemptRunning();
        await SaveNext(l);
        var id = await l.IdFromLog();
        await l.Psql("hold.sql", id);
        await l.UntilOk(40, Next);
        await l.EmptyFullQueue();
        var x = Lab.Sql("putback.sql", id).Split('\n', StringSplitOptions.RemoveEmptyEntries);
        var sql = how switch
        {
            "no transaction, state first" => string.Join("\nSELECT pg_sleep(3);\n", x[1], x[2], x[3], x[4]),
            "no transaction, messages first" => string.Join("\nSELECT pg_sleep(3);\n", x[2], x[1], x[3], x[4]),
            _ => string.Join('\n', x[0], x[1], x[2], x[5]),
        };
        var r = await l.PsqlText(sql);
        Say($"{name}: {r.Out}");
        if (how.StartsWith("transaction")) { await l.UntilBad(20); await Task.Delay(3000); await l.PsqlText(sql); }
        Say($"{name}: {(await l.Final()).Text}");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task FarCreated(int n)
    {
        var name = $"FarCreated n={n}";
        await using var l = await Lab.Create(s, n, true);
        await l.Save("b:1");
        await l.AttemptRunning();
        await SaveNext(l);
        var id = await l.IdFromLog();
        await l.PsqlText($"""UPDATE "OutboxState" SET "Created" = "Created" + interval '10 years' WHERE "OutboxId" = '{id}';""");
        Say($"{name}: 3 delivered {F(await l.UntilOk(40, Next))} s later; {await Latency(l)}");
        await l.EmptyFullQueue();
        await Check(l, name);
    }
}
