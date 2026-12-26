using System.Diagnostics;
using Npgsql;
using Testcontainers.PostgreSql;

// Plan, predictions and stop rules were fixed before the first run. SHA-256 of that text: 2559c2f8f37955c02972f989ea73fa796c1c22c5f2e1bdb88389de1006f2a1fc
public class LatestRowPerItem(ITestOutputHelper log)
{
    [Fact] public Task Rows30k() => Run(30_000, "fk", "idx");
    [Fact] public Task Rows300k() => Run(300_000, "fk", "idx");
    [Fact] public Task Rows3mFk() => Run(3_000_000, "fk");
    [Fact] public Task Rows3mIdx() => Run(3_000_000, "idx");

    async Task Run(int children, params string[] indexes)
    {
        var dir = Directory.CreateTempSubdirectory("latest").FullName;
        var src = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../child"));
        Assert.Equal(0, Exec("bash", Path.Combine(src, "build.sh"), dir));

        await using var pg = new PostgreSqlBuilder("postgres:18.7-alpine").Build();
        await pg.StartAsync();
        var cs = pg.GetConnectionString();
        await using var db = NpgsqlDataSource.Create(cs + ";Command Timeout=600");
        log.WriteLine("SERVER|" + await db.CreateCommand("SELECT version()").ExecuteScalarAsync() + "|cpus " + Environment.ProcessorCount);
        await Sql(db, $"""
            CREATE TABLE "Parents" ("Id" int PRIMARY KEY, "GroupId" int NOT NULL, "Name" text NOT NULL);
            CREATE TABLE "Children" ("Id" int PRIMARY KEY, "ParentId" int NOT NULL, "CreatedAt" timestamptz NOT NULL, "Status" text NOT NULL, "Note" text NOT NULL);
            INSERT INTO "Parents"
            SELECT id, CASE WHEN r <= 1 THEN 1 WHEN r <= 21 THEN 20 WHEN r <= 121 THEN 100 WHEN r <= 621 THEN 500 WHEN r <= 1621 THEN 1000
                            WHEN r <= 4121 THEN 2500 WHEN r <= 9121 THEN 5000 ELSE 9 END, 'parent ' || id
            FROM (SELECT id, row_number() OVER (ORDER BY id <> 7777, id <> 5000, md5(id::text)) r FROM generate_series(1, 10000) id) x ORDER BY id;
            INSERT INTO "Children"
            SELECT n, k + k / 99 + 1, timestamptz '2020-01-01 00:00:00+00' + n * interval '1 second',
                   (ARRAY['new','paid','sent','done'])[1 + n % 4], rpad(md5(n::text), 128, 'x')
            FROM (SELECT n, (n - 1) % 9900 k FROM generate_series(1, {children}) n) x ORDER BY n;
            CREATE INDEX "IX_Parents_GroupId" ON "Parents" ("GroupId");
            ALTER TABLE "Children" ADD FOREIGN KEY ("ParentId") REFERENCES "Parents" ("Id");
            """);
        var failed = false;
        foreach (var index in indexes)
        {
            await Sql(db, index == "fk"
                ? """DROP INDEX IF EXISTS "IX_Children_Date"; CREATE INDEX "IX_Children_ParentId" ON "Children" ("ParentId")"""
                : """DROP INDEX IF EXISTS "IX_Children_ParentId"; CREATE INDEX "IX_Children_Date" ON "Children" ("ParentId", "CreatedAt")""");
            await Sql(db, "VACUUM ANALYZE");
            var label = $"{children}|{index}";
            foreach (var v in new[] { 9, 10, 11 })
                failed |= Exec(v == 11 ? dir + "/dn11/dotnet" : "dotnet", $"{dir}/app{v}/App.dll", cs, label, "shapes") != 0;
            failed |= Exec("dotnet", $"{dir}/app10/App.dll", cs, label, "sweep") != 0;
        }
        Assert.False(failed, "a case failed, returned other rows or read another number of rows: see the log");
    }

    static async Task Sql(NpgsqlDataSource db, string sql) { await using var c = db.CreateCommand(sql); await c.ExecuteNonQueryAsync(); }

    int Exec(string file, params string[] args)
    {
        var psi = new ProcessStartInfo(file, args) { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var k in psi.Environment.Keys.Where(k => k.StartsWith("MSBUILD", StringComparison.OrdinalIgnoreCase) || k.StartsWith("DOTNET_", StringComparison.Ordinal)).ToList()) psi.Environment.Remove(k);
        using var p = Process.Start(psi)!;
        var err = p.StandardError.ReadToEndAsync();
        while (p.StandardOutput.ReadLine() is { } line) log.WriteLine(line);
        p.WaitForExit();
        if (p.ExitCode != 0) log.WriteLine($"EXIT {p.ExitCode} {err.Result}");
        return p.ExitCode;
    }
}
