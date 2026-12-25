using System.Diagnostics;
using System.Text;
using System.Text.RegularExpressions;
using DotNet.Testcontainers.Builders;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql;
using Xunit.Abstractions;

public class MigDb(DbContextOptions<MigDb> x) : DbContext(x);
[DbContext(typeof(MigDb)), Migration("20260101000001_AddIndex")]
public class AddIndex : Migration
{
    protected override void Up(MigrationBuilder b) => b.Sql("CREATE INDEX CONCURRENTLY ix_orders_total ON orders (total_cents);", suppressTransaction: true);
}

public class Cross(ITestOutputHelper o)
{
    void Log(string s) => o.WriteLine($"@@ {s}");

    [Theory, InlineData(14), InlineData(16)]
    public async Task J_newer_dump_in_older_server(int v)
    {
        await using var src = Kit.Pg(18); await src.StartAsync();
        var s = await src.Psql(Fx.Schema + "CREATE ROLE web_user; ALTER TABLE orders ENABLE ROW LEVEL SECURITY; CREATE POLICY p ON orders TO web_user USING (true); CREATE EXTENSION pg_stat_statements;"); Assert.Equal("", Kit.Err(s.Text));
        var dump = (await src.Sh("pg_dump -U postgres --schema-only --no-owner --no-privileges --no-subscriptions --lock-wait-timeout=5s -d app")).Stdout;
        async Task<(long, string)> Try(string text, string? first)
        {
            await using var c = Kit.Pg(v); await c.StartAsync(); if (first != null) await c.One(first);
            await c.CopyAsync(Encoding.UTF8.GetBytes(text), "/tmp/schema.sql"); var r = await c.Sh("psql -X -U postgres -d app -v ON_ERROR_STOP=1 < /tmp/schema.sql"); return (r.ExitCode ?? -1, Kit.Err(r.Stdout));
        }
        var asIs = await Try(dump, null); Log($"18 dump into {v}, as it is: {asIs}"); Assert.Contains("transaction_timeout", asIs.Item2);
        var cut = Regex.Replace(dump, @"^SET transaction_timeout.*\n", "", RegexOptions.Multiline);
        var noRole = await Try(cut, null); Log($"line removed: {noRole}"); Assert.Contains("role \"web_user\" does not exist", noRole.Item2);
        var both = await Try(cut, "CREATE ROLE web_user;"); Log($"line removed and role made: {both}"); Assert.Equal((0L, ""), both);
        var ext = await Try(cut.Replace("EXISTS pg_stat_statements", "EXISTS made_up_ext"), "CREATE ROLE web_user;"); Log($"unknown extension: {ext}"); Assert.Contains("made_up_ext", ext.Item2);
    }

    [Theory, InlineData(14), InlineData(16), InlineData(18)]
    public async Task K_npgsql_command_timeout_in_a_migration(int v)
    {
        await using var c = Kit.Pg(v); await c.StartAsync(); await c.Psql(Fx.Schema);
        async Task<(long, string)> Migrate(string extra)
        {
            // an old open transaction makes the build take 45 seconds
            var old = c.Psql("BEGIN; LOCK TABLE orders IN ROW EXCLUSIVE MODE; SELECT pg_sleep(45); COMMIT;"); await Task.Delay(1500);
            await using var db = new MigDb(new DbContextOptionsBuilder<MigDb>().UseNpgsql(c.GetConnectionString() + extra).Options); var sw = Stopwatch.StartNew(); var e = "no error";
            try { await db.Database.MigrateAsync(); } catch (Exception x) { e = x.GetType().Name + ": " + x.Message + " / " + x.InnerException?.Message; }
            var ms = sw.ElapsedMilliseconds; await old; return (ms, e + ", index valid: " + await c.One("SELECT indisvalid FROM pg_index WHERE indexrelid=to_regclass('ix_orders_total')"));
        }
        var def = await Migrate(""); Log($"{v} default Command Timeout: {def}"); Assert.InRange(def.Item1, 29000, 40000); Assert.EndsWith("valid: f", def.Item2);
        await c.One("DROP INDEX CONCURRENTLY ix_orders_total");
        var zero = await Migrate(";Command Timeout=0"); Log($"{v} Command Timeout=0: {zero}"); Assert.True(zero.Item1 > 40000); Assert.Equal("no error, index valid: t", zero.Item2);
    }

    [Theory, InlineData(14), InlineData(16), InlineData(18)]
    public async Task L_rails_remove_index_concurrently(int v)
    {
        await using var c = Kit.Pg(v, true, "-c", "log_statement=all"); await c.StartAsync(); await c.Psql(Fx.Schema + "CREATE INDEX ix_a ON orders(status); CREATE INDEX ix_b ON orders(status);");
        const string rb = """
            require "active_record"
            ActiveRecord::Base.establish_connection(adapter: "postgresql", host: ENV["PGIP"], username: "postgres", password: "postgres", database: "app")
            require "fileutils"
            def go(n, name, ddl)
              d = "/tmp/m#{n}"; FileUtils.mkdir_p(d)
              File.write("#{d}/2026010100000#{n}_drop_index#{n}.rb", "class DropIndex#{n} < ActiveRecord::Migration[8.1]\n#{ddl}\ndef change\nremove_index :orders, :status, name: :#{name}, algorithm: :concurrently\nend\nend\n")
              ActiveRecord::MigrationContext.new(d).up
              puts "RESULT #{n} no error"
            rescue => e
              puts "RESULT #{n} #{e.message.lines.reject { |l| l.strip.empty? }.last(3).join(' ').gsub(/\s+/, ' ')}"
            end
            puts "RESULT ar #{ActiveRecord.version}"
            go(1, "ix_a", "disable_ddl_transaction!")
            go(2, "ix_b", "")
            """;
        await using var r = new ContainerBuilder("ruby:3.4").WithEntrypoint("sleep", "3000").WithEnvironment("PGIP", c.IpAddress).Build(); await r.StartAsync();
        await r.CopyAsync(Encoding.UTF8.GetBytes(rb), "/tmp/go.rb");
        var g = await r.ExecAsync(["sh", "-c", "gem install activerecord -v 8.1.4.1 --no-document 2>&1 && gem install pg --no-document 2>&1"]); Assert.True(g.ExitCode == 0, g.Stdout);
        var x = await r.ExecAsync(["sh", "-c", "ruby /tmp/go.rb 2>&1"]); var log = (await c.GetLogsAsync()).Stderr; var left = await c.One("SELECT string_agg(indexname,',') FROM pg_indexes WHERE indexname IN ('ix_a','ix_b')");
        foreach (var l in x.Stdout.Split('\n').Where(l => l.StartsWith("RESULT"))) Log($"{v} {l}"); Log($"{v} sent: {string.Join(" / ", Regex.Matches(log, "DROP INDEX.*").Select(m => m.Value.Trim()).Distinct())}; left: {left}");
        if (!x.Stdout.Contains("RESULT")) o.WriteLine(x.Stdout);
        Assert.Contains("RESULT 1 no error", x.Stdout); Assert.Contains("transaction block", x.Stdout); Assert.Equal("ix_b", left);
    }

    [Fact]
    public async Task M_pooler_in_transaction_mode()
    {
        await using var c = Kit.Pg(18, true, "-c", "password_encryption=scram-sha-256"); await c.StartAsync(); await c.One("ALTER ROLE postgres SET statement_timeout='77s'");
        await using var p = new ContainerBuilder("edoburu/pgbouncer:latest").WithEnvironment("DB_HOST", c.IpAddress).WithEnvironment("DB_USER", "postgres").WithEnvironment("DB_PASSWORD", "postgres").WithEnvironment("AUTH_TYPE", "scram-sha-256").WithEnvironment("POOL_MODE", "transaction").WithPortBinding(5432, true).Build(); await p.StartAsync();
        var cs = $"Host={p.Hostname};Port={p.GetMappedPublicPort(5432)};Username=postgres;Password=postgres;Database=app;Pooling=false;No Reset On Close=true";
        NpgsqlConnection? a = null; for (var i = 0; ; i++) try { a = new(cs); await a.OpenAsync(); break; } catch when (i < 20) { await Task.Delay(1000); }
        await using var b = new NpgsqlConnection(cs); await b.OpenAsync();
        async Task<string> S(NpgsqlConnection k, string q) { await using var m = new NpgsqlCommand(q, k); return (await m.ExecuteScalarAsync())?.ToString() ?? ""; }
        await S(a!, "SET statement_timeout = 0"); await S(b, "BEGIN"); var other = await S(b, "SHOW statement_timeout"); var mine = await S(a!, "SHOW statement_timeout"); await S(b, "ROLLBACK");
        Log($"pooler: the session that ran SET now sees {mine}; another client got {other}"); Assert.Equal("77s", mine); Assert.Equal("0", other);
        // the lines in queries.sql leave nothing behind
        await S(a!, "SELECT 1"); await using (var m = new NpgsqlCommand(Kit.Load()[0].Sql.Replace("'30s'", "'29s'"), a)) await m.ExecuteNonQueryAsync();
        await S(b, "BEGIN"); var x = await S(b, "SHOW statement_timeout"); var y = await S(a!, "SHOW statement_timeout"); await S(b, "ROLLBACK"); Log($"after a query of the file: {x}, {y}"); Assert.DoesNotContain("29s", x + y);
        await a!.DisposeAsync();
    }
}
