using System.Net;
using System.Net.Sockets;
using Npgsql;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;

namespace Orders.Tests;

/// <summary>The schema step runs at every start, on databases that hold data and next to replicas that are working.</summary>
[Collection(nameof(InfrastructureCollection))]
public class SchemaUpgradeTests(Infrastructure infra)
{
    /// <summary>An index build on a large table takes longer than Npgsql's default of 30 s. If it timed out, everything would roll
    /// back and the next start would fail in the same way. Here a lock makes the step slow, and the timeout is 1 s.
    /// Without the index there is something to upgrade: on an up-to-date database the step takes no lock.</summary>
    [Fact]
    public async Task A_schema_step_longer_than_the_command_timeout_still_finishes()
    {
        await infra.ExecuteAsync("drop index outbox_parked");
        await using var db = NpgsqlDataSource.Create(infra.PostgresConnectionString + ";Command Timeout=1");
        await using var other = await infra.Db.OpenConnectionAsync();
        await using var tx = await other.BeginTransactionAsync();
        await using (var tableLock = new NpgsqlCommand("lock table outbox in access exclusive mode", other, tx)) await tableLock.ExecuteNonQueryAsync();

        var schema = new Schema(db).EnsureAsync();
        await Task.Delay(TimeSpan.FromSeconds(3));
        await tx.RollbackAsync();

        await schema.WaitAsync(TimeSpan.FromSeconds(30));
    }

    /// <summary>A pg_dump or a long report holds a read lock for as long as it runs, and a busy replica holds write locks. If the schema
    /// step waited for one of them, every new order would wait behind the step.</summary>
    [Theory]
    [InlineData("select count(*) from dead_letters")]
    [InlineData("lock table events, outbox, processed_messages, dead_letters, order_summaries in access share mode")]
    [InlineData("lock table events, outbox, processed_messages, dead_letters, order_summaries in row exclusive mode")]
    public async Task On_an_up_to_date_database_a_start_does_not_wait_for_open_transactions_and_nobody_waits_for_it(string openTransaction)
    {
        await using var other = await infra.Db.OpenConnectionAsync();
        await using var tx = await other.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand(openTransaction, other, tx)) await hold.ExecuteNonQueryAsync();

        var schema = new Schema(infra.Db).EnsureAsync();
        await Task.WhenAny(schema, Task.Delay(TimeSpan.FromSeconds(2)));

        await using (var api = await infra.Db.OpenConnectionAsync())
        await using (var order = await api.BeginTransactionAsync()) // rolled back, so no relay in another test sees the row
        {
            await using var insert = new NpgsqlCommand("insert into outbox (id, stream_id, type, payload) values (gen_random_uuid(), gen_random_uuid(), 'Test', '{}')", api, order);
            insert.CommandTimeout = 5;
            await insert.ExecuteNonQueryAsync();
        }
        await schema.WaitAsync(TimeSpan.FromSeconds(30));
    }

    /// <summary>A real upgrade needs its locks. It gives up after a while, so that new orders can go on, and the next start tries again.</summary>
    [Fact]
    public async Task An_upgrade_that_cannot_get_its_lock_fails_instead_of_blocking_new_orders()
    {
        await infra.ExecuteAsync("drop index dead_letters_open_by_key_hash; create index dead_letters_open_by_key on dead_letters (entity_key, parked_seq) where resolved_at is null");
        await using var other = await infra.Db.OpenConnectionAsync();
        await using var tx = await other.BeginTransactionAsync();
        await using (var report = new NpgsqlCommand("select count(*) from dead_letters", other, tx)) await report.ExecuteNonQueryAsync();

        var error = await Assert.ThrowsAsync<PostgresException>(() => new Schema(infra.Db).EnsureAsync().WaitAsync(TimeSpan.FromSeconds(40)));
        Assert.Equal(PostgresErrorCodes.LockNotAvailable, error.SqlState);

        await tx.RollbackAsync();
        await new Schema(infra.Db).EnsureAsync();
        Assert.Equal(1, await infra.CountAsync("select count(*) from pg_indexes where indexname = 'dead_letters_open_by_key_hash'"));
    }

    /// <summary>The network drops while an upgrade runs. PostgreSQL does not notice, and finishes the step. It must not wait for a commit
    /// that never comes: that would keep the lock on the outbox, and every new order would wait.</summary>
    [Fact]
    public async Task An_upgrade_whose_connection_drops_leaves_no_lock_behind()
    {
        await infra.ExecuteAsync("drop index outbox_published");
        await using var network = new Network(new NpgsqlConnectionStringBuilder(infra.PostgresConnectionString));
        await using var db = NpgsqlDataSource.Create(network.ConnectionString);
        await using var other = await infra.Db.OpenConnectionAsync();
        await using var tx = await other.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand("lock table outbox in row exclusive mode", other, tx)) await hold.ExecuteNonQueryAsync();

        var schema = new Schema(db).EnsureAsync();
        var deadline = DateTime.UtcNow.AddSeconds(8); // the step gives up waiting for the lock after 10 s
        while (await infra.CountAsync("select count(*) from pg_locks where not granted and relation = 'outbox'::regclass") == 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "The schema step never waited for the lock");
            await Task.Delay(50);
        }
        network.Drop();
        await tx.RollbackAsync(); // now PostgreSQL finishes the step

        await using (var api = await infra.Db.OpenConnectionAsync())
        await using (var order = await api.BeginTransactionAsync()) // rolled back, so no relay in another test sees the row
        {
            await using var insert = new NpgsqlCommand("insert into outbox (id, stream_id, type, payload) values (gen_random_uuid(), gen_random_uuid(), 'Test', '{}')", api, order);
            insert.CommandTimeout = 10;
            await insert.ExecuteNonQueryAsync();
        }
        Assert.Equal(1, await infra.CountAsync("select count(*) from pg_indexes where indexname = 'outbox_published'"));

        await network.DisposeAsync(); // closes the connections, so that the client hears of it and the step ends
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => schema.WaitAsync(TimeSpan.FromSeconds(30)));
    }

    /// <summary>With a stricter default, a start that waited for another replica would not see the columns which that one added,
    /// and would fail when it adds them again.</summary>
    [Theory]
    [InlineData("repeatable read")]
    [InlineData("serializable")]
    public async Task Replicas_that_start_together_on_a_new_database_all_succeed_whatever_the_default_isolation_level_is(string isolation)
    {
        var name = "schema_" + Guid.NewGuid().ToString("N");
        await infra.ExecuteAsync($"create database {name}");
        await infra.ExecuteAsync($"alter database {name} set default_transaction_isolation = '{isolation}'");
        var connection = new NpgsqlConnectionStringBuilder(infra.PostgresConnectionString) { Database = name };
        await using var db = NpgsqlDataSource.Create(connection);
        await using var other = await db.OpenConnectionAsync();
        await using var tx = await other.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand("select pg_advisory_xact_lock(7426)", other, tx)) await hold.ExecuteNonQueryAsync();

        var starts = Enumerable.Range(0, 3).Select(_ => new Schema(db).EnsureAsync()).ToArray();
        var deadline = DateTime.UtcNow.AddSeconds(8);
        while (await infra.CountAsync("select count(*) from pg_locks where not granted and locktype = 'advisory' and objid = 7426") < 3)
        {
            Assert.True(DateTime.UtcNow < deadline, "The three starts never waited together");
            await Task.Delay(50);
        }
        await tx.RollbackAsync();

        await Task.WhenAll(starts).WaitAsync(TimeSpan.FromSeconds(30));
    }

    /// <summary>Older versions did not record a skipped message as processed.</summary>
    [Fact]
    public async Task A_message_skipped_before_the_upgrade_is_not_applied_when_it_is_delivered_again()
    {
        Guid order = Guid.NewGuid(), skipped = Guid.NewGuid();
        await infra.ExecuteAsync("""
            insert into dead_letters (message_id, type, payload, error, resolved_at, resolution)
            values ($1, 'OrderPlaced', '{}', 'boom', now() - interval '2 days', 'skipped')
            """, skipped);

        await new Schema(infra.Db).EnsureAsync();

        var projector = new OrderSummaryProjector(infra.Db);
        var payload = EventSerializer.Serialize(new OrderPlaced(order, "c-1", 10m, DateTimeOffset.UtcNow));
        Assert.False(await projector.HandleAsync(skipped, nameof(OrderPlaced), payload, default));
        Assert.Null(await projector.GetAsync(order, default));
    }

    /// <summary>In a database of its own, because the other tests share theirs.</summary>
    [Fact]
    public async Task A_message_parked_before_its_position_was_stored_survives_the_upgrade_and_can_be_replayed()
    {
        var name = "schema_" + Guid.NewGuid().ToString("N");
        await infra.ExecuteAsync($"create database {name}");
        await using var db = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(infra.PostgresConnectionString) { Database = name });
        await new Schema(db).EnsureAsync();
        Guid order = Guid.NewGuid(), message = Guid.NewGuid();
        await using (var old = db.CreateCommand($"""
            alter table dead_letters drop column if exists kafka_topic, drop column if exists kafka_partition, drop column if exists kafka_offset;
            insert into dead_letters (message_id, type, payload, error, entity_key)
            values ('{message}', 'OrderPlaced', '{EventSerializer.Serialize(new OrderPlaced(order, "c-1", 10m, DateTimeOffset.UtcNow))}', 'boom', '{order}')
            """)) await old.ExecuteNonQueryAsync();

        await new Schema(db).EnsureAsync();
        await new Schema(db).EnsureAsync(); // and the next start finds nothing to do

        var projector = new OrderSummaryProjector(db);
        var replayer = new DeadLetterReplayer(db, projector);
        var parked = Assert.Single(await replayer.ListOpenAsync(order.ToString(), default));
        Assert.Equal((message, null, null, null), (parked.MessageId, parked.Topic, parked.Partition, parked.Offset));
        Assert.Equal(new ReplayResult(1, null, null), await replayer.ReplayAsync(order.ToString(), default));
        Assert.Equal("Placed", (await projector.GetAsync(order, default))?.Status);
    }

    /// <summary>Skipping a parked message locks dead_letters, then processed_messages. An upgrade must take them in the same order.</summary>
    [Fact]
    public async Task A_replica_that_starts_does_not_deadlock_with_a_skip()
    {
        await infra.ExecuteAsync("drop index dead_letters_open_by_key_hash, processed_messages_at");
        await using var other = await infra.Db.OpenConnectionAsync();
        await using var skip = await other.BeginTransactionAsync();
        await using (var first = new NpgsqlCommand("update dead_letters set resolved_at = now() where message_id = gen_random_uuid()", other, skip))
            await first.ExecuteNonQueryAsync();

        var schema = new Schema(infra.Db).EnsureAsync();
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (await infra.CountAsync("select count(*) from pg_locks where not granted and relation = 'dead_letters'::regclass") == 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "The schema step never waited for the skip");
            await Task.Delay(50);
        }

        await using (var second = new NpgsqlCommand("insert into processed_messages (consumer, message_id) values ('schema-test', gen_random_uuid())", other, skip))
            await second.ExecuteNonQueryAsync();
        await skip.CommitAsync();
        await schema.WaitAsync(TimeSpan.FromSeconds(30));
    }

    /// <summary>Forwards connections to PostgreSQL. After Drop it passes nothing on in either direction, and tells nobody.</summary>
    private sealed class Network : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _closed = new();
        private readonly Task _accepting;
        private volatile bool _dropped;

        public string ConnectionString { get; }

        public Network(NpgsqlConnectionStringBuilder server)
        {
            _listener.Start();
            _accepting = AcceptAsync(server.Host!, server.Port);
            ConnectionString = new NpgsqlConnectionStringBuilder(server.ConnectionString)
            {
                Host = "127.0.0.1",
                Port = ((IPEndPoint)_listener.LocalEndpoint).Port,
            }.ConnectionString;
        }

        public void Drop() => _dropped = true;

        private async Task AcceptAsync(string host, int port)
        {
            var connections = new List<Task>();
            try
            {
                while (true) connections.Add(ForwardAsync(await _listener.AcceptTcpClientAsync(_closed.Token), host, port));
            }
            catch (OperationCanceledException) { }
            await Task.WhenAll(connections);
        }

        private async Task ForwardAsync(TcpClient client, string host, int port)
        {
            using (client)
            using (var server = new TcpClient())
            {
                await server.ConnectAsync(host, port, _closed.Token);
                await Task.WhenAny(PumpAsync(client, server), PumpAsync(server, client));
            }
        }

        private async Task PumpAsync(TcpClient from, TcpClient to)
        {
            var buffer = new byte[8192];
            try
            {
                int read;
                while ((read = await from.GetStream().ReadAsync(buffer, _closed.Token)) > 0)
                    if (!_dropped) await to.GetStream().WriteAsync(buffer.AsMemory(0, read), _closed.Token);
            }
            catch (Exception ex) when (ex is IOException or OperationCanceledException or ObjectDisposedException or InvalidOperationException) { } // closed
        }

        public async ValueTask DisposeAsync()
        {
            await _closed.CancelAsync();
            _listener.Stop();
            await _accepting;
        }
    }
}
