using System.Text;
using Npgsql;
using Orders.Api.Domain;

namespace Orders.Api.Infrastructure;

public sealed class ConcurrencyException(Guid streamId, int expectedVersion)
    : Exception($"Stream {streamId} changed after version {expectedVersion}");

public sealed class EventStore(NpgsqlDataSource db)
{
    // Kafka's default limit is about 1 MB for the message with its key and headers. Lower this if your topic's is lower.
    // This counts the JSON that System.Text.Json writes, where a non-ASCII character is an escape of 6 bytes (\u4E2D). The outbox
    // sends it as 2 to 4 bytes of UTF-8, so text in Chinese, for example, is refused earlier than Kafka would.
    private const int MaxEventBytes = 900_000;

    public async Task<(OrderState State, int Version)> LoadAsync(Guid streamId, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("select type, data::text from events where stream_id = $1 order by version");
        cmd.Parameters.Add(new NpgsqlParameter { Value = streamId });

        var state = OrderState.Initial;
        var version = 0;
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            state = state.Apply(EventSerializer.Deserialize(reader.GetString(0), reader.GetString(1)));
            version++;
        }

        return (state, version);
    }

    /// <summary>
    /// Appends events AND their outbox messages in one database transaction.
    /// Either both are stored or neither is: there is no window where the state changed
    /// but the message was lost (or a message was sent for a change that never happened).
    /// </summary>
    public async Task AppendAsync(Guid streamId, int expectedVersion, IReadOnlyList<OrderEvent> events, CancellationToken ct)
    {
        if (events.Count == 0) return;

        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var version = expectedVersion;
        foreach (var e in events)
        {
            version++;
            var type = EventSerializer.TypeName(e);
            var json = EventSerializer.Serialize(e);
            // Refuse it here, where the client gets an error: once committed, Kafka would never accept it.
            if (Encoding.UTF8.GetByteCount(json) > MaxEventBytes) throw new DomainException($"{type} is too large to publish");

            await using (var insertEvent = new NpgsqlCommand(
                "insert into events (stream_id, version, type, data) values ($1, $2, $3, $4::jsonb)", conn, tx))
            {
                insertEvent.Parameters.Add(new NpgsqlParameter { Value = streamId });
                insertEvent.Parameters.Add(new NpgsqlParameter { Value = version });
                insertEvent.Parameters.Add(new NpgsqlParameter { Value = type });
                insertEvent.Parameters.Add(new NpgsqlParameter { Value = json });
                try
                {
                    await insertEvent.ExecuteNonQueryAsync(ct);
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UniqueViolation)
                {
                    throw new ConcurrencyException(streamId, expectedVersion);
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UntranslatableCharacter)
                {
                    throw new DomainException($"{type} contains a character that cannot be stored"); // \u0000: jsonb refuses it, every time
                }
            }

            await using (var insertOutbox = new NpgsqlCommand(
                "insert into outbox (id, stream_id, type, payload) values ($1, $2, $3, $4::jsonb)", conn, tx))
            {
                insertOutbox.Parameters.Add(new NpgsqlParameter { Value = Guid.CreateVersion7() });
                insertOutbox.Parameters.Add(new NpgsqlParameter { Value = streamId });
                insertOutbox.Parameters.Add(new NpgsqlParameter { Value = type });
                insertOutbox.Parameters.Add(new NpgsqlParameter { Value = json });
                await insertOutbox.ExecuteNonQueryAsync(ct);
            }
        }

        await tx.CommitAsync(ct);
    }
}
