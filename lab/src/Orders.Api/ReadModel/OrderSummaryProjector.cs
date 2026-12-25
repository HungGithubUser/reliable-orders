using Npgsql;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;

namespace Orders.Api.ReadModel;

public sealed record OrderSummary(Guid OrderId, string CustomerId, decimal Amount, string Status, DateTimeOffset UpdatedAt);

/// <summary>An event that changes an order arrived, but the read model does not have the order (yet).</summary>
public sealed class OrderNotInReadModelException(string type) : Exception($"{type} for an order that is not in the read model");

/// <summary>
/// Idempotent consumer: the message id is recorded in the SAME transaction as the read-model change.
/// A redelivered message finds its id already there and changes nothing.
/// </summary>
public sealed class OrderSummaryProjector(NpgsqlDataSource db)
{
    public const string ConsumerName = "order-summaries";

    /// <returns>true if the message was applied, false if it was a duplicate.</returns>
    public async Task<bool> HandleAsync(Guid messageId, string type, string payload, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        await using (var claim = new NpgsqlCommand(
            "insert into processed_messages (consumer, message_id) values ($1, $2) on conflict do nothing", conn, tx))
        {
            claim.Parameters.Add(new NpgsqlParameter { Value = ConsumerName });
            claim.Parameters.Add(new NpgsqlParameter { Value = messageId });
            if (await claim.ExecuteNonQueryAsync(ct) == 0)
            {
                return false; // already processed; the transaction rolls back on dispose
            }
        }

        var (sql, args) = EventSerializer.Deserialize(type, payload) switch
        {
            OrderPlaced p => ("""
                insert into order_summaries (order_id, customer_id, amount, status, updated_at)
                values ($1, $2, $3, 'Placed', $4) on conflict (order_id) do nothing
                """, new object[] { p.OrderId, p.CustomerId, p.Amount, p.At }),
            OrderPaid p => ("update order_summaries set status = 'Paid', updated_at = $2 where order_id = $1",
                new object[] { p.OrderId, p.At }),
            OrderCancelled c => ("update order_summaries set status = 'Cancelled', updated_at = $2 where order_id = $1",
                new object[] { c.OrderId, c.At }),
            var other => throw new InvalidOperationException($"No projection for {other.GetType().Name}"),
        };

        await using (var apply = new NpgsqlCommand(sql, conn, tx))
        {
            foreach (var arg in args) apply.Parameters.Add(new NpgsqlParameter { Value = arg });
            var changed = await apply.ExecuteNonQueryAsync(ct);
            // Committing here would record the event as processed although it changed nothing, and lose it.
            // The consumer retries this 5 times (about 3 s) before it parks the message. That is slow if you rebuild the read model
            // from a topic that has already deleted many OrderPlaced events: rebuild it from the events table instead.
            if (changed == 0 && type != nameof(OrderPlaced))
                throw new OrderNotInReadModelException(type);
        }

        await tx.CommitAsync(ct);
        return true;
    }

    public async Task<OrderSummary?> GetAsync(Guid orderId, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(
            "select order_id, customer_id, amount, status, updated_at from order_summaries where order_id = $1");
        cmd.Parameters.Add(new NpgsqlParameter { Value = orderId });
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct)
            ? new OrderSummary(r.GetGuid(0), r.GetString(1), r.GetDecimal(2), r.GetString(3), r.GetFieldValue<DateTimeOffset>(4))
            : null;
    }
}
