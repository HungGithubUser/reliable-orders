using Npgsql;

namespace Orders.Api.Infrastructure;

public sealed class Schema(NpgsqlDataSource db)
{
    public const string Sql = """
        create table if not exists events (
            global_position bigserial primary key,
            stream_id       uuid        not null,
            version         int         not null,
            type            text        not null,
            data            jsonb       not null,
            created_at      timestamptz not null default now(),
            unique (stream_id, version)            -- optimistic concurrency: two writers cannot both append version N
        );

        create table if not exists outbox (
            id           uuid primary key,          -- becomes the message id consumers deduplicate on
            stream_id    uuid        not null,      -- becomes the Kafka key, so one order's events stay in order
            type         text        not null,
            payload      jsonb       not null,
            created_at   timestamptz not null default now(),
            published_at timestamptz null
        );
        create index if not exists outbox_unpublished on outbox (created_at, id) where published_at is null;

        create table if not exists processed_messages (
            consumer     text not null,
            message_id   uuid not null,
            processed_at timestamptz not null default now(),
            primary key (consumer, message_id)
        );

        create table if not exists dead_letters (
            message_id uuid primary key,
            type       text not null,
            payload    text not null,
            error      text not null,
            failed_at  timestamptz not null default now()
        );
        alter table dead_letters
            add column if not exists key         text,
            add column if not exists topic       text,
            add column if not exists partition   int,
            add column if not exists "offset"    bigint,
            add column if not exists replayed_at timestamptz;

        create table if not exists order_summaries (
            order_id    uuid primary key,
            customer_id text        not null,
            amount      numeric     not null,
            status      text        not null,
            updated_at  timestamptz not null
        );
        """;

    public async Task EnsureAsync(CancellationToken ct = default)
    {
        await using var cmd = db.CreateCommand(Sql);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
