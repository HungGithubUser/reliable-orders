using Npgsql;

namespace Orders.Api.Infrastructure;

public sealed class Schema(NpgsqlDataSource db)
{
    public const string Sql = """
        -- Several replicas (or test hosts) may start at once; CREATE OR REPLACE FUNCTION fails when run concurrently.
        select pg_advisory_xact_lock(7426);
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
        -- Wake the relay when outbox rows commit, instead of waiting for its next poll. NOTIFY is delivered only when
        -- the inserting transaction commits (never for a rollback), and repeated notifications in one transaction
        -- collapse into one. Statement-level, so a 50-row insert sends one notification, not 50.
        create or replace function outbox_notify() returns trigger language plpgsql as $$
        begin
            perform pg_notify('outbox', '');
            return null;
        end $$;
        create or replace trigger outbox_notify after insert on outbox for each statement execute function outbox_notify();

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
        -- Per-entity parking: once one message of an order is dead-lettered, the order's later messages are parked
        -- behind it (in arrival order) instead of being applied out of order. Other orders keep flowing.
        alter table dead_letters add column if not exists entity_key  text;        -- the Kafka key (order id)
        alter table dead_letters add column if not exists parked_seq  bigint generated always as identity;
        alter table dead_letters add column if not exists resolved_at timestamptz; -- set when replayed or skipped
        alter table dead_letters add column if not exists resolution  text;        -- 'replayed' | 'skipped'
        create index if not exists dead_letters_open_by_key on dead_letters (entity_key, parked_seq) where resolved_at is null;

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
