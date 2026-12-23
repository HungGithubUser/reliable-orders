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
            published_at timestamptz null,
            seq          bigint generated always as identity,  -- the relay's order: the order the rows were inserted in
            parked_at    timestamptz null,          -- Kafka will never accept this row; it and the order's later rows wait until it is released or marked published
            park_reason  text        null
        );
        -- The relay publishes in seq order. created_at cannot be the order: now() is the transaction's start time, so
        -- all rows of one transaction share it, and the id is a version 7 UUID, random within one millisecond.
        -- seq is handed out at insert, not at commit. For one order that is still the right order: its transactions
        -- insert the event first, and unique (stream_id, version) makes the second writer wait there for the first.
        -- A database created before seq existed: number its rows in the old relay order, then continue from there.
        do $$
        begin
            if not exists (select 1 from information_schema.columns
                           where table_schema = current_schema() and table_name = 'outbox' and column_name = 'seq') then
                alter table outbox add column seq bigint;
                update outbox o set seq = n.seq
                from (select id, row_number() over (order by created_at, id) as seq from outbox) n where n.id = o.id;
                alter table outbox alter column seq set not null;
                alter table outbox alter column seq add generated always as identity;
                perform setval(pg_get_serial_sequence('outbox', 'seq'), (select coalesce(max(seq), 0) + 1 from outbox), false);
            end if;
        end $$;
        drop index if exists outbox_unpublished;
        create index if not exists outbox_unpublished_seq on outbox (seq) where published_at is null;
        -- A database created before parked_at existed. Checked first: even a no-op ALTER waits for a relay that is publishing.
        do $$
        begin
            if not exists (select 1 from information_schema.columns
                           where table_schema = current_schema() and table_name = 'outbox' and column_name = 'parked_at') then
                alter table outbox add column parked_at timestamptz, add column park_reason text;
            end if;
        end $$;
        create index if not exists outbox_published on outbox (published_at) where published_at is not null; -- for OutboxCleanup
        create index if not exists outbox_parked on outbox (stream_id) where parked_at is not null and published_at is null;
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
        -- A hash index, because a B-tree refuses values over about 2,700 bytes. Kafka does not limit a key, and a message that
        -- cannot be parked blocks its partition.
        drop index if exists dead_letters_open_by_key;
        create index if not exists dead_letters_open_by_key_hash on dead_letters using hash (entity_key) where resolved_at is null;

        -- Down here on purpose: a skip locks dead_letters first and then processed_messages, so this step must do the same.
        create index if not exists processed_messages_at on processed_messages (processed_at); -- for OutboxCleanup
        -- Older versions did not record a skipped message as processed, so a redelivery could still apply it. 21 days: see OutboxCleanup.
        insert into processed_messages (consumer, message_id, processed_at)
        select 'order-summaries', message_id, resolved_at from dead_letters
        where resolution = 'skipped' and resolved_at > now() - interval '21 days'
        on conflict do nothing;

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
        cmd.CommandTimeout = 0; // building an index on a large table can take minutes; a timeout would undo it, at every start again
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
