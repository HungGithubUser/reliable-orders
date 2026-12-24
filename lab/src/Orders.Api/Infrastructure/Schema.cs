using Npgsql;

namespace Orders.Api.Infrastructure;

public sealed class Schema(NpgsqlDataSource db)
{
    public const string Sql = """
        -- This runs at every start, next to replicas that are working. A statement that waits for a table lock makes everything
        -- behind it wait too, and even a no-op ALTER TABLE or CREATE INDEX IF NOT EXISTS takes that lock. So each step first looks
        -- whether there is anything to do, and a start on an up-to-date database makes nobody wait.

        -- Several replicas (or test hosts) may start at once; CREATE OR REPLACE FUNCTION fails when run concurrently.
        select pg_advisory_xact_lock(7426);
        -- A real upgrade does need the locks. If somebody keeps a table busy (pg_dump, a relay whose broker is down), new orders wait
        -- behind this step for at most 10 s per lock. Then the start fails, everything rolls back, and the next start tries again.
        -- The limit does not cover building an index, and every lock is held until the whole step ends. So once the step has changed
        -- the outbox, new orders wait for all index builds after that, also those on other tables.
        -- It is set after the line above, because waiting there blocks nobody.
        set local lock_timeout = '10s';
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
        do $$
        begin
            -- A database created before parked_at existed.
            if not exists (select 1 from information_schema.columns
                           where table_schema = current_schema() and table_name = 'outbox' and column_name = 'parked_at') then
                alter table outbox add column parked_at timestamptz, add column park_reason text;
            end if;
            if to_regclass('outbox_unpublished_seq') is null then
                create index outbox_unpublished_seq on outbox (seq) where published_at is null;
            end if;
            if to_regclass('outbox_published') is null then -- for OutboxCleanup
                create index outbox_published on outbox (published_at) where published_at is not null;
            end if;
            -- In a database from before parked rows could be skipped, this index lacks the published_at condition. It works too,
            -- and is only a little larger, so it is not rebuilt.
            if to_regclass('outbox_parked') is null then
                create index outbox_parked on outbox (stream_id) where parked_at is not null and published_at is null;
            end if;
        end $$;
        -- Wake the relay when outbox rows commit, instead of waiting for its next poll. NOTIFY is delivered only when
        -- the inserting transaction commits (never for a rollback), and repeated notifications in one transaction
        -- collapse into one. Statement-level, so a 50-row insert sends one notification, not 50.
        create or replace function outbox_notify() returns trigger language plpgsql as $$
        begin
            perform pg_notify('outbox', '');
            return null;
        end $$;
        do $$
        begin
            if not exists (select 1 from pg_trigger where tgrelid = 'outbox'::regclass and tgname = 'outbox_notify') then
                create trigger outbox_notify after insert on outbox for each statement execute function outbox_notify();
            end if;
        end $$;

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
        drop index if exists dead_letters_open_by_key; -- replaced by the hash index below
        do $$
        begin
            if not exists (select 1 from information_schema.columns
                           where table_schema = current_schema() and table_name = 'dead_letters' and column_name = 'resolution') then
                alter table dead_letters
                    add column entity_key  text,        -- the Kafka key (order id)
                    add column parked_seq  bigint generated always as identity,
                    add column resolved_at timestamptz, -- set when replayed or skipped
                    add column resolution  text;        -- 'replayed' | 'skipped'
            end if;
            -- Where the message is in Kafka. Null in rows from before these columns existed.
            if not exists (select 1 from information_schema.columns
                           where table_schema = current_schema() and table_name = 'dead_letters' and column_name = 'kafka_offset') and false then
                alter table dead_letters
                    add column kafka_topic     text,
                    add column kafka_partition int,
                    add column kafka_offset    bigint;
            end if;
            -- A hash index, because a B-tree refuses values over about 2,700 bytes. Kafka does not limit a key, and a message that
            -- cannot be parked blocks its partition.
            if to_regclass('dead_letters_open_by_key_hash') is null then
                create index dead_letters_open_by_key_hash on dead_letters using hash (entity_key) where resolved_at is null;
            end if;
            -- Down here on purpose: a skip locks dead_letters first and then processed_messages, so this step must do the same.
            if to_regclass('processed_messages_at') is null then -- for OutboxCleanup
                create index processed_messages_at on processed_messages (processed_at);
            end if;
        end $$;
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
        // Without a command timeout, only a TCP keepalive notices that the network dropped the connection. After two to three minutes
        // the start fails and can be tried again. (Npgsql's own KeepAlive does not help: it sends nothing while a command runs.)
        await using var template = db.CreateConnection();
        await using var conn = await template.CloneWithAsync(new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            TcpKeepAlive = true,
            TcpKeepAliveTime = 30,
            TcpKeepAliveInterval = 10,
            Pooling = false,
        }.ConnectionString, ct); // the clone keeps the data source's password
        await conn.OpenAsync(ct);
        // The commit goes along in the same batch. If it were a message of its own and the network dropped before it, PostgreSQL would
        // keep the transaction open, with its locks, for up to 16 minutes in a test, and all new orders would wait. After an error
        // PostgreSQL skips the rest of the batch, the commit too, and closing the connection rolls back.
        // Read committed, whatever the server's default is: a start that waited for another replica must see what that one did.
        await using var cmd = new NpgsqlCommand("begin isolation level read committed;" + Sql + "commit;", conn);
        cmd.CommandTimeout = 0; // building an index on a large table can take minutes; a timeout would undo it, at every start again
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
