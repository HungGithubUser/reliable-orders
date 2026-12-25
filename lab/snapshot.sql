-- PostgreSQL snapshot: nine short, read-only queries for a slow or stuck database.
-- Tested on PostgreSQL 14 and 18. Best moment: while it is slow or stuck. Run it once, not in a loop.
--
-- Run it with psql on the main server, not on a read replica:
--   psql -X -q -h HOST -U USER -d DATABASE -o snapshot.txt -f snapshot.sql
-- psql asks for the password itself. Do not put the password in the command or in this file.
-- An error in one query does not stop the others. Errors appear on your screen, not in snapshot.txt.
--
-- Reads:         PostgreSQL's own statistics, catalogs and seven settings.
-- Does not read: the rows in your tables. It does not ask for query texts either.
-- Changes:       nothing. Each query runs in its own read-only transaction that ends with ROLLBACK, and stops
--                after 30 seconds, or after 2 seconds of waiting for a lock.
--
-- Still visible in snapshot.txt: names of tables, columns, indexes and foreign keys, the names your apps give to
-- their connections, numbers of rows and scans, process numbers, times, and the PostgreSQL version.
-- READ snapshot.txt BEFORE YOU SEND IT. Replace any name of a person, customer or server.
--
-- Rights: any user that can log in. Best is a member of pg_read_all_stats. With another user, S2 and S4 can be
-- empty, and S3 too short, while there is a problem.

-- S1. Version, and since when the counters count
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT version(), stats_reset FROM pg_stat_database WHERE datname = current_database();
ROLLBACK;

-- S2. Which session waits for which? No rows = nobody waits for a lock now.
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT w.pid AS waiting_pid,
       date_trunc('second', now() - w.query_start) AS waiting_for,
       b.pid AS blocked_by,
       b.state AS blocker_state,
       date_trunc('second', now() - b.xact_start) AS blocker_open_for
FROM pg_stat_activity w
CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS x(pid)
LEFT JOIN pg_stat_activity b ON b.pid = x.pid
WHERE w.wait_event_type = 'Lock'
ORDER BY waiting_for DESC;
ROLLBACK;

-- S3. What are the connections doing?
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT state, application_name, count(*) AS connections,
       date_trunc('second', max(now() - state_change)) AS longest,
       current_setting('max_connections') AS server_limit
FROM pg_stat_activity
WHERE backend_type = 'client backend'
GROUP BY state, application_name
ORDER BY connections DESC;
ROLLBACK;

-- S4. The ten oldest open transactions
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT pid, application_name, state,
       date_trunc('second', now() - xact_start) AS open_for,
       date_trunc('second', now() - state_change) AS in_this_state_for
FROM pg_stat_activity
WHERE xact_start IS NOT NULL AND pid <> pg_backend_pid()
ORDER BY xact_start
LIMIT 10;
ROLLBACK;

-- S5. Which tables are read from start to end?
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT relname AS table_name,
       n_live_tup AS estimated_rows,
       seq_scan AS full_scans,
       seq_tup_read AS rows_read_by_full_scans,
       idx_scan AS index_scans
FROM pg_stat_user_tables
ORDER BY seq_tup_read DESC
LIMIT 10;
ROLLBACK;

-- S6. Foreign keys without an index that starts with their columns
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT c.conrelid::regclass AS table_name, c.conname AS foreign_key,
       pg_get_constraintdef(c.oid) AS definition
FROM pg_constraint c
WHERE c.contype = 'f'
  AND NOT EXISTS (
    SELECT 1 FROM pg_index i
    WHERE i.indrelid = c.conrelid AND i.indisvalid AND i.indpred IS NULL
      AND (i.indkey::int2[])[0:cardinality(c.conkey) - 1] @> c.conkey)
ORDER BY 1, 2;
ROLLBACK;

-- S7. Exact double indexes. During a migration this one can stop with "lock timeout"; that is fine.
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT indrelid::regclass AS table_name, array_agg(indexrelid::regclass) AS same_indexes
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
WHERE indrelid::regclass::text NOT LIKE 'pg_%'
  AND i.indisvalid  -- a broken index is no reason to drop its good twin
GROUP BY indrelid, c.relam, indkey::text, indclass::text, indcollation::text, indoption::text, indnkeyatts, indisunique,
         coalesce(pg_get_expr(indexprs, indrelid), ''), coalesce(pg_get_expr(indpred, indrelid), '')
HAVING count(*) > 1;
ROLLBACK;

-- S8. Indexes that are broken, or still being built
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT indexrelid::regclass AS index_name, indrelid::regclass AS table_name
FROM pg_index WHERE NOT indisvalid;
ROLLBACK;

-- S9. Seven settings
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT name, reset_val AS setting, unit FROM pg_settings
WHERE name IN ('max_connections', 'idle_in_transaction_session_timeout', 'statement_timeout', 'lock_timeout',
               'default_transaction_isolation', 'shared_preload_libraries', 'track_io_timing')
ORDER BY name;
ROLLBACK;
