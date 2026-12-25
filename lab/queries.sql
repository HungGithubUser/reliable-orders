-- Queries for a PostgreSQL review. They only read PostgreSQL's own statistics and catalogs, except Q11.
-- Tested on PostgreSQL 14, 16 and 18. Run them one at a time, each from its BEGIN to its ROLLBACK. Do not put Q1 in a loop.
-- That BEGIN line makes the query read-only and stops it after 30 seconds, or after 2 seconds of waiting for a lock.
-- Best user: a member of pg_read_all_stats. With another user Q1 and Q6 can be empty, and Q2 too short, while there is a problem.
-- Q1, Q4, Q5 and Q6 show the start of queries, only up to the first text value, with ? for numbers. Still read the output before
-- you send it: comments in queries, application names and table names are shown as they are. The other queries show no row values.
-- Not during a migration: Q8, Q11 and Q13 then stop with "lock timeout". Never reset the statistics for this
-- (pg_stat_reset): autovacuum uses the same counters.

-- Q0. Version, and since when the counters count. Empty = no reset known; a crash or a move to a new server also starts them at 0.
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT version(), stats_reset FROM pg_stat_database WHERE datname = current_database();
ROLLBACK;

-- Q1. Who is waiting for whom? (run while it is slow)
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT w.pid AS waiting_pid,
       date_trunc('second', now() - w.query_start) AS waiting_for,
       left(regexp_replace(regexp_replace(substring(w.query from '^(?:[^''$]|\$\d)*'), '(?<![\w$])\d+', '?', 'g'), '\s+', ' ', 'g'), 60) AS waiting_query,
       b.pid AS blocked_by,
       b.state AS blocker_state,
       date_trunc('second', now() - b.xact_start) AS blocker_open_for,
       left(regexp_replace(regexp_replace(substring(b.query from '^(?:[^''$]|\$\d)*'), '(?<![\w$])\d+', '?', 'g'), '\s+', ' ', 'g'), 60) AS blocker_last_query
FROM pg_stat_activity w
CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS x(pid)
LEFT JOIN pg_stat_activity b ON b.pid = x.pid
WHERE w.wait_event_type = 'Lock'
ORDER BY waiting_for DESC;
ROLLBACK;

-- Q2. What are the connections doing? (run while it is slow)
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT state, application_name, count(*) AS connections,
       date_trunc('second', max(now() - state_change)) AS longest,
       current_setting('max_connections') AS server_limit
FROM pg_stat_activity
WHERE backend_type = 'client backend'
GROUP BY state, application_name
ORDER BY connections DESC;
ROLLBACK;

-- Q3. Which tables are read from start to end?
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

-- Q4. Top 20 queries by total time (needs the extension pg_stat_statements)
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT round(total_exec_time) AS total_ms,
       calls,
       round(mean_exec_time::numeric, 2) AS mean_ms,
       rows / nullif(calls, 0) AS rows_per_call,
       shared_blks_hit + shared_blks_read AS pages,
       left(regexp_replace(regexp_replace(substring(query from '^(?:[^''$]|\$\d)*'), '(?<![\w$])\d+', '?', 'g'), '\s+', ' ', 'g'), 200) AS query
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND coalesce(query, '') !~* '^\s*(explain|(create|alter)\s+(role|user)\y)'  -- leaves out texts that can hold values or passwords
ORDER BY total_exec_time DESC
LIMIT 20;
ROLLBACK;

-- Q5. Top 20 queries by number of calls: an N+1 shows up here as a fast query with very many calls
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT calls,
       round(mean_exec_time::numeric, 2) AS mean_ms,
       rows / nullif(calls, 0) AS rows_per_call,
       left(regexp_replace(regexp_replace(substring(query from '^(?:[^''$]|\$\d)*'), '(?<![\w$])\d+', '?', 'g'), '\s+', ' ', 'g'), 200) AS query
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND coalesce(query, '') !~* '^\s*(explain|(create|alter)\s+(role|user)\y)'  -- leaves out texts that can hold values or passwords
ORDER BY calls DESC
LIMIT 20;
ROLLBACK;

-- Q6. Oldest open transactions
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT pid, application_name, state,
       date_trunc('second', now() - xact_start) AS open_for,
       date_trunc('second', now() - state_change) AS in_this_state_for,
       left(regexp_replace(regexp_replace(substring(query from '^(?:[^''$]|\$\d)*'), '(?<![\w$])\d+', '?', 'g'), '\s+', ' ', 'g'), 100) AS last_query
FROM pg_stat_activity
WHERE xact_start IS NOT NULL AND pid <> pg_backend_pid()
ORDER BY xact_start
LIMIT 10;
ROLLBACK;

-- Q7. Indexes with no scans since the counters started. Primary keys and unique indexes are left out: they enforce a rule.
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT s.relname AS table_name, s.indexrelname AS index_name, s.idx_scan,
       pg_size_pretty(pg_relation_size(s.indexrelid)) AS size
FROM pg_stat_user_indexes s
JOIN pg_index i ON i.indexrelid = s.indexrelid
WHERE s.idx_scan = 0 AND NOT i.indisunique AND NOT i.indisexclusion
ORDER BY pg_relation_size(s.indexrelid) DESC;
ROLLBACK;

-- Q8. Exact double indexes: same table, columns, order, expression, condition and type.
-- Partitions are listed one by one, here and in Q7: an index that belongs to the parent table's index cannot be dropped alone.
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

-- Q9. Foreign keys without an index that starts with their columns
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

-- Q10. Broken indexes left behind by a failed CREATE INDEX CONCURRENTLY. Run Q14 first: an index that is still being built is listed here too.
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT indexrelid::regclass AS index_name, indrelid::regclass AS table_name
FROM pg_index WHERE NOT indisvalid;
ROLLBACK;

-- Q11. Double rows. READS THE TABLE: change the names, run it on a copy or at a quiet hour. It shows counts only.
-- Rows with NULL in these columns count as doubles here, but a normal unique index allows them.
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT count(*) AS groups_with_doubles, coalesce(sum(n - 1), 0) AS rows_too_many
FROM (SELECT count(*) AS n FROM coupon_uses GROUP BY customer_id, code HAVING count(*) > 1) d;
ROLLBACK;

-- Q12. Settings that matter for this review
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT name, reset_val AS setting, unit FROM pg_settings
WHERE name IN ('max_connections', 'idle_in_transaction_session_timeout', 'statement_timeout', 'lock_timeout',
               'default_transaction_isolation', 'shared_preload_libraries', 'track_io_timing')
ORDER BY name;
ROLLBACK;

-- Q13. Largest tables
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT relname AS table_name, n_live_tup AS estimated_rows,
       pg_size_pretty(pg_total_relation_size(relid)) AS size_with_indexes
FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC LIMIT 20;
ROLLBACK;

-- Q14. How far is a running CREATE INDEX?
BEGIN READ ONLY; SET LOCAL statement_timeout = '30s'; SET LOCAL lock_timeout = '2s';
SELECT pid, relid::regclass AS table_name, phase, lockers_done, lockers_total, blocks_done, blocks_total
FROM pg_stat_progress_create_index;
ROLLBACK;
