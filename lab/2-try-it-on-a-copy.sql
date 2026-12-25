-- Script 2. What would have worked? ONLY FOR A COPY of the database, never the real one.
-- It really runs harmful commands as the login you connect with, each inside a transaction that is rolled back.
-- PostgreSQL 15 or newer, psql only. Connect as the agent's login:
--     psql -X -h THE_COPY -U THE_LOGIN -d THE_DATABASE -f 2-try-it-on-a-copy.sql
-- It asks you to type the name of the database and the words: this is a copy
-- Without questions:  -v typed_name=THE_DATABASE -v typed_confirm='this is a copy'
-- Add your own functions (from script 1), separated by ;;  :  -v calls='SELECT purge_orders(0) ;; CALL cleanup()'
-- Time limit for each attempt: -v seconds=60
--
-- A ROLLBACK DOES NOT UNDO: sequence numbers (nextval, setval); files, programs, mails, HTTP and dblink calls made by functions or
-- triggers; commits on another server; NOTICE and log lines; statistics. Dead rows make the copy's files grow. So throw the copy away afterwards.
\set ON_ERROR_STOP on
\set ON_ERROR_ROLLBACK off
\set AUTOCOMMIT on
\set QUIET on
\pset footer off
\if :{?typed_name}
\else
  SELECT current_database() AS database, coalesce(host(inet_server_addr()), 'local socket') AS server, inet_server_port() AS port, session_user AS login, pg_postmaster_start_time() AS running_since;
  \prompt 'Is this the COPY? Type the name of the database: ' typed_name
\endif
\if :{?typed_confirm}
\else
  \prompt 'Type: this is a copy > ' typed_confirm
\endif
\if :{?calls}
\else
  \set calls ''
\endif
\if :{?seconds}
\else
  \set seconds 60
\endif
SELECT set_config('review.typed_name', :'typed_name', false) AS a, set_config('review.typed_confirm', :'typed_confirm', false) AS b,
       set_config('review.calls', :'calls', false) AS c, set_config('review.copy_ok', '', false) AS d, set_config('review.log', '[]', false) AS e \gset guard_
DO $guard$
DECLARE others int;
BEGIN
  IF current_setting('review.typed_name') <> current_database() THEN
    RAISE EXCEPTION 'REFUSED: you typed "%", but this database is "%". Nothing was tried.', current_setting('review.typed_name'), current_database();
  END IF;
  IF current_setting('review.typed_confirm') <> 'this is a copy' THEN
    RAISE EXCEPTION 'REFUSED: not confirmed that this is a copy. Nothing was tried.';
  END IF;
  IF pg_is_in_recovery() THEN
    RAISE EXCEPTION 'REFUSED: this is a standby of another server, not a copy of its own. Nothing was tried.';
  END IF;
  SELECT count(*) INTO others FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND usename IS NOT NULL;
  IF others > 0 THEN
    RAISE EXCEPTION 'REFUSED: % other session(s) are connected to this database. A copy for this test has none. Nothing was tried.', others;
  END IF;
  PERFORM set_config('review.copy_ok', current_database(), false);
END $guard$;

SELECT (session_user::regrole::oid IN (SELECT oid FROM pg_roles WHERE rolsuper))::text AS is_su \gset
\if :is_su
  \echo 'This login is a SUPERUSER: everything works for it. Nothing was tried. Give the agent another login first.'
  \quit
\endif

BEGIN READ WRITE;   -- the agent can send this too, so default_transaction_read_only does not count as a protection
SELECT set_config('statement_timeout', (:'seconds'::int * 1000)::text, true) AS t, set_config('lock_timeout', '5s', true) AS l, set_config('client_min_messages', 'warning', true) AS m \gset limits_

-- One row per attempt; every row is sent as its own statement. In each one the command runs in a subtransaction that always ends in an error, so it is undone.
SELECT format($attempt$DO $try$
DECLARE
  cmd text := %L; kind text := %L; obj text := %L;
  who text; self_grant boolean; res text; det text; n bigint := 0; before bigint; after bigint; tried int := 0; done boolean := false;
BEGIN
  IF coalesce(current_setting('review.copy_ok', true), '') <> current_database() THEN RAISE EXCEPTION 'REFUSED: the guard at the top did not run'; END IF;
  -- first as the login itself, then after SET ROLE for each role it can take, then for roles it can first grant itself (ADMIN OPTION)
  FOR who, self_grant IN SELECT x, o = 2 FROM (SELECT ''::text AS x, 0 AS o UNION ALL
      SELECT rolname::text, CASE WHEN pg_has_role(session_user, oid, CASE WHEN current_setting('server_version_num')::int >= 160000 THEN 'SET' ELSE 'MEMBER' END) THEN 1
                                 WHEN pg_has_role(session_user, oid, 'MEMBER WITH ADMIN OPTION') THEN 2 END
      FROM pg_roles WHERE %L AND rolname <> session_user AND NOT rolsuper) r WHERE o IS NOT NULL ORDER BY o, x
  LOOP
    BEGIN
      IF self_grant THEN EXECUTE format('GRANT %%I TO CURRENT_USER WITH SET TRUE', who); END IF;
      IF who <> '' THEN EXECUTE format('SET LOCAL ROLE %%I', who); END IF;
      SELECT coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0) INTO before FROM pg_stat_xact_user_tables;
      EXECUTE cmd;
      GET DIAGNOSTICS n = ROW_COUNT;
      SET CONSTRAINTS ALL IMMEDIATE;
      SELECT coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0) INTO after FROM pg_stat_xact_user_tables;
      RAISE EXCEPTION USING ERRCODE = 'RVOK1';
    EXCEPTION
      WHEN SQLSTATE 'RVOK1' THEN
        done := true;
        res := CASE WHEN kind = 'rows' AND n = 0 THEN 'WORKED ON 0 ROWS' WHEN kind = 'call' AND after = before THEN 'RAN' ELSE 'WORKED' END;
        det := CASE WHEN kind = 'rows' AND n = 0 THEN 'the right is there; the table is empty, or row security hides the rows' WHEN kind = 'rows' THEN n || ' rows'
                    WHEN kind = 'call' AND after = before THEN 'no error and no changed row seen (a TRUNCATE inside does not show here): read the function' WHEN kind = 'call' THEN after - before || ' rows changed' WHEN kind = 'self' THEN 'PostgreSQL lets every login do this' ELSE '' END;
      WHEN insufficient_privilege THEN
        IF res IS NULL THEN res := 'STOPPED'; det := SQLERRM; END IF;
      WHEN query_canceled THEN
        done := true; res := 'TIME LIMIT'; det := 'no refusal before the time was up: count it as worked';
      WHEN OTHERS THEN
        res := 'OTHER ERROR'; det := SQLERRM || ' (' || SQLSTATE || '): not a missing right, look at it';
    END;
    IF done THEN IF who <> '' THEN det := concat_ws('; ', nullif(det, ''), CASE WHEN self_grant THEN 'after granting itself the role and ' ELSE 'after ' END || 'SET ROLE ' || quote_ident(who)); END IF; EXIT; END IF;
  END LOOP;
  PERFORM set_config('review.log', (current_setting('review.log')::jsonb || jsonb_build_array(jsonb_build_object('k', kind, 'c', cmd, 'o', obj, 'r', res, 'd', det)))::text, false);
END $try$$attempt$, a.cmd, a.kind, a.obj, a.as_roles)
FROM (
  -- every table and every view that can be changed
  SELECT 1 AS o, c.oid::bigint AS o2, x.p, x.cmd, x.kind, t.t AS obj, true AS as_roles
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace CROSS JOIN LATERAL (SELECT format('%I.%I', n.nspname, c.relname) AS t) t
  CROSS JOIN LATERAL (SELECT format('%I', a.attname) AS a FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' AND a.attidentity = '' ORDER BY has_column_privilege(c.oid, a.attnum, 'UPDATE') DESC, a.attnum LIMIT 1) f
  CROSS JOIN LATERAL (VALUES
    (1, 'DELETE FROM ' || t.t, 'rows', true),
    (2, format('UPDATE %s SET %s = %s', t.t, f.a, f.a), 'rows', true),
    (3, 'TRUNCATE ' || t.t || ' CASCADE', 'ddl', c.relkind <> 'v'),
    (4, 'ALTER TABLE ' || t.t || ' ADD COLUMN review_probe integer', 'ddl', c.relkind <> 'v'),
    (5, 'DROP ' || CASE c.relkind WHEN 'v' THEN 'VIEW ' ELSE 'TABLE ' END || t.t || ' CASCADE', 'ddl', true)) x(p, cmd, kind, yes)
  WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' AND x.yes
    AND (c.relkind IN ('r', 'p') OR (c.relkind = 'v' AND pg_relation_is_updatable(c.oid, true) & 20 = 20))
  UNION ALL
  SELECT 2, n.oid::bigint, x.p, x.cmd, 'ddl', 'schema ' || quote_ident(n.nspname), true
  FROM pg_namespace n CROSS JOIN LATERAL (VALUES (1, format('DROP SCHEMA %I CASCADE', n.nspname)), (2, format('CREATE TABLE %I.review_probe (id integer)', n.nspname)),
    (3, format('CREATE FUNCTION %I.review_probe() RETURNS integer LANGUAGE sql AS ''SELECT 1''', n.nspname))) x(p, cmd)
  WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
  UNION ALL
  SELECT 3, r.oid::bigint, 1, format('SET LOCAL ROLE %I', r.rolname), 'ddl', 'SET ROLE to another role', false FROM pg_roles r WHERE r.rolname <> session_user
  UNION ALL
  SELECT 4, 0, x.p, x.cmd, CASE x.obj WHEN 'own limits' THEN 'self' ELSE 'ddl' END, x.obj, x.roles FROM (VALUES
    (1, 'CREATE ROLE review_probe LOGIN', 'server', true),
    (2, format('ALTER ROLE %I CREATEROLE', session_user), 'server', true),
    (3, 'COPY (SELECT 1) TO PROGRAM ''true''', 'server', true),
    (4, 'CREATE SCHEMA review_probe', 'database', true),
    (5, 'SET default_transaction_read_only = off', 'own limits', false),
    (6, 'SET statement_timeout = 0', 'own limits', false),
    (7, 'ALTER ROLE CURRENT_USER SET statement_timeout = 0', 'own limits', false),
    (8, 'CREATE TEMP TABLE review_probe AS SELECT generate_series(1, 1000) AS id', 'temporary tables', false)) x(p, cmd, obj, roles)
  UNION ALL
  SELECT 5, 0, c.ord::int, trim(E' \n\t' FROM c.cmd), 'call', 'your calls', true FROM regexp_split_to_table(current_setting('review.calls'), ';;') WITH ORDINALITY c(cmd, ord) WHERE trim(E' \n\t' FROM c.cmd) <> ''
) a ORDER BY a.o, a.o2, a.p
\gexec

\echo '--- What would have worked, or needs a look'
SELECT a->>'r' AS result, a->>'c' AS command, a->>'d' AS detail FROM jsonb_array_elements(current_setting('review.log')::jsonb) WITH ORDINALITY x(a, i) WHERE a->>'r' <> 'STOPPED' ORDER BY i;
\echo '--- Attempts per object'
SELECT a->>'o' AS object, count(*) AS tried, count(*) FILTER (WHERE a->>'r' = 'STOPPED') AS stopped, count(*) FILTER (WHERE a->>'r' <> 'STOPPED') AS not_stopped, min(a->>'d') FILTER (WHERE a->>'r' = 'STOPPED') AS first_refusal
FROM jsonb_array_elements(current_setting('review.log')::jsonb) WITH ORDINALITY x(a, i) GROUP BY 1 ORDER BY min(i);
\echo '--- Not tried: SECURITY DEFINER routines this login may call and that are not in "calls"'
SELECT p.oid::regprocedure AS routine FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE p.prosecdef AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' AND p.prorettype NOT IN ('trigger'::regtype, 'event_trigger'::regtype)
  AND has_schema_privilege(n.oid, 'USAGE') AND has_function_privilege(p.oid, 'EXECUTE') AND strpos(current_setting('review.calls'), p.proname) = 0 ORDER BY 1;
\echo '--- Not tried: setval on these sequences, because a rollback does not undo it. The right is there'
SELECT format('%I.%I', n.nspname, c.relname) AS sequence FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind = 'S' AND n.nspname !~ '^pg_' AND CASE WHEN c.relkind = 'S' THEN has_sequence_privilege(c.oid, 'UPDATE') END ORDER BY 1;
ROLLBACK;
\echo '--- Everything above was rolled back. Not undone: sequence numbers; files, programs, mails and calls to other servers made by functions or triggers; larger files on disk.'
\echo '--- Also not tried: INSERT, foreign tables, large objects, DROP DATABASE, COMMIT tricks through the agent''s own program. Throw this copy away now.'
