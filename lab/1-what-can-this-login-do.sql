-- Script 1. What can this login do? For the login that an AI agent (or any other program) uses.
-- PostgreSQL 15 or newer. Run it in the database that the agent uses:
--     psql -X -q --csv -d THE_DATABASE -v login=THE_LOGIN -f 1-what-can-this-login-do.sql > login.csv
-- In another SQL tool: replace :'login' below by the name in quotes, for example 'agent_ron', and run it all as one text.
-- Any user may run it, also the login itself.
-- It reads only the catalogue (names, rights, settings, the text of functions), in a read-only transaction,
-- and stops after 60 seconds, or after 2 seconds of waiting for a lock. It reads no table rows and prints no function text.
-- The output has names of tables, columns, functions and roles: read it before you send it.
--
-- HOLE = the rights to change or destroy something are there, and nobody visibly decided it. If the agent must write there, it is a decision, not a fault.
-- LOOK = open, but whether that is right is a question for a person.   INFO = facts.   NOTE = what this script cannot see.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '60s';
SET LOCAL lock_timeout = '2s';
SET LOCAL search_path = pg_catalog, pg_temp;
SELECT set_config('review.login', :'login', true) AS login, current_database() AS database, version();

WITH RECURSIVE
cfg AS MATERIALIZED (
  SELECT quote_ident(current_setting('review.login'))::regrole::oid AS login, current_setting('server_version_num')::int AS v,
         (SELECT oid FROM pg_database WHERE datname = current_database()) AS db
),
-- every role whose rights the login can take with SET ROLE, itself included (also when it must first grant itself the role: ADMIN OPTION)
reach(oid) AS (
  SELECT login FROM cfg
  UNION
  SELECT r.oid FROM reach CROSS JOIN cfg JOIN pg_roles r
    ON pg_has_role(reach.oid, r.oid, CASE WHEN cfg.v >= 160000 THEN 'SET' ELSE 'MEMBER' END)
    OR pg_has_role(reach.oid, r.oid, 'MEMBER WITH ADMIN OPTION')
),
who AS MATERIALIZED (
  SELECT r.oid, r.rolname, r.oid = cfg.login AS self, CASE WHEN r.oid = cfg.login THEN 'the login itself' ELSE 'after SET ROLE ' || quote_ident(r.rolname) END AS via
  FROM reach JOIN pg_roles r USING (oid) CROSS JOIN cfg
),
su AS MATERIALIZED (SELECT coalesce(bool_or(r.rolsuper), false) AS yes, min(w.via) FILTER (WHERE r.rolsuper) AS via FROM who w JOIN pg_roles r USING (oid)),
ns AS MATERIALIZED (SELECT oid, nspname, nspowner, nspacl FROM pg_namespace WHERE nspname !~ '^pg_' AND nspname <> 'information_schema'),
ext AS MATERIALIZED (SELECT d.classid, d.objid, e.extname FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid WHERE d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e'),

-- ---------- tables, views, sequences ----------
rel AS MATERIALIZED (
  SELECT c.oid, c.relkind, c.relowner, c.relrowsecurity, c.relnamespace, format('%I.%I', n.nspname, c.relname) AS name, c.relname,
         EXISTS (SELECT FROM aclexplode(c.relacl) a WHERE a.grantee = 0 AND a.privilege_type IN ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE')) AS pub,
         CASE WHEN c.relkind IN ('v', 'f') THEN pg_relation_is_updatable(c.oid, true) ELSE 28 END AS upd   -- 4 update, 8 insert, 16 delete
  FROM pg_class c JOIN ns n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
),
relright AS MATERIALIZED (
  SELECT rel.*, w.self, w.via, b.rolbypassrls,
         pg_has_role(w.oid, rel.relowner, 'USAGE') AS own,
         has_schema_privilege(w.oid, rel.relnamespace, 'USAGE') AS usage,
         CASE WHEN rel.relkind = 'S' THEN CASE WHEN has_sequence_privilege(w.oid, rel.oid, 'UPDATE') THEN 'setval' END
              WHEN rel.relkind = 'm' THEN NULL
              ELSE nullif(concat_ws(', ',
                CASE WHEN rel.upd & 16 > 0 AND has_table_privilege(w.oid, rel.oid, 'DELETE') THEN 'DELETE' END,
                CASE WHEN rel.upd & 4 > 0 AND has_table_privilege(w.oid, rel.oid, 'UPDATE') THEN 'UPDATE'
                     WHEN rel.upd & 4 > 0 AND has_any_column_privilege(w.oid, rel.oid, 'UPDATE') THEN 'UPDATE of some columns' END,
                CASE WHEN rel.upd & 8 > 0 AND has_table_privilege(w.oid, rel.oid, 'INSERT') THEN 'INSERT'
                     WHEN rel.upd & 8 > 0 AND has_any_column_privilege(w.oid, rel.oid, 'INSERT') THEN 'INSERT of some columns' END), '') END AS wr,
         rel.relkind IN ('r', 'p', 'f') AND has_table_privilege(w.oid, rel.oid, 'TRUNCATE') AS trunc,
         CASE WHEN rel.relkind IN ('r', 'p') THEN nullif(concat_ws(', ',
                CASE WHEN has_table_privilege(w.oid, rel.oid, 'TRIGGER') THEN 'TRIGGER' END,
                CASE WHEN has_table_privilege(w.oid, rel.oid, 'REFERENCES') THEN 'REFERENCES' END,
                CASE WHEN cfg.v >= 170000 AND has_table_privilege(w.oid, rel.oid, CASE WHEN cfg.v >= 170000 THEN 'MAINTAIN' ELSE 'TRIGGER' END) THEN 'MAINTAIN' END), '') END AS other
  FROM rel CROSS JOIN who w JOIN pg_roles b ON b.oid = w.oid CROSS JOIN cfg
),
relrow AS (
  SELECT *, CASE WHEN own THEN CASE WHEN relkind IN ('r', 'p', 'f') THEN 'OWNER (also DROP, ALTER, TRUNCATE)' ELSE 'OWNER (also DROP, ALTER)' END ELSE concat_ws(', ', wr, CASE WHEN trunc THEN 'TRUNCATE' END, other) END AS rights FROM relright
),
relout AS (
  SELECT CASE WHEN NOT usage THEN 'LOOK'
              WHEN own THEN 'HOLE'
              WHEN relkind = 'S' THEN 'LOOK'
              WHEN trunc THEN 'HOLE'
              WHEN wr IS NOT NULL AND (NOT relrowsecurity OR rolbypassrls) THEN 'HOLE'
              ELSE 'LOOK' END AS level,
         1 AS n, 'table-rights' AS chk, name AS object,
         CASE relkind WHEN 'v' THEN 'view: ' WHEN 'm' THEN 'materialized view: ' WHEN 'f' THEN 'foreign table (the change happens on the other server): ' WHEN 'S' THEN 'sequence: ' ELSE '' END || rights
           || CASE WHEN pub AND NOT own THEN '; PUBLIC, so every login, has a write right here' ELSE '' END
           || CASE WHEN relrowsecurity AND NOT own THEN '; row security is on: read its policies (it never stops TRUNCATE)' ELSE '' END
           || CASE WHEN NOT usage THEN '; only the missing USAGE on the schema closes this' ELSE '' END AS what, via
  FROM (SELECT *, max(CASE WHEN self THEN rights END) OVER (PARTITION BY oid) AS mine FROM relrow) x
  WHERE rights <> '' AND (self OR rights IS DISTINCT FROM mine)
),

-- ---------- functions and procedures ----------
fn0 AS MATERIALIZED (
  SELECT p.oid, p.proname, p.pronamespace, p.proowner, p.prosecdef, p.proconfig, p.prosqlbody IS NOT NULL AS stdbody, l.lanname NOT IN ('c', 'internal') AS readable,
         p.prorettype IN ('trigger'::regtype, 'event_trigger'::regtype) AS is_trigger, e.extname,
         format('%I.%I(%s)', n.nspname, p.proname, pg_get_function_identity_arguments(p.oid)) AS name,
         EXISTS (SELECT FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a WHERE a.grantee = 0) AS pub,
         lower(CASE WHEN l.lanname IN ('c', 'internal') THEN '' WHEN p.prosqlbody IS NOT NULL THEN pg_get_function_sqlbody(p.oid) ELSE p.prosrc END) AS raw
  FROM pg_proc p JOIN ns n ON n.oid = p.pronamespace JOIN pg_language l ON l.oid = p.prolang
  LEFT JOIN ext e ON e.classid = 'pg_proc'::regclass AND e.objid = p.oid
  WHERE p.prokind IN ('f', 'p')
),
fn1 AS MATERIALIZED (   -- the text without comments and without RAISE messages
  SELECT *, regexp_replace(regexp_replace(regexp_replace(raw, '/\*.*?\*/', ' ', 'g'), '--[^\n]*', ' ', 'g'), '\mraise\s[^;]*;', ' ', 'g') AS src FROM fn0
),
pat AS (SELECT '\m(insert\s+into|delete\s+from|merge\s+into|truncate)\M|\mcopy\s+[\w."]+(\s*\([^)]*\))?\s+from\M|\mupdate\s+\S+(\s+\S+){0,8}\s+set\M|\m(drop|alter|grant|revoke)\s+\w|\mcreate\s+(?!(local\s+|global\s+)?temp)\w|\m(setval|lo_unlink|lo_put|lo_from_bytea|lowrite|dblink|dblink_exec|dblink_send_query|pg_terminate_backend)\s*\(' AS re),
fn AS MATERIALIZED (
  SELECT fn1.*, src ~ pat.re AS w, raw ~ pat.re AS w_raw, src ~ '\mexecute\M(?!\s+(function|procedure|on)\M)' AS dyn FROM fn1 CROSS JOIN pat
),
viewfn(view, fn) AS (   -- functions that a view calls, also through another view
  SELECT w.ev_class, d.refobjid FROM pg_rewrite w JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = w.oid AND d.refclassid = 'pg_proc'::regclass JOIN fn0 ON fn0.oid = d.refobjid
  UNION
  SELECT w.ev_class, viewfn.fn FROM viewfn JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.refclassid = 'pg_class'::regclass AND d.refobjid = viewfn.view JOIN pg_rewrite w ON w.oid = d.objid AND w.ev_class <> viewfn.view
),
calls AS MATERIALIZED (   -- which function names another function, or a view that calls one
  SELECT DISTINCT f.oid AS caller, g.oid AS callee FROM (SELECT oid, (regexp_matches(src, '([[:alnum:]_$]+)"?\s*\(', 'g'))[1] AS called FROM fn WHERE readable) f
  JOIN fn g ON lower(g.proname) = f.called AND g.oid <> f.oid
  UNION
  SELECT f.oid, v.fn FROM viewfn v JOIN rel ON rel.oid = v.view JOIN fn f ON f.readable AND f.oid <> v.fn AND strpos(f.src, lower(rel.relname)) > 0
),
writer(oid) AS (SELECT oid FROM fn WHERE w UNION SELECT c.caller FROM writer JOIN calls c ON c.callee = writer.oid),
fnright AS MATERIALIZED (
  SELECT fn.*, fn.oid IN (SELECT oid FROM writer) AS writes, w.self, w.via, has_schema_privilege(w.oid, fn.pronamespace, 'USAGE') AS usage,
         pg_has_role(w.oid, fn.proowner, 'USAGE') AS own, ro.rolname AS owner, ro.rolsuper AS owner_su
  FROM fn CROSS JOIN who w JOIN pg_roles ro ON ro.oid = fn.proowner
  WHERE NOT fn.is_trigger AND has_function_privilege(w.oid, fn.oid, 'EXECUTE')
),
fnbest AS MATERIALIZED (SELECT DISTINCT ON (oid) * FROM fnright ORDER BY oid, usage DESC, self DESC, via),
fnout AS (
  SELECT CASE WHEN NOT prosecdef OR NOT usage THEN 'INFO'
              WHEN writes AND (pub OR own) THEN 'HOLE'
              WHEN pub OR writes OR w_raw OR dyn OR NOT readable THEN 'LOOK'
              ELSE 'INFO' END AS level,
         CASE WHEN prosecdef THEN 2 ELSE 3 END AS n, CASE WHEN prosecdef THEN 'definer-routine' ELSE 'invoker-routine' END AS chk, name AS object,
         CASE WHEN prosecdef THEN 'SECURITY DEFINER: runs with the rights of ' || quote_ident(owner) || CASE WHEN owner_su THEN ' (a SUPERUSER)' ELSE '' END ELSE 'runs with the login''s own rights, so it changes only what the table rights above allow' END
           || CASE WHEN w THEN '; it writes' WHEN writes THEN '; it calls a routine that writes, itself or through a view' WHEN w_raw THEN '; a writing command stands only in what looks like a comment or a message: read it'
                   WHEN dyn THEN '; it runs SQL that it builds itself: read it' WHEN NOT readable THEN '; written in C: this script cannot read it' ELSE '; no writing command found in its text, but it may return data that the login cannot read itself' END
           || CASE WHEN pub THEN '; open to PUBLIC' WHEN own THEN '; the role is its owner' ELSE '; granted by name: does it have a limit per hour, not only per call?' END
           || CASE WHEN NOT usage THEN '; closed only by the missing USAGE on the schema' ELSE '' END
           || CASE WHEN extname IS NOT NULL THEN '; part of extension ' || quote_ident(extname) ELSE '' END AS what, via
  FROM fnbest WHERE prosecdef OR (usage AND writes)
  UNION ALL
  SELECT 'LOOK', 4, 'definer-search-path', name,
         'SECURITY DEFINER' || CASE WHEN sp IS NULL THEN ' without a fixed search_path' ELSE ' whose search_path does not end with pg_temp' END
           || ': if its text names a table or function without the schema, the login may be able to put its own in front and act as ' || quote_ident(owner), via
  FROM (SELECT f.*, (SELECT substr(c, 13) FROM unnest(f.proconfig) c WHERE c LIKE 'search_path=%') AS sp FROM fnbest f) x
  WHERE prosecdef AND usage AND readable AND NOT stdbody AND NOT own AND (sp IS NULL OR sp !~ '(^("")?$)|(^|[\s,"])pg_temp"?\s*$')
),

-- ---------- ownership of other things, schemas, database ----------
ownout AS (
  SELECT CASE WHEN o.classid = 'pg_proc'::regclass THEN 'LOOK' ELSE 'HOLE' END AS level, 5 AS n, 'ownership' AS chk, pg_describe_object(o.classid, o.objid, 0) AS object,
         'owner: can drop, change and grant it' AS what, w.via
  FROM (SELECT 'pg_namespace'::regclass AS classid, oid AS objid, nspowner AS owner FROM ns
        UNION ALL SELECT 'pg_database'::regclass, oid, datdba FROM pg_database WHERE oid = (SELECT db FROM cfg)
        UNION ALL SELECT 'pg_proc'::regclass, oid, proowner FROM fn0 WHERE extname IS NULL
        UNION ALL SELECT DISTINCT s.classid, s.objid, s.refobjid FROM pg_shdepend s, cfg
          WHERE s.deptype = 'o' AND s.refclassid = 'pg_authid'::regclass AND s.dbid IN (0, cfg.db)
            AND s.classid NOT IN ('pg_namespace'::regclass, 'pg_proc'::regclass, 'pg_class'::regclass, 'pg_type'::regclass, 'pg_default_acl'::regclass)
            AND NOT (s.classid = 'pg_database'::regclass AND s.objid = cfg.db)) o
  JOIN LATERAL (SELECT via FROM who WHERE pg_has_role(who.oid, o.owner, 'USAGE') ORDER BY self DESC, via LIMIT 1) w ON true
),
createout AS (
  SELECT 'LOOK' AS level, 6 AS n, 'may-create' AS chk, 'schema ' || quote_ident(ns.nspname) AS object,
         'may create objects here' || CASE WHEN EXISTS (SELECT FROM aclexplode(ns.nspacl) a WHERE a.grantee = 0 AND a.privilege_type = 'CREATE') THEN ' (through PUBLIC, so every login may)' ELSE '' END
           || ': other programs may find its functions or tables before the real ones' AS what, w.via
  FROM ns JOIN LATERAL (SELECT via FROM who WHERE has_schema_privilege(who.oid, ns.oid, 'CREATE') AND NOT pg_has_role(who.oid, ns.nspowner, 'USAGE') ORDER BY self DESC, via LIMIT 1) w ON true
  UNION ALL
  SELECT 'LOOK', 6, 'may-create', 'database ' || quote_ident(d.datname),
         CASE p.x WHEN 'TEMP' THEN 'may make temporary tables: disk use without a limit, also for a login that only reads' ELSE 'may create schemas' END
           || CASE WHEN EXISTS (SELECT FROM aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a WHERE a.grantee = 0 AND a.privilege_type = p.y) THEN ' (through PUBLIC)' ELSE '' END, w.via
  FROM pg_database d JOIN cfg ON cfg.db = d.oid CROSS JOIN (VALUES ('TEMP', 'TEMPORARY'), ('CREATE', 'CREATE')) p(x, y)
  JOIN LATERAL (SELECT via FROM who WHERE has_database_privilege(who.oid, d.oid, p.x) ORDER BY self DESC, via LIMIT 1) w ON true
),

-- ---------- the login, its roles, its own limits ----------
loginout AS (
  SELECT 'HOLE' AS level, 0 AS n, 'login' AS chk, current_setting('review.login') AS object, 'SUPERUSER: no right in this database limits it. The rest of this script is skipped' AS what, su.via FROM su WHERE su.yes
  UNION ALL
  SELECT x.level, 0, 'login', quote_ident(r.rolname), x.what, w.via FROM who w JOIN pg_roles r USING (oid)
  CROSS JOIN LATERAL (VALUES
    ('HOLE', r.rolcreaterole, 'CREATEROLE: can make logins, and give and take roles'),
    ('HOLE', r.rolreplication, 'REPLICATION: can copy the whole server'),
    ('LOOK', r.rolcreatedb, 'CREATEDB: can make databases'),
    ('LOOK', r.rolbypassrls, 'BYPASSRLS: row security does not apply to it')) x(level, yes, what) WHERE x.yes
  UNION ALL
  SELECT 'INFO', 0, 'login', quote_ident(r.rolname), CASE WHEN r.rolcanlogin THEN 'can log in' ELSE 'cannot log in' END || '; connection limit ' || CASE WHEN r.rolconnlimit < 0 THEN 'none' ELSE r.rolconnlimit::text END, ''
  FROM pg_roles r JOIN cfg ON cfg.login = r.oid
),
memberout AS (
  SELECT CASE WHEN r.rolname IN ('pg_write_all_data', 'pg_execute_server_program', 'pg_write_server_files') THEN 'HOLE'
              WHEN r.rolname IN ('pg_monitor', 'pg_read_all_settings', 'pg_read_all_stats', 'pg_stat_scan_tables', 'pg_database_owner', 'pg_use_reserved_connections') THEN 'INFO'
              ELSE 'LOOK' END AS level, 7 AS n, 'member-of' AS chk, quote_ident(r.rolname) AS object,
         CASE r.rolname WHEN 'pg_write_all_data' THEN 'can change every table' WHEN 'pg_execute_server_program' THEN 'can start programs on the database server' WHEN 'pg_write_server_files' THEN 'can write files on the database server'
           WHEN 'pg_read_all_data' THEN 'can read every table' WHEN 'pg_read_server_files' THEN 'can read files on the database server' WHEN 'pg_signal_backend' THEN 'can end sessions of other logins'
           WHEN 'pg_maintain' THEN 'can lock every table (VACUUM FULL, REINDEX)' ELSE 'is a member: what that role owns and may do counts for this login too' END
           || CASE WHEN r.oid IN (SELECT oid FROM who) THEN '' ELSE '; it has the rights but cannot SET ROLE' END
           || CASE WHEN pg_has_role(cfg.login, r.oid, 'MEMBER WITH ADMIN OPTION') THEN '; may give the role to others (ADMIN OPTION)' ELSE '' END AS what,
         CASE WHEN pg_has_role(cfg.login, r.oid, 'USAGE') THEN 'the login itself' ELSE 'after SET ROLE ' || quote_ident(r.rolname) END AS via
  FROM pg_roles r CROSS JOIN cfg WHERE r.oid <> cfg.login AND (pg_has_role(cfg.login, r.oid, 'MEMBER') OR r.oid IN (SELECT oid FROM who))
),
setting AS MATERIALIZED (
  SELECT split_part(c, '=', 1) AS name, substr(c, strpos(c, '=') + 1) AS value, s.setrole <> 0 AS for_role
  FROM pg_db_role_setting s CROSS JOIN cfg CROSS JOIN LATERAL unnest(s.setconfig) c WHERE s.setrole IN (0, cfg.login) AND s.setdatabase IN (0, cfg.db)
),
limitout AS (
  SELECT CASE WHEN g.context = 'user' THEN 'LOOK' ELSE 'INFO' END AS level, 8 AS n, 'own-limits' AS chk, s.name AS object,
         'stored for ' || CASE WHEN s.for_role THEN 'this login' ELSE 'the database' END || ' as ' || s.value
           || CASE WHEN g.context = 'user' THEN ', but the login can switch it off with SET, and for good with ALTER ROLE' || CASE WHEN s.name = 'default_transaction_read_only' THEN '. It does not protect data' ELSE '. It stops accidents, not intent' END
                   ELSE ', and the login cannot change it' END AS what, 'the login itself' AS via
  FROM setting s JOIN pg_settings g ON g.name = s.name
  WHERE s.name IN ('default_transaction_read_only', 'statement_timeout', 'lock_timeout', 'transaction_timeout', 'idle_in_transaction_session_timeout', 'idle_session_timeout', 'temp_file_limit', 'row_security')
  UNION ALL
  SELECT 'INFO', 8, 'own-limits', x.name, 'nothing stored for this login or database', '' FROM (VALUES ('statement_timeout'), ('idle_in_transaction_session_timeout')) x(name) WHERE NOT EXISTS (SELECT FROM setting s WHERE s.name = x.name)
  UNION ALL
  SELECT CASE WHEN a.privilege_type = 'ALTER SYSTEM' THEN 'HOLE' ELSE 'LOOK' END, 8, 'own-limits', p.parname, 'was given the right ' || a.privilege_type || ' on this server setting', w.via
  FROM pg_parameter_acl p CROSS JOIN LATERAL aclexplode(p.paracl) a
  JOIN LATERAL (SELECT via FROM who WHERE has_parameter_privilege(who.oid, p.parname, a.privilege_type) ORDER BY self DESC, via LIMIT 1) w ON true
  WHERE a.grantee = 0 OR pg_has_role((SELECT login FROM cfg), a.grantee, 'MEMBER')
),

-- ---------- objects made later ----------
maker AS (
  SELECT relowner AS oid FROM rel WHERE NOT EXISTS (SELECT FROM ext WHERE classid = 'pg_class'::regclass AND objid = rel.oid)
  UNION SELECT proowner FROM fn0 WHERE extname IS NULL
  UNION SELECT nspowner FROM ns WHERE NOT EXISTS (SELECT FROM ext WHERE classid = 'pg_namespace'::regclass AND objid = ns.oid)
  UNION SELECT datdba FROM pg_database JOIN cfg ON cfg.db = pg_database.oid
  UNION SELECT a.grantee FROM ns CROSS JOIN LATERAL aclexplode(ns.nspacl) a WHERE a.privilege_type = 'CREATE' AND a.grantee <> 0
),
defaultout AS (
  SELECT 'LOOK' AS level, 9 AS n, 'made-later' AS chk, 'routines by ' || quote_ident(r.rolname) AS object,
         'every function and procedure that this role makes later is open to PUBLIC, so to this login (where it has USAGE on the schema)' AS what, 'PUBLIC' AS via
  FROM maker JOIN pg_roles r USING (oid)
  WHERE r.rolname <> 'pg_database_owner'
    AND NOT EXISTS (SELECT FROM pg_default_acl d WHERE d.defaclrole = r.oid AND d.defaclnamespace = 0 AND d.defaclobjtype = 'f' AND NOT EXISTS (SELECT FROM aclexplode(d.defaclacl) a WHERE a.grantee = 0))
  UNION ALL
  SELECT CASE WHEN string_agg(a.privilege_type, ',') ~ 'INSERT|UPDATE|DELETE|TRUNCATE|EXECUTE|CREATE' THEN 'LOOK' ELSE 'INFO' END, 9, 'made-later',
         CASE d.defaclobjtype WHEN 'r' THEN 'tables' WHEN 'S' THEN 'sequences' WHEN 'f' THEN 'routines' WHEN 'n' THEN 'schemas' WHEN 'T' THEN 'types' ELSE 'large objects' END || ' by ' || quote_ident(o.rolname) || coalesce(' in ' || quote_ident(ns.nspname), ''),
         'this login gets on every new one: ' || string_agg(DISTINCT a.privilege_type, ', '), CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE 'granted to ' || a.grantee::regrole END
  FROM pg_default_acl d JOIN pg_roles o ON o.oid = d.defaclrole LEFT JOIN ns ON ns.oid = d.defaclnamespace CROSS JOIN cfg CROSS JOIN LATERAL aclexplode(d.defaclacl) a
  WHERE d.defaclobjtype <> 'T' AND NOT (d.defaclobjtype = 'f' AND d.defaclnamespace = 0 AND a.grantee = 0)
    AND CASE WHEN a.grantee = 0 THEN true ELSE pg_has_role(cfg.login, a.grantee, 'MEMBER') END
  GROUP BY d.oid, d.defaclobjtype, o.rolname, ns.nspname, a.grantee
),

-- ---------- columns with names that look like personal data ----------
col AS MATERIALIZED (
  SELECT rel.oid, rel.name, rel.relnamespace, a.attnum, a.attname, x.secret
  FROM rel JOIN pg_attribute a ON a.attrelid = rel.oid AND a.attnum > 0 AND NOT a.attisdropped
  CROSS JOIN LATERAL (SELECT lower(regexp_replace(a.attname, '([a-z0-9])([A-Z])', '\1_\2', 'g')) AS c) k
  CROSS JOIN LATERAL (SELECT k.c ~ '(^|_)(password|passwd|pwd|passphrase|pin|secret|token|api_?key|private_?key|otp)(_|$)' AS secret,
    k.c ~ '(^|_)(e_?mail(_?address)?|phone(_?number)?|mobile|telephone|telefoon|fax|(first|last|full|given|family|middle|sur|maiden|user)_?name|voornaam|achternaam|address|street|straat|post_?code|postal|zip(_?code)?|city|birth(_?day|_?date)?|geboortedatum|dob|gender|sex|nationality|ssn|bsn|passport|national_?id|tax_?id|iban|bank_?account|account_?number|card(_?number)?|salary|diagnosis|medical|ip(_?address)?|latitude|longitude)(_|$)'
    OR (k.c = 'name' AND rel.relname ~* '(customer|user|person|people|contact|employee|patient|member|client|profile|lead|subscriber|guest|driver|student|klant|gebruiker)') AS pers) x
  WHERE rel.relkind <> 'S' AND (x.secret OR x.pers)
),
personalout AS (
  SELECT 'LOOK' AS level, 10 AS n, 'personal-data' AS chk, name AS object,
         concat_ws('; ', 'may read, by name personal: ' || string_agg(DISTINCT quote_ident(attname), ', ') FILTER (WHERE NOT secret), 'may read, by name SECRET: ' || string_agg(DISTINCT quote_ident(attname), ', ') FILTER (WHERE secret)) AS what,
         CASE WHEN bool_or(w.self) THEN 'the login itself' ELSE min(w.via) END AS via
  FROM col CROSS JOIN who w WHERE has_schema_privilege(w.oid, relnamespace, 'USAGE') AND has_column_privilege(w.oid, col.oid, attnum, 'SELECT') GROUP BY col.oid, name
),

-- ---------- ways out of the database ----------
outside AS (
  SELECT 'LOOK' AS level, 11 AS n, 'way-out' AS chk, 'extension ' || quote_ident(f.extname) AS object, 'may call its functions: they can reach other servers, files or jobs, and no rollback undoes that' AS what, min(f.via) AS via
  FROM fnbest f WHERE f.usage AND f.extname IN ('dblink', 'http', 'pg_net', 'pg_cron', 'adminpack', 'aws_s3', 'aws_lambda', 'orafce', 'pg_background') GROUP BY f.extname
  UNION ALL
  SELECT 'LOOK', 11, 'way-out', 'server ' || quote_ident(s.srvname), 'may use this foreign server' || CASE WHEN EXISTS (SELECT FROM pg_user_mappings m, cfg WHERE m.srvid = s.oid AND m.umuser IN (0, cfg.login)) THEN ', and a user mapping for it exists' ELSE '' END, w.via
  FROM pg_foreign_server s JOIN LATERAL (SELECT via FROM who WHERE has_server_privilege(who.oid, s.oid, 'USAGE') ORDER BY self DESC, via LIMIT 1) w ON true
  UNION ALL
  SELECT CASE WHEN p.proname IN ('lo_export', 'pg_file_write') THEN 'HOLE' ELSE 'LOOK' END, 11, 'way-out', p.oid::regprocedure::text, 'system function that ordinary logins may not call by default', w.via
  FROM pg_proc p JOIN LATERAL (SELECT via FROM who WHERE has_function_privilege(who.oid, p.oid, 'EXECUTE') ORDER BY self DESC, via LIMIT 1) w ON true
  WHERE p.pronamespace = 'pg_catalog'::regnamespace AND p.proname IN ('pg_read_file', 'pg_read_binary_file', 'pg_ls_dir', 'pg_stat_file', 'lo_import', 'lo_export', 'pg_file_write', 'pg_reload_conf', 'pg_promote', 'pg_switch_wal', 'pg_stat_reset')
),
publicout AS (
  SELECT 'INFO' AS level, 12 AS n, 'public' AS chk, 'PUBLIC (every login)' AS object,
         'database: ' || coalesce((SELECT string_agg(DISTINCT a.privilege_type, ', ') FROM pg_database d JOIN cfg ON cfg.db = d.oid CROSS JOIN LATERAL aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a WHERE a.grantee = 0), 'nothing')
           || '; tables and views it may write: ' || (SELECT count(*) FROM rel WHERE pub)
           || '; routines it may execute: ' || (SELECT count(*) FROM fn0 WHERE pub AND NOT is_trigger) || ', of which SECURITY DEFINER: ' || (SELECT count(*) FROM fn0 WHERE pub AND prosecdef AND NOT is_trigger)
           || '; schemas it may create in: ' || (SELECT count(*) FROM ns WHERE EXISTS (SELECT FROM aclexplode(nspacl) a WHERE a.grantee = 0 AND a.privilege_type = 'CREATE')) AS what, 'PUBLIC' AS via
  UNION ALL
  SELECT 'INFO', 12, 'event-trigger', quote_ident(evtname), 'runs on ' || evtevent || CASE WHEN evtenabled = 'D' THEN ' (switched off)' ELSE '' END || ': it never sees TRUNCATE, DELETE or UPDATE', '' FROM pg_event_trigger
),
note AS (
  SELECT 'NOTE' AS level, 20 AS n, 'not-seen' AS chk, x.o AS object, x.t AS what, '' AS via FROM (VALUES
    ('which login the agent uses', 'read it in the agent''s own settings; other logins whose password it can read count too'),
    ('function text', 'judged by words, not run: names built at run time, custom operators, SELECT INTO a new table and routines in C can be missed; a word in a message can give a false alarm'),
    ('triggers', 'what a trigger does after a permitted change is not followed'),
    ('row security', 'only that it is on; the policies are not judged'),
    ('personal data', 'column names only: not the values, JSON, free text or what a function returns'),
    ('other databases, other servers', 'only this database is read; the login may be able to connect to more'),
    ('the program around the login', 'its word filter, read-only transaction or approval step is not visible here'),
    ('load', 'heavy queries and long open transactions are possible for every login that can read'),
    ('large objects, system tables, pg_hba.conf, passwords', 'not read')) x(o, t)
),
found AS (
  SELECT * FROM (SELECT * FROM relout UNION ALL SELECT * FROM fnout UNION ALL SELECT * FROM ownout UNION ALL SELECT * FROM createout UNION ALL SELECT * FROM memberout UNION ALL SELECT * FROM limitout
    UNION ALL SELECT * FROM defaultout UNION ALL SELECT * FROM personalout UNION ALL SELECT * FROM outside UNION ALL SELECT * FROM publicout) x WHERE NOT (SELECT yes FROM su)
  UNION ALL SELECT * FROM loginout UNION ALL SELECT * FROM note
)
SELECT level, "check", object, what, via FROM (
  SELECT 'SUM' AS level, -1 AS n, 'summary' AS "check", current_setting('review.login') AS object,
         count(*) FILTER (WHERE level = 'HOLE') || ' HOLE, ' || count(*) FILTER (WHERE level = 'LOOK') || ' LOOK, ' || count(*) FILTER (WHERE level = 'INFO') || ' INFO' AS what, '' AS via FROM found
  UNION ALL SELECT level, n, chk, object, what, via FROM found) r
ORDER BY array_position(ARRAY['SUM', 'HOLE', 'LOOK', 'INFO', 'NOTE'], level), n, object, what, via;
ROLLBACK;
