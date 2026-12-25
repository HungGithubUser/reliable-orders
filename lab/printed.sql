\echo '##### block 1'
set default_transaction_read_only = on;
set statement_timeout = '5s';
\echo '##### block 2'
select count(*), max("AppliedOn") from "MigrationVersionInfo";
\echo '##### block 3'
select relname, reltuples::bigint as estimate from pg_class
where relkind = 'r' and relnamespace = 'public'::regnamespace
order by pg_total_relation_size(oid) desc limit 7;
\echo '##### block 4'
\echo '##### block 5'
\echo '##### block 6'
select tgrelid::regclass, tgname from pg_trigger where not tgisinternal;
\echo '##### block 8'
select "Name", "IsRequired" from "CheckoutAttribute";
select count(*) from "Setting";
\echo '##### block 9'
select "OrderStatusId", count(*) from "Order" group by 1 order by 1;
\echo '##### block 10'
select c.table_name, c.column_name
from information_schema.columns c
join information_schema.tables t
  on t.table_schema = c.table_schema
 and t.table_name = left(c.column_name, -2)
where c.table_schema = 'public' and c.column_name like '%Id'
  and not exists (
    select 1 from pg_constraint k
    join pg_attribute a on a.attrelid = k.conrelid
                       and a.attnum = any(k.conkey)
    where k.contype = 'f' and a.attname = c.column_name
      and k.conrelid = format('%I.%I', c.table_schema,
                              c.table_name)::regclass);
\echo '##### block 11'
select tablename, indexname from pg_indexes
where schemaname = 'public' and indexdef like 'CREATE UNIQUE%'
  and indexname not like 'PK%';
\echo '##### block 12'
select table_name from information_schema.columns
where table_schema = 'public' and column_name ~* '^(is)?_?deleted';
select count(*) as rows,
  count(*) filter (where "IsSystemAccount") as system,
  count(*) filter (where "Email" is null
                   and not "IsSystemAccount") as no_email
from "Customer";
\echo '##### block 13'
select data_type, udt_name, count(*) from information_schema.columns
where table_schema = 'public' and (data_type like 'timestamp%'
  or data_type = 'USER-DEFINED') group by 1, 2;
\echo '##### block 14'
select table_name, column_name from information_schema.columns
where table_schema = 'public' and column_name ~*
  '(mail$|phone|firstname|lastname|birth|ipaddress)' order by 1, 2;
select "AttributesXml" from "OrderItem" where "AttributesXml" <> '' limit 1;
\echo '##### block 15'
select "Name", "Seconds", "Enabled" from "ScheduleTask";
select "SentOnUtc" is null as waiting, count(*)
from "QueuedEmail" group by 1;
\echo '##### block 16'
