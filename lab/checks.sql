\echo '##### d0 read-only session'
show statement_timeout; show lock_timeout; show default_transaction_read_only; show server_version;
set default_transaction_read_only = on; set statement_timeout = '5s'; set lock_timeout = '1s';
delete from "Order";
\echo '##### d1 version'
select count(*) from "MigrationVersionInfo";
select "Version", "AppliedOn", "Description" from "MigrationVersionInfo" order by "Version" desc limit 5;
\echo '##### d2 size'
select count(*) tables from pg_class where relkind='r' and relnamespace='public'::regnamespace;
select relname, reltuples::bigint estimate, pg_size_pretty(pg_total_relation_size(oid)) size from pg_class where relkind='r' and relnamespace='public'::regnamespace order by pg_total_relation_size(oid) desc limit 12;
select count(*) filter (where reltuples=-1) never_analyzed, count(*) from pg_class where relkind='r' and relnamespace='public'::regnamespace;
select count(*) filter (where n_live_tup=0) empty_tables from pg_stat_user_tables;
\echo '##### d3 foreign keys'
select count(*) foreign_keys from pg_constraint where contype='f';
with c as (select c.relname t, a.attname col from pg_attribute a join pg_class c on c.oid=a.attrelid where c.relkind='r' and c.relnamespace='public'::regnamespace and a.attnum>0 and not a.attisdropped and a.attname ~ 'Id$' and a.attname<>'Id' and not exists (select 1 from pg_constraint k where k.conrelid=c.oid and k.contype='f' and a.attnum=any(k.conkey)))
select count(*) id_columns_without_fk, count(distinct t) tables from c;
select a.attname, exists (select 1 from pg_constraint k where k.conrelid=a.attrelid and k.contype='f' and a.attnum=any(k.conkey)) has_fk from pg_attribute a where a.attrelid='"Order"'::regclass and a.attnum>0 and a.attname ~ 'Id$' and a.attname<>'Id' order by 2 desc,1;
\echo '##### d4 unique'
select tablename, indexname, indexdef from pg_indexes where schemaname='public' and indexdef like 'CREATE UNIQUE%' and indexname not like 'PK\_%' order by 1;
\echo '##### d5 status'
select "OrderStatusId","PaymentStatusId","ShippingStatusId",count(*) from "Order" group by 1,2,3 order by 1,2,3;
\echo '##### d6 rows that do not count'
select column_name, count(*) tables from information_schema.columns where table_schema='public' and data_type='boolean' and column_name in ('Deleted','Active','Published','IsSystemAccount','Enabled') group by 1 order by 2 desc;
select count(*) total, count(*) filter (where "Deleted") deleted, count(*) filter (where "IsSystemAccount") system_accounts, count(*) filter (where coalesce("Email"::text,'')='') without_email from "Customer";
\echo '##### d7 types'
select data_type, udt_name, numeric_precision p, numeric_scale s, count(*) from information_schema.columns where table_schema='public' group by 1,2,3,4 order by 5 desc;
select count(*) filter (where column_name ~ 'Utc$') ends_with_utc, count(*) filter (where column_name !~ 'Utc$') other from information_schema.columns where table_schema='public' and data_type like 'timestamp%';
select table_name, column_name from information_schema.columns where table_schema='public' and data_type like 'timestamp%' and column_name !~ 'Utc$' order by 1,2;
\echo '##### d8 structure inside text'
select table_name, column_name from information_schema.columns where table_schema='public' and column_name ~* '(xml|json)' order by 1,2;
select "Id","AttributeDescription","AttributesXml" from "OrderItem" where coalesce("AttributesXml"::text,'')<>'' order by "Id" limit 2;
\echo '##### d9 personal data'
select count(*) columns, count(distinct table_name) tables from information_schema.columns where table_schema='public' and column_name ~* '(e?mail$|phone|firstname|lastname|birth|gender|address1|ipaddress|customerip|vatnumber|^card)';
select table_name, string_agg(column_name, ', ' order by column_name) from information_schema.columns where table_schema='public' and column_name ~* '(e?mail$|phone|firstname|lastname|birth|gender|address1|ipaddress|customerip|vatnumber|^card)' group by 1 order by count(*) desc, 1;
\echo '##### d10 logic in the database'
select (select count(*) from pg_trigger where not tgisinternal) triggers, (select count(*) from pg_views where schemaname='public') views, (select count(*) from pg_proc p where pronamespace='public'::regnamespace and not exists (select 1 from pg_depend d where d.objid=p.oid and d.deptype='e')) own_functions;
select extname, extversion from pg_extension;
select 'abc'::citext = 'ABC'::citext as citext_ignores_case;
\echo '##### d11 settings'
select count(*) from "Setting";
select split_part("Name"::text,'.',1) area, count(*) from "Setting" group by 1 order by 2 desc limit 8;
select "Name", left("Value"::text,60) from "Setting" where "Name"::text ~* '^ordersettings\.(minimumorderplacementinterval|anonymouscheckoutallowed|checkoutdisabled|placeorderwithlock|minordertotalamount|customordernumbermask|onepagecheckoutenabled|numberofdaysreturnrequestavailable)$' order by 1;
\echo '##### d12 connections'
select usename, application_name, state, count(*) from pg_stat_activity where datname=current_database() group by 1,2,3;
select count(*) filter (where idx_scan=0) never_used, count(*) from pg_stat_user_indexes;
select count(*) pg_stat_statements_installed from pg_extension where extname='pg_stat_statements';
\echo '##### d13 names that point at a table but have no foreign key'
with c as (select c.relname t, a.attname col, c.oid, a.attnum from pg_attribute a join pg_class c on c.oid=a.attrelid where c.relkind='r' and c.relnamespace='public'::regnamespace and a.attnum>0 and not a.attisdropped and a.attname like '%Id' and a.attname<>'Id')
select count(*) from c where exists (select 1 from pg_class r where r.relkind='r' and r.relnamespace='public'::regnamespace and r.relname=left(c.col,-2)) and not exists (select 1 from pg_constraint k where k.conrelid=c.oid and k.contype='f' and c.attnum=any(k.conkey));
select "Id", "StoreId", "AffiliateId", (select count(*) from "Affiliate" a where a."Id"=o."AffiliateId") matching_affiliates from "Order" o order by 1;
\echo '##### d14 rules in rows'
select "Name", "IsRequired" from "CheckoutAttribute" order by "Id";
select count(*) cloudflare from "MigrationVersionInfo" where "Description" ilike '%cloudflare%';
