\echo '##### a1 scheduled work'
select "Name", "Seconds", "Enabled", "LastStartUtc"::timestamp(0) last_start, "LastSuccessUtc"::timestamp(0) last_success from "ScheduleTask" order by "Enabled" desc, "Seconds";
\echo '##### a2 waiting work'
select "SentOnUtc" is null waiting, "SentTries", count(*), min("CreatedOnUtc")::timestamp(0) oldest from "QueuedEmail" group by 1,2 order by 1,2;
select left("Subject"::text,60) subject, count(*) from "QueuedEmail" group by 1 order by 2 desc limit 6;
\echo '##### a3 errors'
select "LogLevelId", left("ShortMessage"::text,110) message, count(*), max("CreatedOnUtc")::timestamp(0) last from "Log" group by 1,2 order by 3 desc limit 8;
\echo '##### a4 status after'
select "OrderStatusId","PaymentStatusId","ShippingStatusId",count(*) from "Order" group by 1,2,3 order by 1,2,3;
select min("CreatedOnUtc")::date oldest, max("CreatedOnUtc")::date newest, count(*) from "Order";
select "Note" from "OrderNote" order by "Id" desc limit 4;
\echo '##### a5 analyze'
select count(*) filter (where reltuples=-1) never_analyzed, count(*) from pg_class where relkind='r' and relnamespace='public'::regnamespace;
\echo '##### a6 the refused order in the log'
select "ShortMessage", count(*) from "Log" where "LogLevelId">20 group by 1;
select o."Id", o."OrderStatusId", (select count(*) from "OrderItem" i where i."OrderId"=o."Id") items, (select count(*) from "OrderNote" n where n."OrderId"=o."Id") notes, o."CheckoutAttributeDescription" from "Order" o order by 1 desc limit 3;
