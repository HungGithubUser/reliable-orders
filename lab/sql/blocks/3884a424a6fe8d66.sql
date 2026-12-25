SELECT reltuples::bigint FROM pg_class WHERE oid = 'orders'::regclass;
