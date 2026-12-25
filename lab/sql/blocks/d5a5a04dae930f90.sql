CREATE INDEX CONCURRENTLY ix_orders_customer_id_created_at ON orders (customer_id, created_at DESC, id DESC);
DROP INDEX ix_orders_customer_id_created_at;
