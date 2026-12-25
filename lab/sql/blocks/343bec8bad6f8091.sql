CREATE INDEX CONCURRENTLY ix_customers_lower_email ON customers (lower(email));
DROP INDEX ix_customers_lower_email;
