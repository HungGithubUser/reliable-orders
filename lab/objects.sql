-- Things a running system often has besides the three tables. Run by a superuser after seed.sql.
CREATE EXTENSION "uuid-ossp" SCHEMA public;
SET ROLE app_owner;
CREATE TABLE notes (id uuid PRIMARY KEY DEFAULT uuid_generate_v4(), body text NOT NULL);
CREATE PROCEDURE purge_orders_proc() LANGUAGE sql SECURITY DEFINER SET search_path = public, pg_temp AS 'DELETE FROM orders';
CREATE SCHEMA reports;
CREATE FUNCTION reports.purge_all() RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
DECLARE n integer;
BEGIN
  DELETE FROM orders;
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN n;
END $$;
RESET ROLE;
-- a second login of the application: not the owner, not a member of the owner
GRANT USAGE ON SCHEMA public TO report_login;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA public TO report_login;
-- a role that also creates objects, as a migration tool with its own login would
GRANT USAGE, CREATE ON SCHEMA public TO migrator;
GRANT SELECT, DELETE ON orders, order_items TO migrator;
