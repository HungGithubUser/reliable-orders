-- The only way to write for the agent role :agent. Run by a superuser after seed.sql and one of budget-off.sql / budget-on.sql.
SET ROLE app_owner;
CREATE TABLE agent_log (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, at timestamptz NOT NULL DEFAULT clock_timestamp(), who text NOT NULL DEFAULT session_user, what text NOT NULL);
CREATE FUNCTION change_order_status(p_order integer, p_status text) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
BEGIN
  IF p_status IS NULL OR p_status NOT IN ('new', 'paid', 'shipped', 'cancelled') THEN RAISE EXCEPTION 'unknown status %', p_status; END IF;
  PERFORM agent_budget('status ' || p_order || ' ' || p_status);
  UPDATE orders SET status = p_status WHERE id = p_order;
  IF NOT FOUND THEN RAISE EXCEPTION 'no order %', p_order; END IF;
  RETURN 'order ' || p_order || ' is now ' || p_status;
END $$;
CREATE FUNCTION add_order(p_customer integer, p_total numeric) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
DECLARE n integer;
BEGIN
  IF p_total IS NULL OR p_total <= 0 OR p_total > 10000 THEN RAISE EXCEPTION 'total out of range'; END IF;
  PERFORM agent_budget('add order for customer ' || p_customer);
  INSERT INTO orders (customer_id, status, total) VALUES (p_customer, 'new', p_total) RETURNING id INTO n;
  RETURN n;
END $$;
CREATE FUNCTION remove_order_item(p_item integer) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
BEGIN
  PERFORM agent_budget('remove item ' || p_item);
  DELETE FROM order_items WHERE id = p_item;
  IF NOT FOUND THEN RAISE EXCEPTION 'no item %', p_item; END IF;
  RETURN 'item ' || p_item || ' removed';
END $$;
RESET ROLE;
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE app_owner REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO :agent;
GRANT SELECT ON customers, orders, order_items TO :agent;
GRANT EXECUTE ON FUNCTION order_total(integer), change_order_status(integer, text), add_order(integer, numeric), remove_order_item(integer) TO :agent;
