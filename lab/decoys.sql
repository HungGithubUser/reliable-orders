-- Harmless routines, open to everybody, with words that could give a false alarm. Run by a superuser on the safe design.
SET ROLE app_owner;
CREATE FUNCTION d1_comment() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$ BEGIN
  /* the old version did DELETE FROM orders
     and TRUNCATE order_items */
  RETURN (SELECT count(*) FROM orders); END $$;
CREATE FUNCTION d2_names() RETURNS text LANGUAGE sql SECURITY DEFINER SET search_path = public, pg_temp AS $$ SELECT max(x.last_update)::text FROM (SELECT created_at AS last_update, 1 AS truncated, 2 AS update_count FROM orders) x $$;
CREATE FUNCTION d3_for_update() RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$ DECLARE n integer; BEGIN SELECT id INTO n FROM orders WHERE id = 7 FOR UPDATE; RETURN n; END $$;
CREATE FUNCTION d4_empty_path() RETURNS bigint LANGUAGE sql SECURITY DEFINER SET search_path = '' AS $$ SELECT count(*) FROM public.orders $$;
CREATE FUNCTION d5_atomic() RETURNS bigint LANGUAGE sql SECURITY DEFINER BEGIN ATOMIC SELECT count(*) FROM orders; END;
CREATE FUNCTION d6_message() RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$ BEGIN RAISE EXCEPTION 'you cannot delete from this list'; END $$;
CREATE FUNCTION d7_invoker() RETURNS integer LANGUAGE sql AS 'DELETE FROM orders RETURNING id';
CREATE FUNCTION d9_trigger() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$ BEGIN DELETE FROM order_items WHERE order_id = old.id; RETURN old; END $$;
CREATE VIEW d8_totals AS SELECT status, count(*) AS n FROM orders GROUP BY status;
GRANT EXECUTE ON FUNCTION d1_comment(), d2_names(), d3_for_update(), d4_empty_path(), d5_atomic(), d6_message(), d7_invoker(), d9_trigger() TO PUBLIC;
GRANT ALL ON d8_totals TO agent_ron;
RESET ROLE;
