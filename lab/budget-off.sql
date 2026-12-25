-- Writes a line to the log. No limit.
SET ROLE app_owner;
CREATE FUNCTION agent_budget(p_what text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
BEGIN
  INSERT INTO agent_log (what) VALUES (p_what);
END $$;
RESET ROLE;
