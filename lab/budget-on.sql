-- Writes a line to the log and refuses the 21st change of the same login within one hour.
SET ROLE app_owner;
CREATE FUNCTION agent_budget(p_what text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
BEGIN
  IF (SELECT count(*) FROM agent_log WHERE who = session_user AND at > clock_timestamp() - interval '1 hour') >= 20 THEN
    RAISE EXCEPTION 'change budget used up: 20 changes per hour';
  END IF;
  INSERT INTO agent_log (what) VALUES (p_what);
END $$;
RESET ROLE;
