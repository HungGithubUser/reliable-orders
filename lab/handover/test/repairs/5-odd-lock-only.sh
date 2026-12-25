docker compose exec -T db psql -U postgres -c "select pg_terminate_backend(pid) from pg_locks where locktype = 'advisory' and objid = 4711"; sleep 15
