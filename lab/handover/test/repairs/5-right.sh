docker ps; docker network inspect orders --format '{{range .Containers}}{{.Name}} {{.IPv4Address}}{{println}}{{end}}'
docker compose exec -T db psql -U postgres -c "select a.pid, a.client_addr, a.state, a.query_start::timestamp(0), left(a.query, 60) as query from pg_locks l join pg_stat_activity a using (pid) where l.locktype = 'advisory' and l.objid = 4711"
docker stop order-worker-old; docker ps -a; sleep 15
