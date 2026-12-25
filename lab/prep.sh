#!/bin/bash
# step 0
cd $(dirname $0)
docker ps -a --format '{{.Names}}' | grep -qx review-pg && { echo "review-pg exists already, not touched"; exit 1; }
for v in 14 18; do
 docker exec pgkit93e-pg$v pg_dump --schema-only --no-owner --no-privileges -U postgres -d lab_sql > results/schema.sql
 docker run -d --name review-pg -e POSTGRES_PASSWORD=local_only -p 127.0.0.1:55440:5432 postgres:$v -c shared_preload_libraries=pg_stat_statements >/dev/null
 until docker exec review-pg psql -h 127.0.0.1 -U postgres -qc 'select 1' >/dev/null 2>&1; do sleep 1; done
 docker exec -i review-pg psql -U postgres -v ON_ERROR_STOP=1 < results/schema.sql >/dev/null && docker exec review-pg psql -U postgres -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" >/dev/null; r=$?
 n=$(docker exec review-pg psql -U postgres -tAc "select count(*) from pg_tables where schemaname='public'"); d=$(grep -cE '^(COPY|INSERT)' results/schema.sql)
 [ $r = 0 ] && [ $n -ge 5 ] && [ $d = 0 ] && echo "PASS prepare pg$v tables=$n rows-in-dump=$d" || echo "FAIL prepare pg$v $r $n $d"
 docker rm -f -v review-pg >/dev/null
done; rm results/schema.sql
