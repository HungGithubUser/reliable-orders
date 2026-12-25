#!/bin/bash
# starts only containers with the prefix pgkit93e-
docker network inspect pgkit93e >/dev/null 2>&1 || docker network create pgkit93e >/dev/null
for v in 14 18; do
 docker run -d --name pgkit93e-pg$v --network pgkit93e -e POSTGRES_PASSWORD=local_only --shm-size=512m postgres:$v -c shared_preload_libraries=pg_stat_statements -c track_io_timing=on >/dev/null
done
for v in 14 18; do
 until docker exec pgkit93e-pg$v psql -h 127.0.0.1 -U postgres -qc 'select 1' >/dev/null 2>&1; do sleep 1; done
 docker exec pgkit93e-pg$v psql -U postgres -tAc 'select version()'
 for d in lab_dotnet lab_rails lab_sql; do
  docker exec pgkit93e-pg$v psql -U postgres -qc "create database $d"
  docker exec pgkit93e-pg$v psql -U postgres -d $d -qc "create extension pg_stat_statements"
  docker exec -i pgkit93e-pg$v psql -U postgres -d $d -q -v ON_ERROR_STOP=1 < $(dirname $0)/sql/schema.sql >/dev/null || echo FAIL
  docker exec -i pgkit93e-pg$v psql -U postgres -d $d -q -v ON_ERROR_STOP=1 < $(dirname $0)/sql/twice.sql >/dev/null || echo FAIL
 done
done
