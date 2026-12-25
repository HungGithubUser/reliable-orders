source ${0:A:h}/lib.sh
run docker-pull 'docker pull -q postgres:17-alpine'
run cpuset 'docker run --rm --cpuset-cpus 0,1 postgres:17-alpine nproc; nproc'
run cpuset-missing 'docker run --rm --cpuset-cpus 0,99 postgres:17-alpine nproc'
run timeout-alpine 'docker run --rm postgres:17-alpine timeout 3 sleep 10'
run timeout-debian 'docker run --rm ruby:3.4-slim timeout 3 sleep 10'
P=(docker exec -i db psql -U postgres -c)
$P 'create table t as select g id, g%100 k, 0 n from generate_series(1,100000) g'
run explain-select "$P 'explain (analyze, buffers) select * from t where k=5'"
run explain-update "$P 'explain (analyze, buffers) update t set n=n+1 where k=5'; $P 'select sum(n) from t'"
run explain-rollback "docker exec -i db psql -U postgres <<< 'begin; explain (analyze, buffers) update t set n=n+1 where k=5; rollback; select sum(n) from t;'"
run timeout-alpine-init 'docker run --rm --init postgres:17-alpine timeout 3 sleep 10; echo code $?'
