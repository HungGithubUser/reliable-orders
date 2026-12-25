#!/bin/bash
# bash stop.sh <old|marks|new> <case ...>: runs the file, stops it with SIGTERM while it publishes, and counts.
# Kafka is reached through Toxiproxy on localhost:9092, which delays every answer by 200 ms: 100 messages take about 20 s.
export MSBUILDDISABLENODEREUSE=1
cd "$(dirname "$0")"; V=$1; shift; mkdir -p tmp; BAD=0
docker(){ timeout 120 docker "$@"; }
q(){ docker exec lab-pg psql -U postgres -qAtc "$1"; }
topic(){ docker exec lab-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9094 --topic orders | awk -F: '{s+=$3} END{print s+0}'; }
marked(){ q "select count(*) from outbox where published_at is not null"; }
applied(){ q "select coalesce(sum(messages),0) from order_status"; }
slow(){ curl -sf -m 10 -o /dev/null -X POST localhost:8474/proxies/kafka/toxics -d '{"name":"slow","type":"latency","attributes":{"latency":200}}' || echo "NOT SLOW"; }
fast(){ curl -sf -m 10 -o /dev/null -X DELETE localhost:8474/proxies/kafka/toxics/slow || echo "NOT FAST"; }
alive(){ local s; s=$(grep '^State:' /proc/$APP/status 2>/dev/null) && [[ $s != *Z* ]]; }
start(){ LOG=$PWD/tmp/$V-$1.log; ( cd tmp/out-$V && exec ./outbox ) > "$LOG" 2>&1 & APP=$!; }
term(){ T0=$(date +%s%N); kill -TERM $APP; }
# Sets TOOK to the time from SIGTERM to the end of the process, in ms.
ended(){ until ! alive || [ $(( ($(date +%s%N)-T0)/1000000 )) -gt 90000 ]; do sleep 0.1; done
  TOOK=$(( ($(date +%s%N)-T0)/1000000 )); if alive; then echo "NOT ENDED after $TOOK ms"; kill -KILL $APP; fi; wait $APP; CODE=$?; }
check(){ if [ "$2" "$3" "$4" ] 2>/dev/null; then echo "   ok: $1 ($2 $3 $4)"; else echo "   NOT AS EXPECTED: $1 ($2 $3 $4)"; BAD=1; fi; }
prepare(){ q "truncate orders, outbox, processed_messages, order_status" ; BASE=$(topic)
  q "insert into outbox (id, order_id, type, payload) select gen_random_uuid(), gen_random_uuid(), 'OrderPlaced', '{}' from generate_series(1,100)"; }
until_sent(){ for i in $(seq 40); do [ $(( $(topic)-BASE )) -ge 20 ] && return; done; echo "NOT PUBLISHING"; tail -5 "$LOG"; BAD=1; }
finish(){ start "$1-again"; for i in $(seq 90); do [ "$(marked)" = 100 ] && [ "$(applied)" = 100 ] && break; sleep 1; done; sleep 3; K2=$(( $(topic)-BASE )); A=$(applied); S=$(grep -c 'Skipped a duplicate' "$LOG"); term; ended; }
report(){ echo "$V, $1 = at the stop: in Kafka $K1, marked $M1, ended after $TOOK1 ms (exit $CODE1). After a restart: sent $K2 in total, applied $A, skipped $S"; }

# Nothing stops: the control.
c_none(){ prepare; slow; start "none$1"; for i in $(seq 90); do [ "$(marked)" = 100 ] && break; sleep 1; done; fast; for i in $(seq 30); do [ "$(applied)" = 100 ] && break; sleep 1; done
  K=$(( $(topic)-BASE )); echo "$V, no stop, run $1 = sent $K, marked $(marked), applied $(applied)"; term; ended; check "sent once" $K -eq 100; }
# A normal stop during a publish.
c_stop(){ prepare; slow; start "stop$1"; until_sent; term; ended; TOOK1=$TOOK; CODE1=$CODE; K1=$(( $(topic)-BASE )); M1=$(marked); fast; tail -4 "$LOG" | cut -c1-200; finish "stop$1"; report "stop, run $1"
  check "stopped in the middle" $K1 -lt 100; check "applied once" $A -eq 100
  if [ $V = new ]; then check "marked all but the last one" $M1 -ge $((K1-1)); check "sent twice" $((K2-100)) -le 1; else check "marked nothing" $M1 -eq 0; check "sent all of them again" $((K2-100)) -eq $K1; fi; }
# The same, and PostgreSQL has stopped answering just before the stop.
c_db(){ prepare; slow; start "db$1"; until_sent; docker pause lab-pg >/dev/null; term; ended; TOOK1=$TOOK; CODE1=$CODE; docker unpause lab-pg >/dev/null; sleep 5; K1=$(( $(topic)-BASE )); M1=$(marked); fast; tail -4 "$LOG" | cut -c1-200; finish "db$1"; report "database frozen, run $1"
  check "applied once" $A -eq 100; check "ended in time (ms)" $TOOK1 -lt 35000; }
# PostgreSQL stops answering during the commit: a deferred trigger keeps the commit busy for 8 s, and it is frozen in that time.
c_commit(){ prepare; q "create or replace function lab_slow() returns trigger language plpgsql as 'begin if coalesce(current_setting(''lab.slept'', true), '''') = '''' then perform set_config(''lab.slept'', ''1'', true); perform pg_sleep(8); end if; return null; end'"
  q "create constraint trigger lab_slow after update on outbox deferrable initially deferred for each row execute function lab_slow()"
  slow; start "commit$1"; until_sent; term; IN=0; for i in $(seq 60); do [ "$(q "select count(*) from pg_stat_activity where state = 'active' and query ilike 'commit%'")" -ge 1 ] && IN=1 && break; sleep 0.1; done
  docker pause lab-pg >/dev/null; ended; TOOK1=$TOOK; CODE1=$CODE; docker unpause lab-pg >/dev/null; sleep 12; K1=$(( $(topic)-BASE )); M1=$(marked); q "drop trigger lab_slow on outbox"; fast; tail -4 "$LOG" | cut -c1-200; finish "commit$1"; report "database frozen in the commit, run $1"
  check "was in the commit" $IN -eq 1; check "applied once" $A -eq 100; check "ended in time (ms)" $TOOK1 -lt 35000; }

docker rm -f lab-pg lab-kafka lab-proxy >/dev/null 2>&1
docker run -d --name lab-proxy --network host ghcr.io/shopify/toxiproxy:2.12.0 >/dev/null
docker run -d --name lab-pg -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17-alpine >/dev/null
docker run -d --name lab-kafka --network host -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9094,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 apache/kafka:3.9.1 >/dev/null
for i in $(seq 30); do curl -sf -m 5 -o /dev/null -X POST localhost:8474/proxies -d '{"name":"kafka","listen":"[::]:9092","upstream":"127.0.0.1:9094","enabled":true}' && break; sleep 1; done
for i in $(seq 60); do docker exec lab-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 --create --if-not-exists --topic orders --partitions 1 --replication-factor 1 >/dev/null 2>&1 && docker exec lab-pg pg_isready -h 127.0.0.1 -q && break; sleep 1; done
timeout 300 dotnet build $V/outbox.cs -o tmp/out-$V -v q --nologo -p:UseSharedCompilation=false > tmp/build-$V.log 2>&1 || { echo "NOT BUILT"; tail -20 tmp/build-$V.log; exit 1; }
start first; for i in $(seq 60); do curl -s -m 2 -o /dev/null localhost:5000 && break; sleep 1; done; sleep 8; term; ended; echo "idle stop: $TOOK ms, exit $CODE"
for c in "$@"; do for r in 1 2 3; do c_$c $r; done; done
docker rm -f lab-pg lab-kafka lab-proxy >/dev/null
[ $BAD = 0 ] && echo "ALL AS EXPECTED"
