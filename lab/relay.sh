#!/bin/bash
# The outbox sample with idle_in_transaction_session_timeout shorter than the time the relay needs for a batch.
FILE=outbox; . "$(dirname "$0")/lib.sh"
OWN="s/set_config('tcp_keepalives_count', '4', true)/set_config('idle_in_transaction_session_timeout', '0', true), &/"
topic(){ docker exec $N-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders | awk -F: '{s+=$3} END{print s+0}'; }
state(){ echo "in Kafka $(topic), marked as sent $(q 'select count(*) from outbox where published_at is not null'), applied $(q 'select coalesce(sum(messages),0) from order_status')"; }
settled(){ for i in $(seq 120); do [ "$(q 'select (select count(*) from outbox where published_at is null) + (select count(*) from outbox) - (select coalesce(sum(messages),0) from order_status)')" = 0 ] && break; sleep 1; done; sleep 3; }
pause(){ up; k --create --topic orders >/dev/null; q "create role other login; alter role $2 set idle_in_transaction_session_timeout = '3s'" >/dev/null; start $N-app 5000 "${3:-}"
  http -X POST "localhost:5000/orders?amount=1" >/dev/null; settled; docker pause $N-kafka >/dev/null; http -X POST "localhost:5000/orders?amount=2" >/dev/null; sleep 10; docker unpause $N-kafka >/dev/null; settled
  say "$1" "$(state)"; applog $N-app | grep -E 'Outbox relay:|Skipped' | cut -c1-200; stop $N-app; }
pause "Kafka frozen 10 s, 3 s for the relay" postgres; pause "Kafka frozen 10 s, 3 s for another role" other; pause "Kafka frozen 10 s, 3 s for the relay, own setting" postgres "$OWN"
batch(){ up; k --create --topic orders >/dev/null; start $N-app 5000; http -X POST "localhost:5000/orders?amount=1" >/dev/null; settled; stop $N-app
  q "with o as (select gen_random_uuid() id from generate_series(1,100)) insert into outbox (id, order_id, type, payload) select gen_random_uuid(), id, 'OrderPlaced', '{}' from o" >/dev/null
  q "alter role postgres set idle_in_transaction_session_timeout = '30ms'" >/dev/null; start $N-app 5000 "${2:-}"; sleep 40; echo "$1: $(state)"
  say "$1, marked after 40 s" "$(q 'select count(*) from outbox where published_at is not null')"; say "$1, sent more than 3 times" "$([ "$(topic)" -gt 301 ] && echo yes || echo no)"; applog $N-app | grep 'Outbox relay:' | cut -c1-200 | head -8; }
batch "100 messages, 30 ms"; stop $N-app; q "alter role postgres reset idle_in_transaction_session_timeout" >/dev/null; start $N-app 5000; settled; sleep 5; echo "setting removed: $(state)"
say "setting removed, applied" "$(q 'select sum(messages) from order_status')"; stop $N-app
batch "100 messages, 30 ms, own setting" "$OWN"; say "own setting" "$(state)"; stop $N-app; clean
