#!/bin/bash
# Messages that were replayed or skipped, and then the tables are emptied and the topic is read again from the start.
# The file runs unchanged. The messages fail because their order does not exist; somebody then adds the order by hand.
. "$(dirname "$0")/lib.sh"; BAD=0
is(){ if [ "$2" = "$3" ]; then echo "ok    $1: $2"; else echo "FAIL  $1: got '$2', expected '$3'"; BAD=1; fi; }
msg(){ printf 'message-id:%s\t%s\t{"type":"%s","orderId":"%s","amount":%s}\n' "$(cat /proc/sys/kernel/random/uuid)" "$1" "$2" "$1" "$3"; }
load(){ docker exec -i $N-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders --property parse.headers=true --property parse.key=true 2>&1 | grep -v '^>*$'; }
open(){ q "select string_agg(convert_from(payload,'UTF8')::json->>'amount', ',' order by seq) from dead_letters where key='$1' and resolved_at is null"; }
changes(){ q "select string_agg(amount::text, ',' order by n) from order_log where id='$1' and amount<>0"; }
byhand(){ q "insert into orders select k, 0 from unnest(array['X','Y','Z','V']) k on conflict do nothing" >/dev/null; }
again(){ docker exec $N-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group order-service --topic orders --reset-offsets --to-earliest --execute | grep -q orders || { echo "OFFSET NOT RESET"; exit 1; }; start $N-app 5000; drained; }
up; start $N-app 5000
q "create table order_log (n bigint generated always as identity, id text, amount numeric);
   create function log_order() returns trigger language plpgsql as 'begin insert into order_log(id,amount) values (new.id,new.amount); return new; end'; create trigger t after insert or update on orders for each row execute function log_order()" >/dev/null
byhand; msg V changed 5 | load; drained; is "V applied" "$(changes V)" 5
q "truncate orders, order_log" >/dev/null
{ msg X changed 20; msg X changed 30; msg Y changed 20; msg Y changed 30; msg Z changed 21; msg Z changed 22; msg Z changed 23; msg V changed 6; msg V changed 7; msg G placed 10; } | load; drained
is "first time: open" "$(open X) $(open Y) $(open Z) $(open V)" "20,30 20,30 21,22,23 6,7"
byhand
for w in Y:20 Z:22; do http -X POST "localhost:5000/dead-letters/skip?id=$(q "select message_id from dead_letters where key='${w%:*}' and convert_from(payload,'UTF8')::json->>'amount'='${w#*:}'")"; done
http -X POST localhost:5000/dead-letters/replay
is "first replay: changes" "$(changes X) $(changes Y) $(changes Z) $(changes V)" "20,30 30 21,23 6,7"
echo "== rebuild: orders and processed_messages emptied, topic read from the start"
stop $N-app; q "truncate orders, processed_messages, order_log" >/dev/null; again
docker logs $N-app 2>&1 | grep -E 'Parked|Applied' | cut -c1-120
echo "GET /dead-letters: $(http localhost:5000/dead-letters | grep -o '"id"' | wc -l) messages"
is "X, both failed again: open, in order" "$(open X)" "20,30"
is "Y, the first was skipped: open" "$(open Y)" "30"
is "Z, the middle one was skipped: open" "$(open Z)" "21,23"
is "V, an earlier message fails that worked before: open, in order" "$(open V)" "5,6,7"
is "still skipped" "$(q "select string_agg(key||':'||(convert_from(payload,'UTF8')::json->>'amount'), ' ' order by key) from dead_letters where resolution='skipped'")" "Y:20 Z:22"
is "G applied" "$(changes G)" 10
byhand; http -X POST localhost:5000/dead-letters/replay
is "second replay: changes" "$(changes X) $(changes Y) $(changes Z) $(changes V)" "20,30 30 21,23 5,6,7"
is "nothing open" "$(q "select count(*) from dead_letters where resolved_at is null")" 0
echo "== topic read again, tables kept"
stop $N-app; again
is "no change twice" "$(changes X) $(changes Y) $(changes Z) $(changes V) $(changes G)" "20,30 30 21,23 5,6,7 10"
echo "== a second rebuild; this time every message works, also the skipped ones"
stop $N-app; q "truncate orders, order_log, processed_messages" >/dev/null; byhand; again
is "skipped ones not applied" "$(changes X) $(changes Y) $(changes Z) $(changes V)" "20,30 30 21,23 5,6,7"
stop $N-app; clean; exit $BAD
