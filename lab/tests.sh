#!/bin/bash
# bash tests.sh <round> [names]: runs the file of the page in Docker and breaks it. Prints counts only.
. "$(dirname "$0")/lib.sh"; T=$1; shift; LIST=${*:-odd order guard replay race outage poll slow unblock broker move}
exec > >(tee round-$T.log) 2>&1; echo "== round $T $(date -u +%FT%TZ)"
id(){ cat /proc/sys/kernel/random/uuid; }
load(){ docker exec -i $N-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders --property parse.headers=true --property parse.key=true --property null.marker=NULL 2>&1 | grep -v '^>*$'; }
msg(){ printf 'message-id:%s\t%s\t{"type":"%s","orderId":"%s","amount":%s}\n' "$(id)" "$1" "$2" "$1" "$3"; }
reset(){ q "truncate orders, processed_messages, dead_letters; set client_min_messages=error; create table if not exists order_log (n bigint generated always as identity, id text, amount numeric); truncate order_log;
  create or replace function log_order() returns trigger language plpgsql as 'begin insert into order_log(id,amount) values (new.id,new.amount); return new; end'; create or replace trigger t after insert or update on orders for each row execute function log_order()" >/dev/null; }
logs(){ docker logs $N-app 2>&1; }
warm(){ msg warm placed 1 | load; drained; reset; }
t_odd(){ echo "-- odd: ten strange messages, then 20 good orders"; start $N-app 5000; warm
  { printf 'message-id:%s\tX1\tnot json\n' $(id); printf 'message-id:%s\tX2\tNULL\n' $(id); printf 'message-id:%s\tX3\t\x00\x01\x02\n' $(id)
    printf 'message-id:%s\tX\x004\t{}\n' $(id); printf 'message-id:%s\t%s\t{}\n' $(id) "$(head -c 5000 /dev/urandom | base64 -w0 | head -c 5000)"
    printf 'NULL\tX6\toops\n'; printf 'message-id:%s\tNULL\toops\n' $(id); printf 'message-id:%s\tX8\t\xff\xfe\n' $(id)
    printf 'message-id:%s\tX9\t{"type":"placed","orderId":"a\\u0000b","amount":1}\n' $(id); msg X10 changed 5; for i in $(seq 20); do msg good$i placed 10; done; } > $LAB/tmp/$N-odd.txt
  load < $LAB/tmp/$N-odd.txt; drained; count; echo "same messages sent again:"; load < $LAB/tmp/$N-odd.txt; drained; count; q "select left(replace(error,chr(10),' '),110) from dead_letters order by seq"; echo "tries for X10: $(logs | grep -c 'order X10 does not exist')"; stop $N-app; }
t_order(){ for v in "page:s/^$//" "no-parking-behind:s/if (behind)/if (behind \&\& false)/"; do echo "-- order: ${v%%:*}: 200 orders placed at 10, changed to \"20\" (fails), changed to 30; then fix and replay"
    start $N-app 5000 "$NOGUARD;${v#*:}"; warm; { for i in $(seq 200); do msg o$i placed 10; msg o$i changed '"20"'; msg o$i changed 30; done; } | load; drained; count
    stop $N-app; start $N-app 5000 "$NOGUARD;$FIX;${v#*:}"; http -X POST localhost:5000/dead-letters/replay; echo "final amounts: $(q "select amount, count(*) from orders group by 1 order by 1" | tr '\n' ' ')"; count; stop $N-app; done; }
t_guard(){ for v in "page:s/^$//" "no-limit:$NOGUARD"; do echo "-- guard: ${v%%:*}: 200 orders that all fail because of one bug, 25 s, then the fixed version"; start $N-app 5000 "${v#*:}"; warm
    { for i in $(seq 200); do msg g$i placed '"10"'; done; } | load; sleep 25; count; echo "still in Kafka: $(lag)"; stop $N-app; start $N-app 5000 "${v#*:};$FIX"; drained; count; http -X POST localhost:5000/dead-letters/replay; count; stop $N-app; done; }
t_replay(){ echo "-- replay: 300 orders with 2 parked messages each; kill -9 during the replay, then two replays at once"; start $N-app 5000 "$NOGUARD"; warm
  { for i in $(seq 300); do msg r$i placed 10; msg r$i changed '"20"'; msg r$i changed 30; done; } | load; drained; count; echo "replay before the fix:"; http -X POST localhost:5000/dead-letters/replay | cut -c1-16; count; stop $N-app
  start $N-app 5000 "$NOGUARD;$FIX"; (docker exec $N-net curl -s -X POST localhost:5000/dead-letters/replay >/dev/null 2>&1 &) ; for i in $(seq 200); do [ "$(q 'select count(*) from dead_letters where resolved_at is null')" -lt 500 ] && break; done; kill9 $N-app; echo "after the kill:"; count
  start $N-app 5000 "$NOGUARD;$FIX"; sh_ "curl -s -X POST localhost:5000/dead-letters/replay & curl -s -X POST localhost:5000/dead-letters/replay; wait"; echo; count
  echo "orders whose changes were exactly 10, 20, 30: $(q "select count(*) from (select id from order_log group by id having string_agg(amount::text, ',' order by n) = '10,20,30') x")"; stop $N-app; }
t_race(){ echo "-- race: replay one order while more of its messages arrive"; start $N-app 5000 "$NOGUARD"; warm; { msg R placed 0; msg R changed '"1"'; for i in $(seq 2 400); do msg R changed $i; done; } | load; drained; count; stop $N-app
  for i in $(seq 401 1500); do msg R changed $i; done > $LAB/tmp/$N-race.txt; start $N-app 5000 "$NOGUARD;$FIX"; load < $LAB/tmp/$N-race.txt & LP=$!; sleep 1.5; for i in $(seq 40); do [ "$(q 'select count(*) from dead_letters')" -gt 450 ] && break; sleep 0.1; done
  http -X POST localhost:5000/dead-letters/replay; wait $LP; drained; count; echo "changes $(q "select count(*) from order_log where id='R'"), out of order $(q "select count(*) from (select amount, lag(amount) over (order by n) p from order_log where id='R') x where amount <> p+1")"; stop $N-app; }
t_outage(){ echo "-- outage: PostgreSQL stopped for 60 s, 100 orders arrive"; start $N-app 5000; warm; docker stop $N-pg >/dev/null; for i in $(seq 100); do msg d$i placed 10; done | load; sleep 55; docker start $N-pg >/dev/null; drained; count; echo "waits logged: $(logs | grep -c 'Database down')"; stop $N-app; }
t_poll(){ P='s/GroupId = "order-service",/GroupId = "order-service", MaxPollIntervalMs = 40_000, SessionTimeoutMs = 10_000,/'
  for v in "page:s/^$//" "sleep-instead:s/if (!KeepPolling(.*/Thread.Sleep(wait);/"; do echo "-- poll: ${v%%:*}: PostgreSQL frozen for 120 s, max.poll.interval.ms 40 s, one instance"; start $N-app 5000 "$P;${v#*:}"; warm; docker pause $N-pg >/dev/null
    for i in $(seq 100); do msg p$i placed 10; done | load; sleep 115; docker unpause $N-pg >/dev/null; drained; count; echo "thrown out of the group: $(logs | grep -c 'maximum poll interval') | duplicates skipped: $(logs | grep -c 'Skipped')"; stop $N-app; done; }
t_slow(){ echo "-- slow: the row of order S is locked, its message always times out; 20 good orders behind it"; start $N-app 5000; warm; msg S placed 10 | load; drained
  docker exec -d $N-pg psql -U postgres -c "begin; select 1 from orders where id='S' for update; select pg_sleep(400)"; sleep 1; a=$(date +%s); { msg S changed 20; for i in $(seq 20); do msg s$i placed 10; done; } | load; drained 400; echo "all done after $(( $(date +%s)-a )) s"; count
  echo "tries: $(logs | grep -c 'failed: ') plus the last one, which parked it: $(logs | grep -c 'Parked S,')"; q "select pg_terminate_backend(pid) from pg_stat_activity where query like '%pg_sleep(400)%' and pid<>pg_backend_pid()" >/dev/null; stop $N-app; }
t_unblock(){ echo "-- unblock: a consumer that retries for ever; the commands of the page"; start $N-app 5000 's/tries++ >= Failure.TriesFor(ex)/false/'; warm; { msg u1 placed 10; msg u2 placed '"10"'; msg u3 placed 10; } | load; sleep 6; count
  K="docker exec $N-kafka /opt/kafka/bin"; $K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-service | awk 'NF{print $1,$2,$3,$4,$5,$6}'
  OFF=$($K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-service | awk '$2=="orders"{print $4}')
  $K/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --partition 0 --offset $OFF --max-messages 1 --property print.key=true --property print.headers=true 2>/dev/null
  stop $N-app; $K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group order-service --topic orders:0 --reset-offsets --shift-by 1 --execute | awk 'NF'; start $N-app 5000; drained; count; stop $N-app; }
t_broker(){ echo "-- broker: Kafka frozen for 70 s in the middle of 3000 messages"; start $N-app 5000; warm; for i in $(seq 3000); do msg b$i placed 10; done | load; docker pause $N-kafka >/dev/null; echo "applied when it froze: $(q 'select count(*) from orders')"; sleep 70; docker unpause $N-kafka >/dev/null; sleep 5; drained 200; count; echo "failed commits $(logs | grep -c 'Commit failed'), duplicates skipped $(logs | grep -c Skipped)"; stop $N-app; }
t_move(){ echo "-- move: a second instance starts while the first waits for a locked row; the lock ends after 40 s"; start $N-app 5000; warm; msg M placed 10 | load; drained
  docker exec -d $N-pg psql -U postgres -c "begin; select 1 from orders where id='M' for update; select pg_sleep(40)"; sleep 1; { msg M changed 20; msg M changed 30; for i in $(seq 50); do msg m$i placed 10; done; } | load; start $N-app2 5001; drained 200; count
  echo "amount of M $(q "select amount from orders where id='M'"), changes $(q "select string_agg(amount::text, ',' order by n) from order_log where id='M'"); applied by the first: $(logs | grep -c Applied), by the second: $(docker logs $N-app2 2>&1 | grep -c Applied), skipped: $( (logs; docker logs $N-app2 2>&1) | grep -c Skipped)"; stop $N-app; stop $N-app2; }
up; for t in $LIST; do t_$t; done; clean; echo "== end $(date -u +%FT%TZ)"
