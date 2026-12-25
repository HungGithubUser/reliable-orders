#!/bin/bash
# Rebuild (orders and processed_messages emptied, topic read again from the start) while dead letters are still open.
. "$(dirname "$0")/lib.sh"
UPSERT='s/"update orders set amount = $2 where id = $1"/"insert into orders (id, amount) values ($1, $2) on conflict (id) do update set amount = excluded.amount"/'
open(){ q "select string_agg(convert_from(payload,'UTF8')::json->>'amount', ',' order by seq) from dead_letters where key='$1' and resolved_at is null"; }
fresh(){ up; start $N-app 5000 "${1:-}"; history; }
empty(){ stop $N-app; q "truncate orders, processed_messages, order_log" >/dev/null; from_start; }
replay(){ http -X POST "localhost:5000/dead-letters/replay?key=$1"; }
for v in checks upsert; do   # upsert: a handler that does not notice that the order is missing
  [ $v = checks ] && h= || h=$UPSERT
  fresh "$h"; { event A placed 10; event A changed '"20"'; event A changed 30; } | send; drained
  say "$v, first time" "changes $(changes A), open $(open A)"
  empty; start $N-app 5000 "$FIX;$h"; drained; say "$v, after the rebuild" "changes $(changes A), open $(open A)"
  replay A; replay A; say "$v, after the replay" "changes $(changes A), open $(open A)"; stop $N-app
done
fresh; { event R placed 10; event R changed '"20"'; event R changed 30; event K placed 10; event K changed '"20"'; event K changed 30; } | send; drained; stop $N-app
start $N-app 5000 "$FIX"; http -X POST "localhost:5000/dead-letters/skip?id=$(q "select message_id from dead_letters where key='K' and failed")"; replay R; replay K
say "resolved first, before the rebuild" "changes $(changes R) and $(changes K), open $(q 'select count(*) from dead_letters where resolved_at is null')"
empty; start $N-app 5000 "$FIX"; drained; say "resolved first, after the rebuild" "changes $(changes R) and $(changes K), open $(q 'select count(*) from dead_letters where resolved_at is null')"; stop $N-app
# Replay while the consumer is still reading: message H waits for a lock, and one change of order E comes after it.
fresh; { event E placed 10; event H placed 1; event E changed 15; event E changed '"20"'; event E changed 30; } | send; drained; empty
docker exec -d $N-pg psql -U postgres -c "begin; select pg_advisory_xact_lock(hashtextextended('H', 0)); select pg_sleep(200)"; sleep 1
start $N-app 5000 "$FIX"; for i in $(seq 60); do [ "$(open E)" = "20,30,10" ] && break; sleep 0.5; done; say "early replay, before" "$(open E)"; replay E
q "select pg_terminate_backend(pid) from pg_stat_activity where query like '%pg_sleep(200)%' and pid<>pg_backend_pid()" >/dev/null; drained; replay E
say "early replay, at the end" "changes $(changes E), open $(open E)"; stop $N-app
# A change that arrives before its order.
fresh; { event B changed 20; event B placed 10; } | send; drained; say "change first" "changes $(changes B), open $(open B)"; replay B; replay B
say "change first, after two replays" "changes $(changes B), open $(open B)"; http -X POST "localhost:5000/dead-letters/skip?id=$(q "select message_id from dead_letters where key='B' and failed")"; replay B
say "change first, change skipped" "changes $(changes B), open $(open B)"; stop $N-app; clean
