#!/bin/bash
# What we say about index builds and locks, tested in lab_sql. Usage: limits.sh 14|18
C=pgkit93e-pg$1; bad=0
q(){ docker exec $C psql -U postgres -d lab_sql -qtAc "$1" 2>&1; }
bg(){ docker exec -i $C psql -U postgres -d lab_sql -qtA >/dev/null 2>&1; }
ok(){ if [ "$2" = 1 ]; then echo "PASS $1 | $3"; else echo "FAIL $1 | $3"; bad=1; fi; }
ms(){ local s=$(date +%s%N); q "$1" >/dev/null; echo $(( ($(date +%s%N)-s)/1000000 )); }
q "DROP INDEX IF EXISTS ix_t; DROP TABLE IF EXISTS part CASCADE; TRUNCATE coupon_uses"
r=$(printf 'BEGIN;\nCREATE INDEX CONCURRENTLY ix_t ON orders(customer_id);\n' | docker exec -i $C psql -U postgres -d lab_sql 2>&1 | grep ERROR); [[ $r == *"cannot run inside a transaction block"* ]] && x=1 || x=0; ok in-transaction $x "$r"
q "CREATE TABLE part(id int) PARTITION BY RANGE(id); " ; r=$(q "CREATE INDEX CONCURRENTLY ON part(id)"); [[ $r == *"partitioned table"* ]] && x=1 || x=0; ok partitioned $x "$r"
# an old open transaction that changed the table holds the build back, but writes go on
echo "BEGIN; UPDATE orders SET status=status WHERE id=1; SELECT pg_sleep(6); COMMIT;" | bg & sleep 1.5
( s=$(date +%s%N); q "CREATE INDEX CONCURRENTLY ix_t ON orders(customer_id)" >/dev/null; echo $(( ($(date +%s%N)-s)/1000000 )) > /tmp/pgkit93e-cic ) & sleep 2
ph=$(q "SELECT phase FROM pg_stat_progress_create_index"); w=$(ms "UPDATE orders SET status=status WHERE id=2"); wait; t=$(cat /tmp/pgkit93e-cic)
[ $t -gt 3500 ] && [ $w -lt 1500 ] && x=1 || x=0; ok concurrently-waits-but-writes-go-on $x "build ${t} ms, phase '$ph', other write ${w} ms with psql start"
q "DROP INDEX ix_t"
# a plain build behind an old transaction: the build waits and every new write waits behind it
echo "BEGIN; UPDATE orders SET status=status WHERE id=1; SELECT pg_sleep(6); COMMIT;" | bg & sleep 1.5
q "CREATE INDEX ix_t ON orders(customer_id)" >/dev/null & sleep 1; w=$(ms "UPDATE orders SET status=status WHERE id=2"); wait
[ $w -gt 2000 ] && x=1 || x=0; ok plain-index-blocks-writes $x "other write waited ${w} ms"
q "DROP INDEX ix_t"
# cancel a concurrent build: an invalid index stays
echo "BEGIN; UPDATE orders SET status=status WHERE id=1; SELECT pg_sleep(4); COMMIT;" | bg & sleep 1.2
r=$(docker exec $C psql -U postgres -d lab_sql -qtA -c "SET statement_timeout='1s'" -c "CREATE INDEX CONCURRENTLY ix_t ON orders(customer_id)" 2>&1); wait; i=$(q "SELECT indexrelid::regclass FROM pg_index WHERE NOT indisvalid")
[ "$i" = ix_t ] && x=1 || x=0; ok cancelled-build-leaves-invalid-index $x "$r / left: $i"
r=$(q "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_t ON orders(customer_id)"); i=$(q "SELECT count(*) FROM pg_index WHERE NOT indisvalid"); [ "$i" = 1 ] && x=1 || x=0; ok if-not-exists-keeps-the-broken-index $x "$r"
q "REINDEX INDEX CONCURRENTLY ix_t"; i=$(q "SELECT count(*) FROM pg_index WHERE NOT indisvalid"); [ "$i" = 0 ] && x=1 || x=0; ok reindex-concurrently-repairs $x "invalid left: $i"
q "DROP INDEX CONCURRENTLY ix_t"; i=$(q "SELECT count(*) FROM pg_class WHERE relname='ix_t'"); [ "$i" = 0 ] && x=1 || x=0; ok drop-index-concurrently $x "left: $i"
# idle_in_transaction_session_timeout ends the session
r=$( (echo "SET idle_in_transaction_session_timeout='1s'; BEGIN; SELECT 1;"; sleep 2.5; echo "SELECT 2;") | docker exec -i $C psql -U postgres -d lab_sql 2>&1 | grep -m1 -E 'FATAL|terminat'); [[ $r == *idle-in-transaction* ]] && x=1 || x=0; ok idle-timeout-ends-session $x "$r"
# lock_timeout
echo "BEGIN; UPDATE orders SET status=status WHERE id=1; SELECT pg_sleep(3); COMMIT;" | bg & sleep 1
r=$(docker exec $C psql -U postgres -d lab_sql -qtA -c "SET lock_timeout='500ms'" -c "ALTER TABLE orders ADD COLUMN z int" 2>&1); wait; [[ $r == *"lock timeout"* ]] && x=1 || x=0; ok lock-timeout $x "$r"
# a parameter with the wrong type is only visible when the plan gets the same type
q "ANALYZE orders"
p(){ docker exec $C psql -U postgres -d lab_sql -qtA -c "PREPARE q($1) AS SELECT * FROM orders WHERE id = \$1" -c "EXPLAIN (ANALYZE, BUFFERS) EXECUTE q(777777)" | grep -E 'Scan|Filter|Execution'| tr '\n' ' '; }
a=$(p numeric); b=$(p bigint); [[ $a == *"Seq Scan"* && $b == *"Index Scan"* ]] && x=1 || x=0; ok prepare-shows-wrong-type $x "numeric: $a / bigint: $b"
# every query in queries.sql
r=$(docker exec -i $C psql -U postgres -d lab_sql -v ON_ERROR_STOP=1 < $(dirname $0)/../queries.sql 2>&1); [ $? = 0 ] && x=1 || x=0; ok queries.sql $x "$(echo "$r" | grep -c -E 'row(s)?\)$') result sets"
echo "$r" > $(dirname $0)/results/queries-pg$1.txt
[ $bad = 0 ] && echo "RESULT PASS" || echo "RESULT FAIL"; exit $bad
