#!/bin/bash
# Is snapshot.sql read-only, quick and quiet? Usage: run.sh 14|18
BOX=snap-pg$1; bad=0
docker rm -f -v $BOX >/dev/null 2>&1
docker run -d --name $BOX -e POSTGRES_PASSWORD=local_only --shm-size=512m postgres:$1 -c autovacuum=off >/dev/null
until docker exec $BOX psql -h 127.0.0.1 -U postgres -qc 'select 1' >/dev/null 2>&1; do sleep 1; done
docker cp snapshot.sql "${BOX}":/tmp/snapshot.sql >/dev/null; docker exec $BOX chmod 644 /tmp/snapshot.sql
ok(){ if [ "$2" = 1 ]; then echo "PASS $1 | $3"; else echo "FAIL $1 | $3"; bad=1; fi; }
q(){ docker exec -i $BOX psql -X -U postgres -d shop -qtA "$@" 2>&1; }
now(){ date +%s%N; }
# snap <user> [port]: file in OUT, screen in ERR, milliseconds in MS
snap(){ local s=$(now); ERR=$(docker exec $BOX psql -X -q -p ${2:-5432} -U $1 -d shop -o /tmp/snapshot.txt -f /tmp/snapshot.sql 2>&1); MS=$(( ($(now)-s)/1000000 )); OUT=$(docker exec $BOX cat /tmp/snapshot.txt); }
tables(){ grep -cE '^\([0-9]+ rows?\)$' <<<"$1"; }

docker exec $BOX psql -U postgres -tAc 'select version()'
docker exec $BOX createdb -U postgres shop
q <<'S'
CREATE ROLE reader LOGIN; GRANT pg_read_all_stats TO reader;
CREATE ROLE shop_app LOGIN; CREATE ROLE other_user LOGIN;
CREATE TABLE customers(id bigint PRIMARY KEY, email text NOT NULL);
CREATE TABLE products(id bigint PRIMARY KEY, stock int NOT NULL);
CREATE TABLE orders(id bigint PRIMARY KEY, customer_id bigint NOT NULL REFERENCES customers, status text NOT NULL, created_at timestamptz NOT NULL);
CREATE TABLE order_lines(id bigint PRIMARY KEY, order_id bigint NOT NULL REFERENCES orders, product_id bigint NOT NULL REFERENCES products, quantity int NOT NULL);
CREATE TABLE probe(id int);
INSERT INTO customers SELECT i, 'user' || i || '@example.com' FROM generate_series(1, 100000) i;
INSERT INTO products SELECT i, 100 FROM generate_series(1, 1000) i;
INSERT INTO orders SELECT i, 1 + i % 100000, 'paid', now() - i * interval '1 minute' FROM generate_series(1, 2000000) i;
INSERT INTO order_lines SELECT i, i, 1 + i % 1000, 1 FROM generate_series(1, 500000) i;
CREATE INDEX ix_order_lines_product_id ON order_lines(product_id);
CREATE INDEX ix_customers_email ON customers(email);
CREATE INDEX customers_email_idx ON customers(email);
CREATE INDEX ix_orders_open ON orders(created_at) WHERE status = 'SECRETTEXT01';
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO shop_app;
ANALYZE;
S

echo "--- 1. only four kinds of statements"
other=$(sed 's/--.*//' snapshot.sql | tr '\n' ' ' | tr ';' '\n' | sed 's/^ *//; s/ *$//' | grep -v '^$' | grep -vE "^(BEGIN READ ONLY|SET LOCAL statement_timeout = '30s'|SET LOCAL lock_timeout = '2s'|ROLLBACK|SELECT .*)$")
n=$(grep -c '^BEGIN READ ONLY; SET LOCAL statement_timeout' snapshot.sql); r=$(grep -c '^ROLLBACK;' snapshot.sql)
[ -z "$other" ] && [ $n = 9 ] && [ $r = 9 ] && x=1 || x=0; ok only-reads-in-text $x "begin $n, rollback $r, other statements: ${other:-none}"

echo "--- 2. nothing changes"
before=$(docker exec $BOX pg_dump -U postgres --schema-only shop | grep -vE '^\\(un)?restrict' | md5sum); sleep 2
w1=$(q -d postgres -c "SELECT tup_inserted, tup_updated, tup_deleted FROM pg_stat_database WHERE datname = 'shop'")
snap postgres; sleep 2
w2=$(q -d postgres -c "SELECT tup_inserted, tup_updated, tup_deleted FROM pg_stat_database WHERE datname = 'shop'")
after=$(docker exec $BOX pg_dump -U postgres --schema-only shop | grep -vE '^\\(un)?restrict' | md5sum)
[ "$before" = "$after" ] && [ "$w1" = "$w2" ] && [ -z "$ERR" ] && [ $(tables "$OUT") = 9 ] && x=1 || x=0; ok nothing-changed $x "rows written before and after: $w1 / $w2, $(tables "$OUT") results, errors: ${ERR:-none}, ${MS} ms"
for w in "INSERT INTO probe VALUES (1)" "CREATE TABLE extra(id int)" "DELETE FROM probe" "SELECT id FROM products LIMIT 1 FOR UPDATE"; do
 e=$(sed "s/^ROLLBACK;/$w; ROLLBACK;/" snapshot.sql | q | grep -c 'in a read-only transaction'); [ $e = 9 ] && x=1 || x=0; ok "superuser-refused: $w" $x "$e of 9 blocks refused it"
done
e=$(sed "s/^ROLLBACK;/SELECT 'XID=' || coalesce(pg_current_xact_id_if_assigned()::text, 'none'); ROLLBACK;/" snapshot.sql | q | grep '^XID' | sort | uniq -c | tr -s ' ')
[ "$e" = " 9 XID=none" ] && x=1 || x=0; ok no-transaction-number-used $x "$e"
e=$( (cat snapshot.sql; echo "SELECT 'LEFT=' || current_setting('statement_timeout') || ',' || current_setting('lock_timeout') || ',' || current_setting('transaction_read_only');") | q | grep '^LEFT=')
[ "$e" = "LEFT=0,0,off" ] && x=1 || x=0; ok session-settings-back $x "$e"

echo "--- 3. the time limits"
s=$(now); e=$(sed '0,/^ROLLBACK;/s//SELECT pg_sleep(60); ROLLBACK;/' snapshot.sql | q | grep -c 'canceling statement due to statement timeout'); t=$(( ($(now)-s)/1000 / 1000 ))
[ $e = 1 ] && [ $t -lt 33000 ] && x=1 || x=0; ok stops-after-30-seconds $x "a 60-second query was stopped, whole file ${t} ms"
(echo 'BEGIN; LOCK TABLE orders IN ACCESS EXCLUSIVE MODE;'; sleep 14) | q >/dev/null & sleep 2
snap reader; kill %1 2>/dev/null; wait 2>/dev/null
[ $MS -lt 5000 ] && [ $(tables "$OUT") = 8 ] && [ $(grep -c 'lock timeout' <<<"$ERR") = 1 ] && x=1 || x=0; ok during-a-migration $x "$(tables "$OUT") of 9 results, ${MS} ms, screen: $ERR"

echo "--- 4. no values from query texts"
(echo "BEGIN; UPDATE products SET stock = stock - 7654321 WHERE id = 1 AND 'SECRETTEXT02' <> '';"; sleep 14) | docker exec -i -e PGAPPNAME=APPNAMESHOWN $BOX psql -X -U shop_app -d shop -q >/dev/null 2>&1 &
sleep 2; q -c "/* SECRETTEXT03 */ UPDATE products SET stock = 0 WHERE id = 1 AND 'SECRETTEXT04' <> ''" >/dev/null & sleep 2
raw=$(q -c "SELECT query FROM pg_stat_activity UNION ALL SELECT indexdef FROM pg_indexes" | grep -oE 'SECRETTEXT0[1-4]' | sort -u | wc -l); snap reader; wait
l=$(grep -cE 'SECRETTEXT|7654321' <<<"$OUT"); [ $l = 0 ] && [ $raw = 4 ] && grep -q APPNAMESHOWN <<<"$OUT" && [ $(grep -c 'idle in transaction' <<<"$OUT") -ge 3 ] && x=1 || x=0; ok no-query-values $x "lines with a planted value: $l (in the views themselves: $raw of 4); application name shown: $(grep -c APPNAMESHOWN <<<"$OUT") lines"

echo "--- 5. a stuck shop: the example, and what each user sees"
q -c "SELECT pg_stat_reset()" >/dev/null
for i in $(seq 50); do echo "SELECT count(*) FROM orders WHERE customer_id = $i;"; done | q >/dev/null
q -c ANALYZE >/dev/null
docker exec $BOX bash -c '
 app(){ PGAPPNAME=$1 psql -X -U shop_app -d shop -q >/dev/null 2>&1; }
 (echo "BEGIN; UPDATE products SET stock = stock - 1 WHERE id = 7;"; sleep 75) | app shop-worker & sleep 8
 for i in 1 2 3 4 5 6; do (echo "UPDATE products SET stock = stock - 1 WHERE id = 7;"; sleep 60) | app shop-api & done
 for i in $(seq 70); do (echo "SELECT 1;"; sleep 65) | app shop-api & done; wait' & sleep 48
for u in shop_app other_user reader; do snap $u; [ -z "$ERR" ] && [ $(tables "$OUT") = 9 ] && x=1 || x=0; ok "user-$u" $x "9 results, ${MS} ms, errors: ${ERR:-none}, blocked sessions shown: $(grep -cE '^ +[0-9]+ \| 00:00:[0-9]+ +\| +[0-9]+ \|' <<<"$OUT")"; [ $u = other_user ] && { echo "[other_user, first 35 lines]"; head -35 <<<"$OUT"; }; done
echo "[reader]"; echo "$OUT"; wait

echo "--- 6. on a read replica"
docker exec -u postgres $BOX bash -c 'pg_basebackup -h /var/run/postgresql -D /tmp/replica -R -X stream && B=$(ls -d /usr/lib/postgresql/*/bin) && $B/pg_ctl -D /tmp/replica -o "-p 5433" -w -l /tmp/replica.log start' >/dev/null 2>&1
snap reader 5433; e=$(q -p 5433 -c "SELECT pg_is_in_recovery()"); [ "$e" = t ] && [ -z "$ERR" ] && [ $(tables "$OUT") = 9 ] && x=1 || x=0; ok replica $x "in recovery: $e, 9 results, errors: ${ERR:-none}; busiest table there: $(grep -A2 'full_scans' <<<"$OUT" | tail -1 | tr -s ' ')"
docker exec -u postgres $BOX bash -c '$(ls -d /usr/lib/postgresql/*/bin)/pg_ctl -D /tmp/replica -m immediate stop' >/dev/null 2>&1

echo "--- 7. a busy server: 40 clients, more than the processors can handle"
docker exec $BOX pgbench -i -s 20 -q -U postgres shop >/dev/null 2>&1; echo "processors: $(nproc)"
load(){ docker exec $BOX pgbench -c 40 -j 2 -T 20 -U postgres shop 2>&1 | grep -E '^tps|latency average|failed' | tr '\n' ' '; }
load >/dev/null
for k in 1 2; do
 echo "INFO load alone: $(load)"
 load > /tmp/snap-load & ts=; for i in 1 2 3 4 5 6; do sleep 2; snap reader; ts="$ts $MS"; [ -n "$ERR" ] && ok busy-error 0 "$ERR"; done; wait
 echo "INFO load with 6 snapshots: $(cat /tmp/snap-load)| snapshot ms:$ts"
done
m=$(tr ' ' '\n' <<<"$ts" | sort -n | tail -1); [ $m -lt 5000 ] && x=1 || x=0; ok busy $x "slowest snapshot ${m} ms"

echo "--- 8. a database with 5,000 more tables"
q -c "SELECT format('CREATE TABLE many_%s(id int PRIMARY KEY, customer_id bigint REFERENCES customers, a int); CREATE INDEX ON many_%s(a);', i, i) FROM generate_series(1, 5000) i" > /tmp/snap-many.sql
q < /tmp/snap-many.sql | head -3; snap reader; [ -z "$ERR" ] && [ $MS -lt 10000 ] && [ $(tables "$OUT") = 9 ] && x=1 || x=0; ok many-tables $x "$(q -c 'SELECT count(*) FROM pg_stat_user_tables') tables, ${MS} ms, $(wc -l <<<"$OUT") lines"

docker rm -f -v $BOX >/dev/null
[ $bad = 0 ] && echo "RESULT PASS" || echo "RESULT FAIL"; exit $bad
