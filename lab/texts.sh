#!/bin/bash
# Does any value come through Q1, Q4, Q5 or Q6? Usage: texts.sh 14|18   (after: run.sh dotnet 14|18 twice)
# LEAKTEXT = a text value, 7654321 = a number, COMMENTSHOWN = a word in a comment, BAREWORD = a value without quotes
cd $(dirname $0); C=pgkit93e-pg$1; bad=0; Q=../queries.sql; W='"WideOrders" WHERE "LastName"'
q(){ docker exec -i $C psql -U postgres -d lab_sql -qtA "$@" 2>&1; }
ok(){ if [ "$2" = 1 ]; then echo "PASS $1 | $3"; else echo "FAIL $1 | $3"; bad=1; fi; }
part(){ awk -v n="^-- $1([. ]|\$)" '/^-- Q[0-9]+/{p=($0 ~ n)} p' $Q; }
long(){ sed -E "s/'g'\), (60|100|200|1000)\)/'g'), 100000)/; s/LIMIT (10|20);/LIMIT 1000;/"; }  # same query, without the cut and the top 20
S=(
"SELECT count(*) FROM $W = 'LEAKTEXT01'"
"SELECT count(*) FROM $W = 'it''s LEAKTEXT02'"
"SELECT count(*) FROM $W = E'it\\'s LEAKTEXT03'"
"SELECT count(*) FROM $W = U&'LEAKTEXT04'"
"SELECT count(*) FROM $W = \$\$LEAKTEXT05\$\$"
"SELECT count(*) FROM $W = \$a\$it's LEAKTEXT06 \$1 \$a\$"
"SELECT count(*) FROM $W IN ('LEAKTEXT07', 'LEAKTEXT08') AND \"HouseNumber\" = 7654321"
"/* COMMENTSHOWN */ SELECT count(*) FROM $W = 'LEAKTEXT09'"
"SELECT /* don't */ count(*) FROM $W = 'LEAKTEXT10'"
"SELECT count(*) -- it's one's
 FROM $W = 'LEAKTEXT11'"
"SELECT count(*) FROM \"WideOrders\" /* 7654321 */ WHERE \"HouseNumber\" = 7654321 AND \"TotalAmount\" > -7654321.7654321 AND \"FirstName\" = 'LEAKTEXT12'"
"SELECT count(*) FROM \"WideOrders\" WHERE \"TotalAmount\" > 7654321e3"
"SELECT 'LEAKTEXT13' AS a, count(*) FROM \"WideOrders\""
"INSERT INTO \"WideOrders\"(\"Id\", \"LastName\") VALUES (7654321, 'LEAKTEXT14')"
"DO \$\$BEGIN PERFORM 'LEAKTEXT15' FROM \"WideOrders\"; END\$\$"
"DO 'BEGIN PERFORM 1 FROM \"WideOrders\" WHERE \"LastName\" = ''LEAKTEXT16''; END'"
"CREATE TEMP TABLE t17 AS SELECT * FROM $W = 'LEAKTEXT17'"
"COPY (SELECT * FROM $W = 'LEAKTEXT18') TO STDOUT"
"COMMENT ON TABLE \"WideOrders\" IS 'LEAKTEXT19'"
"PREPARE p20 AS SELECT * FROM $W = 'LEAKTEXT20'"
"EXPLAIN SELECT * FROM $W = 'LEAKTEXT21'"
"DECLARE c22 CURSOR FOR SELECT * FROM $W = 'LEAKTEXT22'"
"SET app.user_name = 'LEAKTEXT23'"
"CREATE ROLE r24 PASSWORD 'LEAKTEXT24'"
"SET app.user_name = BAREWORD"
)
[ $1 -ge 16 ] && S+=("SELECT count(*) FROM \"WideOrders\" WHERE \"HouseNumber\" = 7_654_321" "SELECT count(*) FROM \"WideOrders\" WHERE \"HouseNumber\" = 0x7654321")
see(){ # name, output, raw text of the same view as a control
 local r=$(grep -oE 'LEAKTEXT[0-9]+' <<<"$3" | sort -u | wc -l) l=$(grep -oE 'LEAKTEXT[-a-z0-9]*' <<<"$2" | sort -u | tr '\n' ' ') m=$(grep -oE '[^ ]*(7654|654_|_321)[^ ]*' <<<"$2" | sort -u | tr '\n' ' ')
 [ -z "$l" ] && [ $r -gt 5 ] && x=1 || x=0; ok "$1-text" $x "text values shown: ${l:-none}; in the view itself: $r"
 [ -z "$m" ] && x=1 || x=0; ok "$1-numbers" $x "numbers shown: ${m:-none}"
 echo "INFO $1 comment words shown: $(grep -c COMMENTSHOWN <<<"$2"), values without quotes shown: $(grep -c BAREWORD <<<"$2")"
}
# pg_stat_statements: Q4 and Q5. The EF Core queries of run.sh are in it already.
ef=$(part Q4 | long | q | grep 'FROM "WideOrders" AS w' | cut -d'|' -f6 | awk '{print length($0)}' | tr '\n' ' ')
for n in Q4 Q5; do
 o=$(part $n | long | q | grep 'FROM "WideOrders" AS w' | grep -c WHERE); [ "$o" = 2 ] && x=1 || x=0; ok $n-ef-queries-there $x "$o of 2, lengths $ef"
 o=$(part $n | sed -E "s/'g'\), 1000\)/'g'), 200)/; s/LIMIT 20;/LIMIT 1000;/" | q | grep 'SELECT w\."Id"'); [ $(grep -c . <<<"$o") = 2 ] && ! grep -q FROM <<<"$o" && x=1 || x=0; ok $n-cut-at-200-hides-FROM $x "$(head -1 <<<"$o" | cut -d'|' -f4-)"
 o=$(part $n | sed 's/LIMIT 20;/LIMIT 1000;/' | q | grep 'SELECT w\."Id"'); [ $(grep -c 'FROM.*WHERE.*"HouseNumber"' <<<"$o") = 2 ] && x=1 || x=0; ok $n-cut-at-1000-shows-FROM-and-WHERE $x "$(head -1 <<<"$o" | cut -d'|' -f4-)"
done
q -c "SELECT pg_stat_statements_reset()" >/dev/null
for s in "${S[@]}"; do q -c "BEGIN" -c "$s" -c "ROLLBACK" >/dev/null; done
raw=$(q -c "SELECT query FROM pg_stat_statements")
for n in Q4 Q5; do see $n "$(part $n | q)" "$raw"; see $n-uncut "$(part $n | long | q)" "$raw"; done
# pg_stat_activity: every statement waits for one lock (Q1), then every statement is the last one of an open transaction (Q6)
(echo 'BEGIN; LOCK TABLE "WideOrders" IN ACCESS EXCLUSIVE MODE;'; echo "SELECT 'LEAKTEXT99';"; sleep 20) | q >/dev/null & sleep 2
for s in "${S[@]}"; do q -c "$s" >/dev/null & done; sleep 8
raw=$(q -c "SELECT query FROM pg_stat_activity"); o1=$(part Q1 | q); o2=$(part Q1 | long | q); wait
see Q1 "$o1" "$raw"; see Q1-uncut "$o2" "$raw"; echo "INFO Q1 rows: $(grep -c '|' <<<"$o1")"
for s in "${S[@]}"; do (echo "BEGIN;"; echo "$s;"; sleep 15) | q >/dev/null & done; sleep 8
raw=$(q -c "SELECT query FROM pg_stat_activity"); o1=$(part Q6 | q); o2=$(part Q6 | long | q); wait
see Q6 "$o1" "$raw"; see Q6-uncut "$o2" "$raw"; echo "INFO Q6 rows: $(grep -c '|' <<<"$o2")"
echo "--- Q6 without the cut"; echo "$o2"
[ $bad = 0 ] && echo "RESULT PASS" || echo "RESULT FAIL"; exit $bad
