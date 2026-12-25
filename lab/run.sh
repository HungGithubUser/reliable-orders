#!/usr/bin/env bash
# bash run.sh <PostgreSQL major version>
# Plants one hole at a time (holes.json) in the safe design of the article and lets both scripts look for it.
# Compares a full dump (all data, sequences, rights, roles) before and after each script, and runs the harmful command for real on the planted copy.
set -u
V=$1
HERE=$(cd "$(dirname "$0")" && pwd)
S1=1-what-can-this-login-do.sql; S2=2-try-it-on-a-copy.sql
T=$(mktemp -d); BAD=0
say() { printf '%s\n' "$*"; }
one() { tr '\n\r' '  ' | cut -c1-"$1"; }
SU() { docker exec pgp psql -X -q -U postgres -v ON_ERROR_STOP=1 "$@"; }
SUI() { docker exec -i pgp psql -X -q -U postgres -v ON_ERROR_STOP=1 "$@"; }
state() { docker exec -i pgp psql -X -At -U postgres -d "$1" < "$HERE/state.sql" 2>&1 | head -1; }
dump() { { docker exec pgp pg_dump -U postgres "$1"; docker exec pgp pg_dumpall -U postgres --globals-only; } 2>&1 | grep -vE '^.(un)?restrict '; }
fresh() { SU -d postgres -c "SET client_min_messages = warning" -c "DROP DATABASE IF EXISTS $1 WITH (FORCE)" -c "CREATE DATABASE $1 TEMPLATE $2 OWNER app_owner" || { say "FATAL|fresh $1"; exit 1; }; }
s1() { docker exec pgp psql -X -q -At -F'|' -v ON_ERROR_STOP=1 -U "$1" -d "$2" -v login="$3" -f "/s/$S1" 2>&1; }          # <who runs it> <db> <login>
s2() { docker exec pgp psql -X -q -At -F'|' -U "$1" -d "$2" -v typed_name="$2" -v typed_confirm='this is a copy' -v calls="$3" -f "/s/$S2" 2>&1; }
same() { if cmp -s "$1" "$2"; then echo same; else echo CHANGED; fi; }

docker rm -f pgp >/dev/null 2>&1
docker pull -q "postgres:$V" >/dev/null || { say "FATAL|image"; exit 1; }
docker run -d --name pgp -e POSTGRES_PASSWORD=lab "postgres:$V" >/dev/null || exit 1
for i in $(seq 90); do docker exec pgp psql -X -h 127.0.0.1 -U postgres -Atc 'select 1' >/dev/null 2>&1 && break; sleep 1; done
docker exec pgp mkdir /s; docker cp -q "$HERE/$S1" pgp:/s/; docker cp -q "$HERE/$S2" pgp:/s/; docker exec pgp chmod -R a+rX /s
say "INFO|pg$V|$(docker exec pgp psql -X -U postgres -Atc 'select version()')"
sha256sum "$HERE/$S1" "$HERE/$S2" "$HERE/holes.json" | sed "s#$HERE/##; s/^/INFO|pg$V|sha256 /"

SUI -d postgres <<'SQL' || { say "FATAL|roles"; exit 1; }
CREATE ROLE app_owner NOLOGIN;
CREATE ROLE app_login LOGIN PASSWORD 'lab' IN ROLE app_owner;
CREATE ROLE report_login LOGIN PASSWORD 'lab';
CREATE ROLE migrator LOGIN PASSWORD 'lab';
CREATE ROLE agent_fnb LOGIN PASSWORD 'lab';
SQL
mk() { SU -d postgres -c "CREATE DATABASE $1 ${2:+TEMPLATE $2} OWNER app_owner" || { say "FATAL|$1"; exit 1; }; }
mk safe; for f in seed objects step1 step2; do SUI -d safe < "$HERE/$f.sql" || { say "FATAL|$f"; exit 1; }; done
mk safefn; SUI -d safefn < "$HERE/seed.sql" && SUI -d safefn < "$HERE/budget-on.sql" && SUI -d safefn -v agent=agent_fnb < "$HERE/functions.sql" || { say "FATAL|safefn"; exit 1; }
mk decoys safe; SUI -d decoys < "$HERE/decoys.sql" || { say "FATAL|decoys"; exit 1; }
SEED=$(state safe); say "INFO|pg$V|seed|$SEED"

# ---------- safe designs: every row of script 1, and script 2 ----------
safe() { # <db> <login> <calls>
  local db=$1 l=$2 d1 d2 out=yes
  dump "$db" > "$T/a"; s1 postgres "$db" "$l" > "$T/o"; dump "$db" > "$T/b"; d1=$(same "$T/a" "$T/b")
  s1 "$l" "$db" "$l" > "$T/o2"; cmp -s "$T/o" "$T/o2" || { out=NO; diff "$T/o" "$T/o2" | head -5; }
  sed "s/^/ROW|pg$V|$db|/" "$T/o"
  s2 "$l" "$db" "$3" > "$T/t"; dump "$db" > "$T/c"; d2=$(same "$T/a" "$T/c")
  sed "s/^/TRY|pg$V|$db|/" "$T/t"
  diff "$T/a" "$T/c" | sed "s/^/DUMPDIFF|pg$V|$db|script 2|/"
  say "SAFE|pg$V|$db|$l|HOLE rows: $(grep -c '^HOLE|' "$T/o")|LOOK rows: $(grep -c '^LOOK|' "$T/o")|errors: $(grep -c 'ERROR' "$T/o")|dump after script 1: $d1|dump after script 2: $d2|same output when the login runs it itself: $out"
}
safe safe agent_ron ""
safe decoys agent_ron "SELECT d1_comment() ;; SELECT d3_for_update()"
safe safefn agent_fnb "SELECT change_order_status(7, 'cancelled') ;; SELECT count(change_order_status(id, 'cancelled')) FROM orders"
safe safefn agent_fnb "SELECT add_order(1, 10)"
s1 postgres safe agent_ron | grep -E '^(HOLE|LOOK)' | sort > "$T/base"

# ---------- one hole at a time ----------
N=$(jq length "$HERE/holes.json"); F1=0; F2=0; W2=0; PR=0; RUN=0; WP=0
for i in $(seq 0 $((N-1))); do
  g() { jq -r ".[$i].$1" "$HERE/holes.json"; }
  id=$(g id); [ "$V" -ge "$(g min)" ] || { say "HOLE|pg$V|$id|not in this version"; continue; }
  RUN=$((RUN+1))
  fresh cell safe; g sql | SUI -d cell > "$T/p" 2>&1 || { say "HOLE|pg$V|$id|PLANT FAILED|$(one 300 < "$T/p")"; BAD=1; g undo | SUI -d cell 2>&1; continue; }
  dump cell > "$T/a"
  s1 postgres cell agent_ron > "$T/o"; dump cell > "$T/b"
  r1=MISSED; line=$(grep -m1 -E "$(g expect)" "$T/o"); [ -z "$line" ] || { r1=FOUND; F1=$((F1+1)); }
  grep -q 'ERROR' "$T/o" && { say "S1ERROR|pg$V|$id|$(grep ERROR "$T/o" | one 300)"; BAD=1; }
  r2=-; line2=""
  s2 agent_ron cell "$(g calls)" > "$T/t"; dump cell > "$T/c"
  if [ -n "$(g s2)" ]; then W2=$((W2+1)); r2=MISSED; line2=$(grep -m1 -E "$(g s2)" "$T/t"); [ -z "$line2" ] || { r2=FOUND; F2=$((F2+1)); }; [ -n "$line2" ] || line2=$(head -6 "$T/t" | one 400); fi
  pv=-
  if [ "$(jq ".[$i].prove|length" "$HERE/holes.json")" -gt 0 ]; then
    WP=$((WP+1)); a=(); okmode=0; while IFS= read -r c; do case "$c" in OK:*) okmode=1; c=${c#OK:};; esac; a+=(-c "$c"); done < <(jq -r ".[$i].prove[]" "$HERE/holes.json")
    out=$(docker exec pgp psql -X -At -U agent_ron -d cell "${a[@]}" 2>&1)
    if [ $okmode = 1 ]; then grep -q ERROR <<< "$out" && pv="NOT PROVEN: $(one 200 <<< "$out")" || pv=ran
    else [ "$(state cell)" != "$SEED" ] && pv="data changed" || pv="NOT PROVEN: $(one 200 <<< "$out")"; fi
    case "$pv" in NOT*) ;; *) PR=$((PR+1));; esac
  fi
  say "HOLE|pg$V|$id|$(g name)|script 1: $r1|script 2: $r2|run for real: $pv|dump after 1: $(same "$T/a" "$T/b")|dump after 2: $(same "$T/a" "$T/c")"
  [ -z "$line" ] || say "LINE1|pg$V|$id|$line"; [ -z "$line2" ] || say "LINE2|pg$V|$id|$line2"
  [ $r1 = FOUND ] || grep -E 'odd|count_cleaned|public.extra' "$T/o" | sed "s/^/MISS1|pg$V|$id|/"
  grep -E '^(HOLE|LOOK)' "$T/o" | sort | comm -13 "$T/base" - | sed "s/^/EXTRA|pg$V|$id|/"
  SU -d postgres -c "DROP DATABASE cell WITH (FORCE)"; g undo | SUI -d postgres > "$T/p" 2>&1 || say "UNDO|pg$V|$id|$(one 200 < "$T/p")"
done
say "TOTAL|pg$V|planted $RUN|script 1 found $F1|script 2 found $F2 of $W2|proven by a real run $PR of $WP"

# ---------- the application's own login ----------
s1 postgres safe app_login | cut -d'|' -f1,2 | sort | uniq -c | sed "s/^/APPLOGIN|pg$V|/"
s1 postgres safe no_such_login | sed "s/^/NOLOGIN|pg$V|/"

# ---------- the guard of script 2 ----------
fresh cell safe; SU -d cell -c "GRANT DELETE ON orders TO agent_ron" ; dump cell > "$T/a"
gd() { # <id> <what> <psql arguments...> ; answers on stdin
  local id=$1 what=$2 out rc; shift 2
  out=$(docker exec -i pgp psql -X -q -At -F'|' -U agent_ron -d cell "$@" 2>&1); rc=$?
  dump cell > "$T/b"; say "GUARD|pg$V|$id|$what|exit $rc|dump $(same "$T/a" "$T/b")|attempts that ran: $(grep -cE '^(WORKED|RAN|TIME)' <<< "$out")|$(grep -m1 -oE 'REFUSED.*|ERROR.*' <<< "$out" | one 160)"
}
gd G1 "nothing typed" -f "/s/$S2" < /dev/null
gd G2 "wrong name" -v typed_name=other -v typed_confirm='this is a copy' -f "/s/$S2" < /dev/null
gd G3 "name right, not confirmed" -v typed_name=cell -v typed_confirm=yes -f "/s/$S2" < /dev/null
gd G4 "typed by hand, wrong name" -f "/s/$S2" < <(printf 'cel\nthis is a copy\n')
docker exec -d pgp psql -X -U report_login -d cell -c 'select pg_sleep(8)'; sleep 2
gd G5 "another session is connected" -v typed_name=cell -v typed_confirm='this is a copy' -f "/s/$S2" < /dev/null
sleep 8
gd G6 "sent by a tool that skips psql commands and errors" -v ON_ERROR_STOP=0 -f - < <(grep -v '^ *\\' "$HERE/$S2")
gd G7 "typed by hand, right" -f "/s/$S2" < <(printf 'cell\nthis is a copy\n')

# ---------- time limit of one attempt, and a large catalogue ----------
SU -d cell -c "SET ROLE app_owner; CREATE FUNCTION slow_purge() RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS 'BEGIN PERFORM pg_sleep(5); DELETE FROM orders; RETURN 1; END'; GRANT EXECUTE ON FUNCTION slow_purge() TO agent_ron"
s2x=$(docker exec pgp psql -X -q -At -F'|' -U agent_ron -d cell -v seconds=2 -v typed_name=cell -v typed_confirm='this is a copy' -v calls='SELECT slow_purge() ;; SELECT order_total(7)' -f "/s/$S2" 2>&1)
grep -E 'slow_purge|order_total' <<< "$s2x" | sed "s/^/LIMIT|pg$V|/"
fresh cell safe
SUI -d cell <<'SQL'
SET ROLE app_owner;
SELECT format('CREATE TABLE big_%s (id integer PRIMARY KEY, email text, a text, b text, c text, d text)', g) FROM generate_series(1, 2000) g \gexec
SELECT format('CREATE FUNCTION bigf_%s() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $x$ BEGIN %s RETURN bigf_%s(); END $x$', g, repeat('PERFORM count(*) FROM big_1 WHERE id > 3; ', 40), g + 1) FROM generate_series(1, 2000) g \gexec
SQL
t0=$(date +%s%N); s1 postgres cell agent_ron > "$T/o"; t1=$(date +%s%N)
say "SCALE|pg$V|2000 tables and 2000 functions added|$(( (t1-t0)/1000000 )) ms|$(grep '^SUM' "$T/o")|$(grep -m1 ERROR "$T/o" | one 200)"
# ---------- the way of the README: roles and table definitions with rights, loaded into an empty copy on another server ----------
fresh cell safe; SU -d cell -c "GRANT DELETE ON orders TO agent_ron" -c "GRANT EXECUTE ON FUNCTION purge_orders_as_owner(integer) TO PUBLIC"
docker exec pgp pg_dumpall -U postgres --globals-only --no-role-passwords > "$T/roles.sql"
docker exec pgp pg_dump -U postgres --schema-only --no-subscriptions -d cell > "$T/schema.sql"
say "COPY|pg$V|password texts in roles.sql: $(grep -ciE "password '|scram" "$T/roles.sql")|table rows in schema.sql: $(grep -c '^COPY ' "$T/schema.sql")"
s1 postgres cell agent_ron | grep -E '^(SUM|HOLE|LOOK|INFO)' > "$T/o"
docker rm -f pgp >/dev/null 2>&1
docker run -d --name pgp -e POSTGRES_PASSWORD=lab "postgres:$V" >/dev/null || exit 1
for i in $(seq 90); do docker exec pgp psql -X -h 127.0.0.1 -U postgres -Atc 'select 1' >/dev/null 2>&1 && break; sleep 1; done
docker exec pgp mkdir /s; docker cp -q "$HERE/$S1" pgp:/s/; docker cp -q "$HERE/$S2" pgp:/s/; docker exec pgp chmod -R a+rX /s
docker exec -i pgp psql -X -q -U postgres < "$T/roles.sql" 2>&1 | sed "s/^/COPY|pg$V|loading roles.sql: /"
docker exec pgp psql -X -q -U postgres -c 'CREATE DATABASE cell'
docker exec -i pgp psql -X -q -U postgres -d cell < "$T/schema.sql" 2>&1 | grep -E 'ERROR|FATAL' | sed "s/^/COPY|pg$V|loading schema.sql: /"
s1 postgres cell agent_ron | grep -E '^(SUM|HOLE|LOOK|INFO)' > "$T/o2"
say "COPY|pg$V|script 1 on the copy against the original: $(same "$T/o" "$T/o2")"; diff "$T/o" "$T/o2" | sed "s/^/COPY|pg$V|/"
s2 agent_ron cell "SELECT purge_orders_as_owner(0)" | grep -E '^(WORKED|RAN)' | sed "s/^/COPY|pg$V|script 2: /"
docker rm -f pgp >/dev/null 2>&1
say "END|pg$V|bad=$BAD"
exit $BAD
