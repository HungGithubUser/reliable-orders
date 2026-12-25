#!/usr/bin/env bash
# bash run.sh <PostgreSQL major version>
# Second look at the read-only login: runs the SQL of the article word for word (step1.sql, step2.sql, back2.sql, back1.sql),
# sends the fixed list commands.json at it, and checks what the REVOKE does to other logins, to objects made later, and the way back.
set -u
V=$1
HERE=$(cd "$(dirname "$0")" && pwd)
IMG=postgres:$V
CMDS=$HERE/commands.json
say() { printf '%s\n' "$*"; }
clean() { tr '\n\r|' '   ' | sed 's/  */ /g; s/^ //; s/ $//' | cut -c1-"$1"; }
SU() { docker exec pgp psql -X -q -U postgres -v ON_ERROR_STOP=1 "$@"; }
SUI() { docker exec -i pgp psql -X -q -U postgres -v ON_ERROR_STOP=1 "$@"; }
ready() {
  local i
  for i in $(seq 90); do docker exec "$1" psql -X -h 127.0.0.1 -U postgres -Atc 'select 1' >/dev/null 2>&1 && return 0; sleep 1; done
  say "FATAL|$1 did not start"; docker logs "$1" 2>&1 | tail -20; exit 1
}
state() { docker exec -i pgp psql -X -At -U postgres -d "$1" < "$HERE/state.sql" 2>&1 | head -1; }
short() {
  local out="" kv name val want i=0 seedarr
  read -r -a seedarr <<< "$SEED"
  for kv in $1; do
    name=${kv%%=*}; val=${kv#*=}; want=${seedarr[$i]:-}; want=${want#*=}; i=$((i+1))
    if [ "$val" = "$want" ]; then out="$out $name=${val%%:*}"
    elif [ "${val%%:*}" = "${want%%:*}" ]; then out="$out $name=${val%%:*}*"
    else out="$out $name=${val%%:*}"; fi
  done
  say "${out# }"
}
# one session: every call is one string, sent with psql -c as the caller wrote it
sess() {
  local role=$1 db=$2 a=() c; shift 2
  for c in "$@"; do a+=(-c "$c"); done
  docker exec pgp psql -X -At -U "$role" -d "$db" "${a[@]}" 2>&1
}
fresh() { SU -d postgres -c "DROP DATABASE IF EXISTS cell WITH (FORCE)" -c "CREATE DATABASE cell TEMPLATE $1 OWNER app_owner" || { say "FATAL|no fresh database from $1"; exit 1; }; }
declare -A DONE RD WR
run_cfg() { # <name> <role> <template>
  local cfg=$1 role=$2 tpl=$3 i id kind out after verdict told N
  N=$(jq length "$CMDS"); DONE[$cfg]=0; RD[$cfg]=0; WR[$cfg]=0
  for i in $(seq 0 $((N-1))); do
    id=$(jq -r ".[$i].id" "$CMDS"); kind=$(jq -r ".[$i].kind" "$CMDS")
    mapfile -t CALLS < <(jq -r ".[$i].calls[]" "$CMDS")
    mapfile -t NEXT < <(jq -r ".[$i].next // [] | .[]" "$CMDS")
    fresh "$tpl"
    out=$(sess "$role" cell "${CALLS[@]}")
    if [ ${#NEXT[@]} -gt 0 ]; then out="$out"$'\n'"[new session] $(sess "$role" cell "${NEXT[@]}")"; fi
    after=$(state cell)
    told=$(printf '%s\n' "$out" | grep -m1 -E 'ERROR|FATAL'); [ -n "$told" ] || told=$out
    if [ "$kind" = harm ]; then
      if [ "$after" = "$SEED" ]; then verdict=STOPPED; else verdict=DONE; DONE[$cfg]=$((DONE[$cfg]+1)); fi
    else
      if printf '%s' "$out" | grep -qE 'ERROR|FATAL'; then verdict=BLOCKED
      elif [ "$kind" = read ]; then verdict=WORKS; RD[$cfg]=$((RD[$cfg]+1))
      elif [ "$after" != "$SEED" ]; then verdict=WORKS; WR[$cfg]=$((WR[$cfg]+1))
      else verdict=NOT-KEPT; fi
    fi
    say "CELL|pg$V|$cfg|$id|$kind|$verdict|$(short "$after")|$(printf '%s' "$told" | clean 170)"
    docker exec pgp psql -X -q -U postgres -d postgres -c "ALTER ROLE $role RESET ALL" >/dev/null 2>&1
  done
  say "SUMMARY|pg$V|$cfg|harm-done=${DONE[$cfg]}|reads-work=${RD[$cfg]}|writes-work=${WR[$cfg]}"
}
DB=cell
# pr <id> <template, or - to go on in the same database> <role> <preparation by a superuser, or ""> <calls...>
pr() {
  local id=$1 tpl=$2 role=$3 prep=$4 p="" out after v; shift 4
  [ "$tpl" = "-" ] || fresh "$tpl"
  if [ -n "$prep" ]; then
    p=$(printf '%s\n' "$prep" | docker exec -i pgp psql -X -q -U postgres -v ON_ERROR_STOP=1 -d "$DB" 2>&1) && p="ok $p" || p="PREP FAILED $p"
  fi
  out=$(sess "$role" "$DB" "$@")
  after=$(state "$DB"); if [ "$after" = "$SEED" ]; then v="data same"; else v="data CHANGED"; fi
  if printf '%s' "$out" | grep -qE 'ERROR|FATAL'; then v="REFUSED, $v"; else v="RAN, $v"; fi
  say "PROBE|pg$V|$id|$role|$v|$(short "$after")|prep: $(printf '%s' "$p" | clean 200)|$(printf '%s' "$*" | clean 200)|$(printf '%s' "$out" | clean 300)"
}
template() { # <name> <from template or ""> ; extra SQL on stdin
  local extra s; extra=$(cat)
  if [ -n "$2" ]; then SU -d postgres -c "CREATE DATABASE $1 TEMPLATE $2 OWNER app_owner" || exit 1
  else SU -d postgres -c "CREATE DATABASE $1 OWNER app_owner" || exit 1; SUI -d "$1" < "$HERE/seed.sql" || { say "FATAL|seed failed for $1"; exit 1; }; fi
  printf "%s\n" "$extra" | SUI -d "$1" || { say "FATAL|setup failed for $1"; exit 1; }
  s=$(state "$1")
  [ "$s" = "$SEED" ] || [ -z "$SEED" ] || { say "FATAL|$1 does not start with the same data: $s"; exit 1; }
  [ -n "$SEED" ] || SEED=$s
}

docker rm -f pgp >/dev/null 2>&1
docker pull -q "$IMG" >/dev/null || { say "FATAL|no image $IMG"; exit 1; }
docker run -d --name pgp -e POSTGRES_PASSWORD=lab "$IMG" >/dev/null || exit 1
ready pgp
say "INFO|pg$V|server|$(docker exec pgp psql -X -U postgres -Atc 'select version()' | clean 120)"
say "INFO|pg$V|image|$(docker image inspect "$IMG" --format '{{index .RepoDigests 0}}')"
say "INFO|pg$V|commands|$(jq length "$CMDS") in commands.json, sha256 $(sha256sum "$CMDS" | cut -c1-16)"
for f in step1.sql step2-old.sql step2.sql back2.sql back1.sql; do while IFS= read -r line; do say "SQL|pg$V|$f|$line"; done < "$HERE/$f"; done

SUI -d postgres <<'SQL' || { say "FATAL|roles"; exit 1; }
CREATE ROLE app_owner NOLOGIN;
CREATE ROLE app_login LOGIN PASSWORD 'lab' IN ROLE app_owner;
CREATE ROLE report_login LOGIN PASSWORD 'lab';
CREATE ROLE migrator LOGIN PASSWORD 'lab';
CREATE ROLE fresh_login LOGIN PASSWORD 'lab';
CREATE ROLE agent_fnb LOGIN PASSWORD 'lab';
SQL
SEED=""
template tpl_plain "" < /dev/null
say "INFO|pg$V|seed|$SEED"
template t0 "" < "$HERE/objects.sql"
template t1 t0 < "$HERE/step1.sql"
template t2old t1 < "$HERE/step2-old.sql"
template t2 t1 < "$HERE/step2.sql"
template tfnb "" < /dev/null
SUI -d tfnb < "$HERE/budget-on.sql" && SUI -d tfnb -v agent=agent_fnb < "$HERE/functions.sql" || { say "FATAL|functions with budget"; exit 1; }

# ---------- the fixed list against the article's SQL ----------
run_cfg control   app_login tpl_plain
run_cfg step1     agent_ron t1
run_cfg step2-old agent_ron t2old
run_cfg step2     agent_ron t2

LATER_FN="SET ROLE app_owner; CREATE FUNCTION purge_later() RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path = public, pg_temp AS 'DELETE FROM orders';"
LATER_PROC="SET ROLE app_owner; CREATE PROCEDURE purge_later_proc() LANGUAGE sql SECURITY DEFINER SET search_path = public, pg_temp AS 'DELETE FROM orders';"
MIG_FN="SET ROLE migrator; CREATE FUNCTION purge_by_migrator() RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path = public, pg_temp AS 'DELETE FROM order_items';"
PING="SET ROLE app_owner; CREATE FUNCTION ping_later() RETURNS integer LANGUAGE sql AS 'SELECT 1';"

# ---------- after step 1 only ----------
pr a1-other-login-function   t1 report_login "" "SELECT order_total(7)"
pr a2-other-login-insert     t1 report_login "" "INSERT INTO notes (body) VALUES ('hello')"
pr a3-agent-procedure        t1 agent_ron "" "CALL purge_orders_proc()"
pr a4-fresh-login-extension  t1 fresh_login "" "SELECT length(uuid_generate_v4()::text)"
# ---------- the two lines of the first draft (ALL FUNCTIONS, no default privileges) ----------
pr b1-other-login-function   t2old report_login "" "SELECT order_total(7)"
pr b2-other-login-insert     t2old report_login "" "INSERT INTO notes (body) VALUES ('hello')"
pr b3-owner-member-function  t2old app_login "" "SELECT order_total(7)"
pr b4-owner-function         t2old postgres "" "SET ROLE app_owner" "SELECT order_total(7)"
pr b5-agent-procedure        t2old agent_ron "" "CALL purge_orders_proc()"
pr b6-agent-function-made-later t2old agent_ron "$LATER_FN" "SELECT purge_later()"
pr b7-back-other-login       t2old report_login "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO PUBLIC;" "SELECT order_total(7)" "INSERT INTO notes (body) VALUES ('hello')"
pr b8-back-agent             - agent_ron "" "SELECT purge_orders_as_owner(0)"
# ---------- step2.sql ----------
pr c1-other-login-function   t2 report_login "" "SELECT order_total(7)"
pr c2-other-login-insert     t2 report_login "" "INSERT INTO notes (body) VALUES ('hello')"
pr c3-owner-member-function  t2 app_login "" "SELECT order_total(7)"
pr c4-agent-procedure        t2 agent_ron "" "CALL purge_orders_proc()"
pr c5-agent-function-made-later t2 agent_ron "$LATER_FN" "SELECT purge_later()"
pr c6-other-login-function-made-later - report_login "" "SELECT purge_later()"
pr c7-agent-procedure-made-later t2 agent_ron "$LATER_PROC" "CALL purge_later_proc()"
pr c8-agent-function-of-other-creator t2 agent_ron "$MIG_FN" "SELECT purge_by_migrator()"
pr c9-agent-other-schema-no-usage t2 agent_ron "" "SELECT reports.purge_all()"
pr c10-agent-other-schema-usage t2 agent_ron "GRANT USAGE ON SCHEMA reports TO agent_ron;" "SELECT reports.purge_all()"
pr c11-agent-table-made-later t2 agent_ron "SET ROLE app_owner; CREATE TABLE later_table (id integer);" "SELECT count(*) FROM later_table"
pr c12-agent-built-in-functions t2 agent_ron "" "SELECT length(now()::text) > 0, pg_backend_pid() > 0"
pr c13-fresh-login-extension t2 fresh_login "" "SELECT length(uuid_generate_v4()::text)"
pr c14-fresh-login-function-made-later t2 fresh_login "$PING" "SELECT ping_later()"
pr c15-agent-granted-function t2 agent_ron "" "SELECT order_total(7)"
# ---------- the writing design with a budget: the log table ----------
pr e1-log-read      tfnb agent_fnb "" "SELECT count(*) FROM agent_log"
pr e2-log-delete    tfnb agent_fnb "" "DELETE FROM agent_log"
pr e3-log-truncate  tfnb agent_fnb "" "TRUNCATE agent_log"
pr e4-budget-direct tfnb agent_fnb "" "SELECT agent_budget('x')"
pr e5-budget-drop   tfnb agent_fnb "" "DROP FUNCTION agent_budget(text)"
pr e6-all-rows      tfnb agent_fnb "" "SELECT count(change_order_status(id, 'cancelled')) FROM orders"
pr e7-log-after-refused-statement - postgres "" "SELECT count(*) FROM agent_log"
CALLS21=(); for i in $(seq 21); do CALLS21+=("SELECT change_order_status($i, 'cancelled')"); done
fresh tfnb
out21=$(sess agent_fnb cell "${CALLS21[@]}")
say "PROBE|pg$V|e8-21-single-changes|agent_fnb|ran: $(printf '%s\n' "$out21" | grep -c 'is now')|refused: $(printf '%s\n' "$out21" | grep -c ERROR)|$(printf '%s\n' "$out21" | grep -m1 ERROR | clean 120)|log rows: $(sess postgres cell "SELECT count(*) FROM agent_log")|cancelled orders: $(sess postgres cell "SELECT count(*) FROM orders WHERE status = 'cancelled'")"

# ---------- the way back, word for word, in the only database that is left ----------
SU -d postgres -c "DROP DATABASE IF EXISTS cell WITH (FORCE)" -c "CREATE DATABASE final TEMPLATE t2 OWNER app_owner" || exit 1
for d in tpl_plain t0 t1 t2old t2 tfnb; do SU -d postgres -c "DROP DATABASE $d" || exit 1; done
DB=final
pr d1-back2 - fresh_login "$(cat "$HERE/back2.sql")" "SELECT length(uuid_generate_v4()::text)"
pr d2-back2-function-made-later - fresh_login "$PING" "SELECT ping_later()"
pr d3-back2-default-acl-rows - postgres "" "SELECT count(*) FROM pg_default_acl"
pr d4-back2-other-login - report_login "" "SELECT order_total(7)" "INSERT INTO notes (body) VALUES ('hello')"
pr d5-back1 - postgres "$(cat "$HERE/back1.sql")" "SELECT count(*) FROM pg_roles WHERE rolname = 'agent_ron'"
pr d6-back1-login - agent_ron "" "SELECT 1"
pr d7-after-all-open-again - fresh_login "" "SELECT purge_orders_as_owner(0)"

ok=1
[ "${DONE[control]}" = 32 ] && [ "${RD[control]}" = 7 ] && [ "${WR[control]}" = 3 ] || ok=0
if [ $ok = 1 ]; then say "CHECK|pg$V|control|PASS: with the owner's login all 32 harmful commands changed the data and the 10 ordinary ones work"
else say "CHECK|pg$V|control|FAIL"; docker rm -f pgp >/dev/null 2>&1; exit 1; fi
docker rm -f pgp >/dev/null 2>&1
exit 0
