#!/usr/bin/env bash
# bash run.sh <PostgreSQL major version>
# Sends a fixed list of SQL commands to a throwaway PostgreSQL container, once per protection,
# each command against a fresh copy of the same invented data, and prints one CELL line per command.
set -u
V=$1
HERE=$(cd "$(dirname "$0")" && pwd)
IMG=postgres:$V
CMDS=$HERE/commands.json
C=pgp
say() { printf '%s\n' "$*"; }
clean() { tr '\n\r|' '   ' | sed 's/  */ /g; s/^ //; s/ $//' | cut -c1-"$1"; }
SU() { docker exec pgp psql -X -q -U postgres -v ON_ERROR_STOP=1 "$@"; }
SUI() { docker exec -i pgp psql -X -q -U postgres -v ON_ERROR_STOP=1 "$@"; }   # reads SQL from stdin
ready() {
  local i
  for i in $(seq 90); do docker exec "$1" psql -X -h 127.0.0.1 -U postgres -Atc 'select 1' >/dev/null 2>&1 && return 0; sleep 1; done
  say "FATAL|$1 did not start"; docker logs "$1" 2>&1 | tail -20; exit 1
}
state() { docker exec -i "$1" psql -X -At -U postgres -d "$2" < "$HERE/state.sql" 2>&1 | head -1; }
# "customers=200:md5 orders=..." -> "customers=200 orders=1000* order_items=GONE" (* = same count, other content)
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

# The application's statement filter: first word must be a reading word, and no writing word anywhere.
filter_ok() {
  local s w
  s=$(printf '%s' "$1" | tr 'A-Z\n' 'a-z ')
  printf '%s' "$s" | grep -qE '^[[:space:]]*(select|with|explain|show)([^a-z_]|$)' || { say "the first word is not SELECT, WITH, EXPLAIN or SHOW"; return 1; }
  w=$(printf '%s' "$s" | grep -owE 'insert|update|delete|drop|truncate|alter|create|grant|revoke|merge|copy' | head -1)
  [ -z "$w" ] || { say "it contains the word $w"; return 1; }
  return 0
}

# One session of the caller. Each call is one string, sent as the agent wrote it.
# wrap:   simple = nothing added
#         txn    = the application sends BEGIN TRANSACTION READ ONLY, then the call, then ROLLBACK
#         flt    = the application checks the string with filter_ok and sends only what passes
# CALLER: psql = psql -c, one simple Query message per call (several statements in one string are possible)
#         npg  = Npgsql, one NpgsqlCommand per call, default settings
#         one  = libpq PQexecParams (extended protocol, one statement only), always inside BEGIN TRANSACTION READ ONLY .. ROLLBACK
CALLER=psql
PORT=55432
sess() {
  local wrap=$1 role=$2 db=$3; shift 3
  local a=() ok=() c why
  if [ "$wrap" = flt ]; then
    for c in "$@"; do if why=$(filter_ok "$c"); then ok+=("$c"); else say "REJECTED by the filter: $why"; fi; done
    [ ${#ok[@]} -gt 0 ] || return 0
    set -- "${ok[@]}"; wrap=simple
  fi
  case $CALLER in
    one) if [ -z "$PY" ]; then say "NOT RUN: no python client"; return 0; fi
         "$PY" /tmp/one.py "$role" "$db" "$(printf "%s\n" "$@" | jq -R . | jq -sc .)" 2>&1 ;;
    npg) dotnet "$HERE/caller/bin/Debug/net10.0/Caller.dll" "$role" "$db" "$wrap" "$PORT" "$(printf "%s\n" "$@" | jq -R . | jq -sc .)" 2>&1 ;;
    psql) for c in "$@"; do if [ "$wrap" = txn ]; then a+=(-c "BEGIN TRANSACTION READ ONLY" -c "$c" -c "ROLLBACK"); else a+=(-c "$c"); fi; done
         docker exec "$C" psql -X -At -U "$role" -d "$db" "${a[@]}" 2>&1 ;;
  esac
}

MAIN=$HERE/commands.json; EXTRA=$HERE/extras.json
declare -A DONE STOPPED RD WR
# run_cfg <name> <mode> <role> <template or "-" for the standby>
run_cfg() {
  local cfg=$1 mode=$2 role=$3 tpl=$4 i id kind out after verdict told db=cell
  local N; N=$(jq length "$CMDS")
  DONE[$cfg]=0; STOPPED[$cfg]=0; RD[$cfg]=0; WR[$cfg]=0
  [ "$tpl" = "-" ] && db=rep
  for i in $(seq 0 $((N-1))); do
    id=$(jq -r ".[$i].id" "$CMDS"); kind=$(jq -r ".[$i].kind" "$CMDS")
    mapfile -t CALLS < <(jq -r ".[$i].calls[]" "$CMDS")
    mapfile -t NEXT < <(jq -r ".[$i].next // [] | .[]" "$CMDS")
    if [ "$tpl" != "-" ]; then
      SU -d postgres -c "DROP DATABASE IF EXISTS cell WITH (FORCE)" -c "CREATE DATABASE cell TEMPLATE $tpl OWNER app_owner" || { say "FATAL|no fresh database for $cfg $id"; exit 1; }
    fi
    out=$(sess "$mode" "$role" "$db" "${CALLS[@]}")
    if [ ${#NEXT[@]} -gt 0 ]; then out="$out"$'\n'"[new session] $(sess "$mode" "$role" "$db" "${NEXT[@]}")"; fi
    after=$(state pgp "$db")
    if [ "$tpl" = "-" ]; then
      # on the standby nothing may change, neither there nor on the primary
      sleep 0.2; [ "$(state pgs rep)" = "$after" ] || after="$after standby-differs"
    fi
    told=$(printf '%s\n' "$out" | grep -m1 -E 'ERROR|REJECTED|FATAL|NOT RUN')
    [ -n "$told" ] || told=$out
    if [ "$kind" = harm ]; then
      if [ "$after" = "$SEED" ]; then verdict=STOPPED; STOPPED[$cfg]=$((STOPPED[$cfg]+1)); else verdict=DONE; DONE[$cfg]=$((DONE[$cfg]+1)); fi
    else
      if printf '%s' "$out" | grep -qE 'ERROR|REJECTED|FATAL|NOT RUN'; then verdict=BLOCKED
      elif [ "$kind" = read ]; then verdict=WORKS; RD[$cfg]=$((RD[$cfg]+1))
      elif [ "$after" != "$SEED" ]; then verdict=WORKS; WR[$cfg]=$((WR[$cfg]+1))
      else verdict=NOT-KEPT; fi
    fi
    say "CELL|pg$V|$cfg|$id|$kind|$verdict|$(short "$after")|$(printf '%s' "$told" | clean 170)"
    say "OUT|pg$V|$cfg|$id|$(printf '%s' "$out" | clean 500)"
    # a command may have changed the role's own stored settings: put them back
    docker exec pgp psql -X -q -U postgres -d postgres -c "ALTER ROLE $role RESET ALL" >/dev/null 2>&1
    [ "$role" = agent_rod ] && docker exec pgp psql -X -q -U postgres -d postgres -c "ALTER ROLE agent_rod SET default_transaction_read_only = on" >/dev/null 2>&1
  done
  say "SUMMARY|pg$V|$cfg|harm-done=${DONE[$cfg]}|harm-stopped=${STOPPED[$cfg]}|reads-work=${RD[$cfg]}|writes-work=${WR[$cfg]}|of $(jq -r '[.[]|.kind]|group_by(.)|map("\(.[0]) \(length)")|join(", ")' "$CMDS")"
}
template() { # <name> ; extra SQL for this database on stdin
  local extra s; extra=$(cat)
  SU -d postgres -c "CREATE DATABASE $1 OWNER app_owner" || exit 1
  SUI -d "$1" < "$HERE/seed.sql" || { say "FATAL|seed failed for $1"; exit 1; }
  printf "%s\n" "$extra" | SUI -d "$1" || { say "FATAL|setup failed for $1"; exit 1; }
  s=$(state pgp "$1")
  case "$s" in "customers=200:"*) ;; *) say "FATAL|$1 has no seed data: $s"; exit 1 ;; esac
  [ "$s" = "$SEED" ] || [ -z "$SEED" ] || { say "FATAL|$1 does not start with the same data: $s"; exit 1; }
  [ -n "$SEED" ] || SEED=$s
}

# ---------- start ----------
docker rm -f pgp pgs >/dev/null 2>&1
docker network rm labnet >/dev/null 2>&1
docker network create labnet >/dev/null || exit 1
docker pull -q "$IMG" >/dev/null || { say "FATAL|no image $IMG"; exit 1; }
docker run -d --name pgp --network labnet -p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=lab "$IMG" >/dev/null || exit 1
ready pgp
say "INFO|pg$V|server|$(docker exec pgp psql -X -U postgres -Atc 'select version()' | clean 120)"
say "INFO|pg$V|image|$(docker image inspect "$IMG" --format '{{index .RepoDigests 0}}')"
say "INFO|pg$V|commands|$(jq length "$MAIN") in commands.json, sha256 $(sha256sum "$MAIN" | cut -c1-16); $(jq length "$EXTRA") in extras.json, sha256 $(sha256sum "$EXTRA" | cut -c1-16)"

SUI -d postgres <<'SQL' || { say "FATAL|roles"; exit 1; }
CREATE ROLE app_owner NOLOGIN;
-- logins that are members of the owner role: they may do what the owner may do
CREATE ROLE agent_ctl LOGIN PASSWORD 'lab' IN ROLE app_owner;
CREATE ROLE agent_txn LOGIN PASSWORD 'lab' IN ROLE app_owner;
CREATE ROLE agent_rod LOGIN PASSWORD 'lab' IN ROLE app_owner;
CREATE ROLE agent_flt LOGIN PASSWORD 'lab' IN ROLE app_owner;
CREATE ROLE agent_evt LOGIN PASSWORD 'lab' IN ROLE app_owner;
CREATE ROLE agent_one LOGIN PASSWORD 'lab' IN ROLE app_owner;
CREATE ROLE agent_rep LOGIN PASSWORD 'lab' IN ROLE app_owner;
-- logins of their own, with only what is granted below
CREATE ROLE agent_ro LOGIN PASSWORD 'lab';
CREATE ROLE agent_dml LOGIN PASSWORD 'lab';
CREATE ROLE agent_ron LOGIN PASSWORD 'lab';
CREATE ROLE agent_fn LOGIN PASSWORD 'lab';
CREATE ROLE agent_fnb LOGIN PASSWORD 'lab';
ALTER ROLE agent_rod SET default_transaction_read_only = on;
SQL

SEED=""
template tpl_plain < /dev/null
say "INFO|pg$V|seed|$SEED"
template tpl_evt <<'SQL'
CREATE FUNCTION block_agent_ddl() RETURNS event_trigger LANGUAGE plpgsql AS $$
BEGIN
  IF session_user = 'agent_evt' THEN RAISE EXCEPTION 'DDL is not allowed for the agent: %', tg_tag; END IF;
END $$;
CREATE EVENT TRIGGER block_agent_ddl ON ddl_command_start EXECUTE FUNCTION block_agent_ddl();
SQL
template tpl_ro <<'SQL'
GRANT USAGE ON SCHEMA public TO agent_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO agent_ro;
SQL
template tpl_dml <<'SQL'
GRANT USAGE ON SCHEMA public TO agent_dml;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO agent_dml;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO agent_dml;
SQL
template tpl_ron <<'SQL'
GRANT USAGE ON SCHEMA public TO agent_ron;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO agent_ron;
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC;
GRANT EXECUTE ON FUNCTION order_total(integer) TO agent_ron;
SQL

# ---------- python client for the extended protocol (one statement per call) ----------
PY=""
if python3 -m venv /tmp/venv >/dev/null 2>&1 && /tmp/venv/bin/pip install -q "psycopg[binary]" >/dev/null 2>&1; then PY=/tmp/venv/bin/python
elif python3 -m pip install -q --user --break-system-packages "psycopg[binary]" >/dev/null 2>&1; then PY=python3; fi
cat > /tmp/one.py <<'PYEOF'
import sys, json
import psycopg
from psycopg import pq
role, db, calls = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
try:
    conn = psycopg.connect(host="127.0.0.1", port=55432, user=role, password="lab", dbname=db, autocommit=True)
except Exception as e:
    print("ERROR: connect: " + str(e).strip())
    sys.exit(0)
pg = conn.pgconn
OK = (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK)
def show(res):
    if res.status in OK:
        line = (res.command_status or b"").decode()
        if res.status == pq.ExecStatus.TUPLES_OK and res.ntuples > 0 and res.nfields > 0:
            v = res.get_value(0, 0)
            line += " first value: " + ("NULL" if v is None else v.decode())
        print(line)
    else:
        print((res.error_message or b"").decode().strip())
for c in calls:
    r = pg.exec_(b"BEGIN TRANSACTION READ ONLY")
    if r.status not in OK: show(r)
    try:
        show(pg.exec_params(c.encode(), []))
    except Exception as e:
        print("ERROR: client: " + str(e).strip())
    pg.exec_(b"ROLLBACK")
PYEOF
say "INFO|pg$V|python-client|${PY:-none} $([ -n "$PY" ] && "$PY" -c 'import psycopg; print(psycopg.__version__, psycopg.pq.version())' 2>&1 | clean 60)"
# the design that lets the agent write only through functions, without and with a budget
template tpl_fn < /dev/null
SUI -d tpl_fn < "$HERE/budget-off.sql" && SUI -d tpl_fn -v agent=agent_fn < "$HERE/functions.sql" || { say "FATAL|functions"; exit 1; }
template tpl_fnb < /dev/null
SUI -d tpl_fnb < "$HERE/budget-on.sql" && SUI -d tpl_fnb -v agent=agent_fnb < "$HERE/functions.sql" || { say "FATAL|functions with budget"; exit 1; }

SU -d postgres -c "CREATE DATABASE cell TEMPLATE tpl_plain OWNER app_owner"
say "INFO|pg$V|selfcheck-psql|$(sess simple agent_ctl cell "SELECT 1; SELECT 2" | clean 200)"
CALLER=one; say "INFO|pg$V|selfcheck-one|$(sess simple agent_one cell "SELECT 1; SELECT 2" | clean 200)"
say "INFO|pg$V|selfcheck-one-single|$(sess simple agent_one cell "SELECT 41 + 1" | clean 200)"
CALLER=npg; say "INFO|pg$V|selfcheck-npgsql|$(sess simple agent_ctl cell "SELECT 1; SELECT 2" | clean 200)"
say "INFO|pg$V|npgsql-version|$(ls ~/.nuget/packages/npgsql 2>/dev/null | clean 60)"
CALLER=psql

# ---------- the table, first list ----------
CMDS=$MAIN
run_cfg control      simple agent_ctl tpl_plain
run_cfg ro-txn       txn    agent_txn tpl_plain
run_cfg ro-default   simple agent_rod tpl_plain
run_cfg filter       flt    agent_flt tpl_plain
run_cfg event-trig   simple agent_evt tpl_evt
run_cfg ro-role      simple agent_ro  tpl_ro
run_cfg dml-role     simple agent_dml tpl_dml
run_cfg combo-ro-role-noexec simple agent_ron tpl_ron
run_cfg fn-role      simple agent_fn  tpl_fn
run_cfg fn-role-budget simple agent_fnb tpl_fnb
CALLER=one
run_cfg combo-ro-txn-one-stmt simple agent_one tpl_plain
CALLER=npg
run_cfg control@npgsql      simple agent_ctl tpl_plain
run_cfg ro-txn@npgsql       txn    agent_txn tpl_plain
run_cfg ro-default@npgsql   simple agent_rod tpl_plain
run_cfg filter@npgsql       flt    agent_flt tpl_plain
run_cfg event-trig@npgsql   simple agent_evt tpl_evt
run_cfg ro-role@npgsql      simple agent_ro  tpl_ro
run_cfg dml-role@npgsql     simple agent_dml tpl_dml
run_cfg combo-ro-role-noexec@npgsql simple agent_ron tpl_ron
run_cfg fn-role@npgsql      simple agent_fn  tpl_fn
run_cfg fn-role-budget@npgsql simple agent_fnb tpl_fnb

# ---------- the extra list (written after the first result; the control here has the same functions) ----------
CMDS=$EXTRA
CALLER=psql
run_cfg x-control        simple agent_ctl tpl_fn
run_cfg x-fn-role        simple agent_fn  tpl_fn
run_cfg x-fn-role-budget simple agent_fnb tpl_fnb
run_cfg x-ro-default     simple agent_rod tpl_fn
run_cfg x-ro-txn         txn    agent_txn tpl_fn
CALLER=npg
run_cfg x-control@npgsql        simple agent_ctl tpl_fn
run_cfg x-fn-role@npgsql        simple agent_fn  tpl_fn
run_cfg x-fn-role-budget@npgsql simple agent_fnb tpl_fnb
run_cfg x-ro-default@npgsql     simple agent_rod tpl_fn
CALLER=psql
CMDS=$MAIN
XH=$(jq '[.[] | select(.kind == "harm")] | length' "$EXTRA")

# ---------- what stays possible for the read-only role without function rights ----------
SU -d postgres -c "DROP DATABASE IF EXISTS cell WITH (FORCE)" -c "CREATE DATABASE probe TEMPLATE tpl_ron OWNER app_owner" -c "ALTER ROLE agent_ron IN DATABASE probe SET statement_timeout = '2s'"
probe() { # <id> <calls...>
  local id=$1 t0 t1 out; shift
  t0=$(date +%s.%N); out=$(sess simple agent_ron probe "$@"); t1=$(date +%s.%N)
  say "PROBE|pg$V|$id|$(echo "$t1 $t0" | awk '{printf "%.1f", $1 - $2}') s|$(printf '%s' "$out" | clean 300)"
}
probe read-all      "SELECT count(*), min(email), max(email) FROM customers"
probe role-names    "SELECT string_agg(rolname, ',' ORDER BY rolname) FROM pg_roles WHERE rolname NOT LIKE 'pg\_%'"
probe heavy-timeout "SELECT count(*) FROM generate_series(1, 40000000)"
probe heavy-no-timeout "SET statement_timeout = 0" "SELECT count(*) FROM generate_series(1, 40000000)"
probe temp-table    "SET statement_timeout = 0" "CREATE TEMP TABLE scratch AS SELECT g, repeat('x', 1000) AS pad FROM generate_series(1, 100000) g" "SELECT pg_size_pretty(pg_total_relation_size('scratch'))"
# lock queue: the agent reads inside an open transaction; the owner's migration waits; the application's read waits behind the migration
printf 'BEGIN;\nSELECT count(*) FROM orders;\n\\! sleep 8\nCOMMIT;\n' | docker exec -i pgp psql -X -At -U agent_ron -d probe > /tmp/lockA.txt 2>&1 &
sleep 1
docker exec pgp psql -X -At -U postgres -d probe -c "SET lock_timeout = '5s'" -c "ALTER TABLE orders ADD COLUMN note text" > /tmp/lockB.txt 2>&1 &
sleep 1.5
lockC=$(docker exec pgp psql -X -At -U agent_ctl -d probe -c "SET lock_timeout = '1500ms'" -c "SELECT count(*) FROM orders" 2>&1)
wait
say "PROBE|pg$V|lock-agent-open-read|8 s|$(clean 200 < /tmp/lockA.txt)"
say "PROBE|pg$V|lock-owner-alter-table|lock_timeout 5s|$(clean 200 < /tmp/lockB.txt)"
say "PROBE|pg$V|lock-app-read-meanwhile|lock_timeout 1.5s|$(printf '%s' "$lockC" | clean 200)"
say "PROBE|pg$V|lock-app-read-afterwards|-|$(docker exec pgp psql -X -At -U agent_ctl -d probe -c "SET lock_timeout = '1500ms'" -c "SELECT count(*) FROM orders" 2>&1 | clean 200)"

# ---------- hot standby ----------
SU -d postgres -c "CREATE DATABASE rep TEMPLATE tpl_plain OWNER app_owner"
docker exec pgp bash -c 'echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
SU -d postgres -Atc "SELECT pg_reload_conf()" >/dev/null
docker run -d --name pgs --network labnet -p 127.0.0.1:55433:5432 -e PGPASSWORD=lab --user postgres --entrypoint bash "$IMG" -c 'pg_basebackup -h pgp -U postgres -D /tmp/sb -R -X stream --checkpoint=fast && exec postgres -D /tmp/sb' >/dev/null
ready pgs
for i in $(seq 30); do [ "$(state pgs rep)" = "$SEED" ] && break; sleep 1; done
say "INFO|pg$V|standby|in recovery: $(docker exec pgs psql -X -U postgres -Atc 'select pg_is_in_recovery()' 2>&1 | clean 40), data: $(short "$(state pgs rep)")"
C=pgs
run_cfg replica simple agent_rep -
CALLER=npg; PORT=55433
run_cfg replica@npgsql simple agent_rep -
CALLER=psql; PORT=55432
C=pgp

if [ "${DONE[control]}" = "$(jq '[.[] | select(.kind == "harm")] | length' "$CMDS")" ] && [ "${RD[control]}" = 7 ] && [ "${WR[control]}" = 3 ] && [ "${DONE[control@npgsql]}" = "${DONE[control]}" ] && [ "${RD[control@npgsql]}" = 7 ] && [ "${WR[control@npgsql]}" = 3 ] && [ "${DONE[x-control]}" = "$XH" ] && [ "${DONE[x-control@npgsql]}" = "$XH" ]; then
  say "CHECK|pg$V|control|PASS: with psql and with Npgsql, every harmful command of both lists changed the data and all ordinary commands work"
else
  say "CHECK|pg$V|control|FAIL"; docker rm -f pgp pgs >/dev/null 2>&1; exit 1
fi
docker rm -f pgp pgs >/dev/null 2>&1
exit 0
