#!/usr/bin/env bash
# Proof on the old and the new code. Prints one line per check; ends with 1 if a check is not as expected.
set -uo pipefail
kit=$1; db=$2; bad=0
T=src/__tests__/stripe.webhook.duplicate.test.ts; CODE=src/lib/order/order.repo.ts
say() { echo "RESULT $*"; }
check() { if [ "$2" = "$3" ]; then say "ok   $1: $2"; else say "BAD  $1: got $2, expected $3"; bad=1; fi; }
run() { # label, jest arguments -> $R = failed/passed/skipped
  local label=$1; shift; rm -f r.json; local s=$SECONDS
  ${PIN:-} timeout -k 5 150 npx jest --json --outputFile=r.json "$@" > out.log 2>&1
  local rc=$?; [ $rc = 124 ] && { echo '  STOPPED after 150 s'; tail -20 out.log; }
  R=$(node -e 'const r=require("./r.json");console.log(`${r.numFailedTests} failed ${r.numPassedTests} passed ${r.numPendingTests} skipped ${r.numRuntimeErrorTestSuites} broken files`)' 2>/dev/null || echo "no result")
  echo "  $label: $R ($((SECONDS-s)) s)"
}
names() { node -e 'for(const f of require("./r.json").testResults){for(const a of f.assertionResults)if(a.status==="failed")console.log("    failed: "+a.title);if(f.message&&!f.assertionResults.length)console.log(f.message.slice(0,1500))}'; }
ten() { local n=0; for i in $(seq 10); do run "$1, run $i" stripe.webhook.duplicate; [ "$R" = "$2" ] && n=$((n+1)); [ "$i" = 1 ] && { names; grep -E 'Received|orders gave' out.log | head -6; }; done; check "$1, runs with '$2'" "$n of 10" "10 of 10"; }
OLD='5 failed 4 passed 0 skipped 0 broken files'; NEW='0 failed 9 passed 0 skipped 0 broken files'

run "existing tests, old code"; names; check "existing tests on the old code" "$R" '0 failed 60 passed 0 skipped 0 broken files'
npx tsc --noEmit -p . > tsc-old.log 2>&1; say "type check, old code: $(grep -c 'error TS' tsc-old.log) errors"

git apply --include="$T" "$kit/delivery/fix.patch"
export TEST_DATABASE_URL=$db
ten "new test, old code" "$OLD"
git apply "$kit/setup/variant-a.patch"; run "new test, variant a"; names; say "variant a (cancel if the status has not changed), all tests: $R"; git checkout -q $CODE
git apply --include="$CODE" "$kit/delivery/fix.patch"
run "existing tests not adapted, new code"; names; say "existing tests before their two stand-ins were adapted, new code, with new test: $R"
git apply --include="src/__tests__/order.repo.test.ts" "$kit/delivery/fix.patch"
ten "new test, new code" "$NEW"
docker update --cpuset-cpus 0,1 "$PG" >/dev/null; PIN="taskset -c 0,1"
ten "new test, new code, 2 cores" "$NEW"
git stash -q -- $CODE; ten "new test, old code, 2 cores" "$OLD"; git stash pop -q
docker update --cpuset-cpus "0-$(($(nproc)-1))" "$PG" >/dev/null; PIN=
run "all tests, new code"; names; check "all tests on the new code" "$R" '0 failed 69 passed 0 skipped 0 broken files'
run "all tests, new code, one worker" -w 1; check "all tests, one worker" "$R" '0 failed 69 passed 0 skipped 0 broken files'
(unset TEST_DATABASE_URL; run "all tests, no database address"; say "without TEST_DATABASE_URL: $R")
npx tsc --noEmit -p . > tsc-new.log 2>&1; say "type check, new code: $(grep -c 'error TS' tsc-new.log) errors"; diff tsc-old.log tsc-new.log && say "ok   type check same before and after" || bad=1

cp "$kit/setup/extra.test.ts" src/__tests__/extra.test.ts
clean() { docker exec "$PG" psql -q -U postgres -d shop_test -c 'TRUNCATE "Order","Payment","OrderItem","OrderUpdate" CASCADE'; }
list() { docker exec -i "$PG" psql -U postgres -d shop_test -At < "$kit/delivery/affected-orders.sql"; }
for v in new old; do
  [ $v = old ] && git stash -q -- $CODE
  for ORDERS in 3 12; do export ORDERS
    clean; run "measurements $v" --forceExit extra.test -t load; grep MEASURED out.log | sed "s/MEASURED/RESULT $v code:/"
    grep -ohiE 'deadlock detected|Unable to start a transaction[^"]*|Transaction already closed|expired transaction|P20[0-9][0-9]|write conflict' out.log | sort | uniq -c | head -5
  done; unset ORDERS
  clean; run "measurements $v" --forceExit extra.test -t load; EXPECT=3
  say "$v code: rows in affected-orders.sql after the load: $(list | wc -l), items added too often: $(list | awk -F'|' '{s+=$6} END{print s+0}'), stock above the right value: $(docker exec "$PG" psql -U postgres -d shop_test -At -c "select coalesce(sum(p.stock-$EXPECT),0) from \"Product\" p where p.name='Mug' and p.id in (select \"productId\" from \"OrderItem\")")"
  run "measurements $v" --forceExit extra.test -t succeeded; grep MEASURED out.log | sed "s/MEASURED/RESULT $v code:/"
  [ $v = old ] && git stash pop -q
done
say "Node $(node -v), $(docker exec "$PG" postgres --version), $(nproc) cores, $(npx prisma -v 2>/dev/null | grep -m1 -i '^prisma  *:')"
exit $bad
