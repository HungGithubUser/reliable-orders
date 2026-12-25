set -uo pipefail
source "$1/common.sh" "$1"; cd "$W/order-emails"
short() { grep -vE '^\s+at |^\s*$|\[testcontainers' | cut -c1-260; }
printf '{"sdk":{"version":"10.0.100","rollForward":"latestFeature"}}' > "$W/global.json"
say "SDK $(dotnet --version), Docker $(docker --version)"
step 600 'dotnet test' | short
for name in look-first same-code; do
  step 60 "bash remove-protection.sh $name"
  step 400 'dotnet test' | short | grep -vE '^  (Stack|Error)' | tail -60
  step 60 'git checkout src'; git status --short
done
step 300 'dotnet test --logger "console;verbosity=detailed"' | short | grep -E "COUNTS|Passed:|Failed|Total|exit"
step 60 'bash remove-protection.sh'
say "--- watch it work"
T0=$SECONDS
("$W/clean" docker run --rm -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17-alpine > "$W/pg.log" 2>&1 &)
("$W/clean" dotnet run --project src/OldSystem > "$W/old.log" 2>&1 &)
step 60 'dotnet run --project src/Worker -- add emails/test.json' 2>&1 | head -12
for i in $(seq 30); do curl -fsS http://localhost:5080/orders >/dev/null 2>&1 && docker exec "$(docker ps -q --filter ancestor=postgres:17-alpine | head -1)" pg_isready -q -h 127.0.0.1 && break; sleep 1; done
say "both up after $((SECONDS - T0)) s"; cat "$W/old.log"
step 60 'dotnet run --project src/Worker -- add emails/test.json' 2>&1 | head -12
pg=$(docker ps -q --filter ancestor=postgres:17-alpine | head -1)
( t=$SECONDS; for i in $(seq 200); do n=$(docker exec "$pg" psql -U postgres -Atc "select count(*) from emails where status in ('new','entering')" 2>/dev/null); [ "$n" = 0 ] && { echo "all 30 handled after $((SECONDS - t)) s" > "$W/done"; break; }; sleep 0.5; done ) &
say '$ SAVED_ANSWERS=answers/test-run-3.json dotnet run --project src/Worker -- worker   (Ctrl+C after 60 s)'
timeout -s INT -k 10 60 "$W/clean" SAVED_ANSWERS=answers/test-run-3.json dotnet run --project src/Worker -- worker; say "=> exit $?"
pgrep -af "Worker worker|Worker.dll worker" || say "no worker left running"
cat "$W/done"
step 60 'dotnet run --project src/Worker -- list'
step 10 'curl -s http://localhost:5080/orders'
docker exec "$pg" psql -U postgres -Atc "select status, count(*) from emails group by 1"
docker exec "$pg" psql -U postgres -Atc "select e.message_id, o.id, o.lines from orders o join emails e on e.id = o.email_id where e.message_id in ('T19','T11')"
say "git status: $(git status --short | wc -l) changed files"
docker stop "$pg" >/dev/null; pkill -f src/OldSystem/bin || true
