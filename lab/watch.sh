folder=$1 emails=$2 answers=$3
source ./common.sh
cd "$folder"
("$W/clean" docker run --rm -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17-alpine > "$W/pg.log" 2>&1 &)
("$W/clean" dotnet run --project src/OldSystem > "$W/old.log" 2>&1 &)
db() { docker ps -q --filter ancestor=postgres:17-alpine | head -1; }
for i in $(seq 90); do curl -fsS http://localhost:5080/orders >/dev/null 2>&1 && docker exec "$(db)" pg_isready -q -h 127.0.0.1 && break; sleep 1; done
cat "$W/old.log"
step 90 "dotnet run --project src/Worker -- add $emails"
say "\$ SAVED_ANSWERS=$answers dotnet run --project src/Worker -- worker   (Ctrl+C after 60 s)"
timeout -s INT -k 10 60 "$W/clean" SAVED_ANSWERS=$answers dotnet run --project src/Worker -- worker; say "=> exit $?"
step 60 'dotnet run --project src/Worker -- list'
step 10 'curl -s http://localhost:5080/orders'; echo
docker exec "$(db)" psql -U postgres -Atc "select status, count(*) from emails group by 1"
clean
docker stop "$(db)" > /dev/null; pkill -f src/OldSystem/bin || true
