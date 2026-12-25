# Containers share one network namespace.
docker(){ timeout 300 docker "$@"; }   # no command waits for ever
FILE=${FILE:-retries}; N=${N:-rtv2}; cd "$(dirname "${BASH_SOURCE[0]}")"; LAB=$PWD
clean(){ docker rm -f $N-app $N-app2 $N-pg $N-kafka $N-net >/dev/null 2>&1; }
up(){ clean; docker run -d --name $N-net --entrypoint sleep curlimages/curl 36000 >/dev/null
  docker run -d --name $N-pg --network container:$N-net -e POSTGRES_PASSWORD=postgres postgres:17-alpine >/dev/null
  docker run -d --name $N-kafka --network container:$N-net apache/kafka:3.9.1 >/dev/null
  for i in $(seq 90); do docker exec $N-pg pg_isready -h 127.0.0.1 -q && k --list >/dev/null 2>&1 && break; sleep 1; done; }
k(){ docker exec $N-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }
# start <name> <port> <sed expression for a variant, or empty>
start(){ mkdir -p $LAB/tmp/$N; sed "${3:-}" $SRC/$FILE.cs > $LAB/tmp/$N/$1.cs
  docker run -d --name $1 --network container:$N-net -v rtv2-nuget:/root/.nuget/packages -v $LAB/tmp/$N/$1.cs:/s/$FILE.cs:ro -w /tmp -e ASPNETCORE_URLS=http://localhost:$2 \
    mcr.microsoft.com/dotnet/sdk:10.0 sh -c 'cp /s/'$FILE'.cs . && exec dotnet run '$FILE'.cs' >/dev/null
  for i in $(seq 180); do docker exec $N-net curl -s -o /dev/null localhost:$2 && return; sleep 1; done; echo "APP NOT UP"; docker logs $1 2>&1 | tail -20; exit 1; }
stop(){ docker stop -t 20 $1 >/dev/null; docker logs $1 > $LAB/tmp/$N/$1.last.log 2>&1; docker rm $1 >/dev/null; }
kill9(){ docker kill -s KILL $1 >/dev/null; docker rm -f $1 >/dev/null; }
q(){ docker exec $N-pg psql -U postgres -Atc "$1"; }
http(){ docker exec $N-net curl -s -g "$@"; echo; }
sh_(){ docker exec $N-net sh -c "$1"; }
lag(){ docker exec $N-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-service 2>/dev/null | awk '$2=="orders"{r=1; s+=($6=="-" ? 1 : $6)} END{print r ? s : "unknown"}'; }
drained(){ for i in $(seq ${1:-120}); do [ "$(lag)" = 0 ] && return; sleep 1; done; echo "NOT DRAINED, lag $(lag)"; }
count(){ echo "orders $(q 'select count(*) from orders') | processed $(q 'select count(*) from processed_messages') | dead: failed $(q 'select count(*) from dead_letters where failed') behind $(q 'select count(*) from dead_letters where not failed') open $(q 'select count(*) from dead_letters where resolved_at is null')"; }
FIX='s/new() { PropertyNameCaseInsensitive = true }/JsonSerializerOptions.Web/'
NOGUARD='s/const int MaxParked = 20/const int MaxParked = 1000000/'
mkdir -p $LAB/tmp/$N
say(){ echo "$1 = $2"; }
uuid(){ cat /proc/sys/kernel/random/uuid; }
raw(){ printf 'message-id:%s\t%s\t%s\n' "$(uuid)" "$1" "$2"; }
event(){ raw "$1" "{\"type\":\"$2\",\"orderId\":\"$1\",\"amount\":$3}"; }
send(){ docker exec -i $N-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders --property parse.headers=true --property parse.key=true 2>&1 | grep -v '^>*$'; }
applog(){ docker logs $1 2>&1; }
history(){ q "create table order_log (n bigint generated always as identity, id text, amount numeric);
  create function log_order() returns trigger language plpgsql as 'begin insert into order_log(id,amount) values (new.id,new.amount); return new; end'; create trigger t after insert or update on orders for each row execute function log_order()" >/dev/null; }
changes(){ q "select string_agg(amount::text, ',' order by n) from order_log where id='$1'"; }
from_start(){ docker exec $N-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group order-service --topic orders --reset-offsets --to-earliest --execute | grep -q orders || { echo "OFFSET NOT RESET"; exit 1; }; }
