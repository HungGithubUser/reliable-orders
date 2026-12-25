#!/bin/bash
# usage: all.sh <variant> ...   36 stops per variant (default assignor: 18), 6 side by side. The consumers run in a container with 2 CPUs, the broker in another one.
set -u; D=$(cd "$(dirname "$0")" && pwd)
docker network create r6-net >/dev/null
docker run -d --init --cpus 2 --memory 4g --network r6-net --name r6-dev mcr.microsoft.com/dotnet/sdk:10.0 sleep infinity >/dev/null 2>&1
docker run -d --cpus 2 --memory 1500m --network r6-net --name r6-kafka -e KAFKA_HEAP_OPTS="-Xms512m -Xmx512m" -e KAFKA_NODE_ID=1 -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://r6-kafka:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 confluentinc/cp-kafka:7.7.1 >/dev/null 2>&1
docker exec r6-dev mkdir -p /w; for f in "$D"/*.cs "$D"/*.csproj; do docker cp -q "$f" r6-dev:/w/; done
docker exec -w /w r6-dev sh -c "dotnet build -c Release -o /out -v q --nologo 2>&1 | grep -E 'error|Elapsed' | sort -u | head -20"
for v in "$@"; do case $v in *coop*) waves="0 6 12 18 24 30";; *) waves="0 6 12";; esac; for w in $waves; do
  for i in 1 2 3 4 5 6; do n=$((w + i)); (docker exec r6-dev timeout -k 5 200 /out/r6 run "$v" join long $n > "/tmp/$v-$n.txt" 2>&1; grep -h RESULT "/tmp/$v-$n.txt" || echo "$v $n: no result") & done; wait
done; echo "--- $v, stop 1"; grep -v RESULT "/tmp/$v-1.txt" | head -30
echo "TOTAL $v: Close() did not return in $(cat /tmp/$v-[0-9]*.txt | grep -c 'DID NOT RETURN') of $(cat /tmp/$v-[0-9]*.txt | grep -c RESULT)"; done
