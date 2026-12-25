#!/bin/bash
# A second consumer group with the same code: on the same database, in its own database, in its own schema.
. "$(dirname "$0")/lib.sh"; up
group(){ echo "s/GroupId = \"order-service\"/GroupId = \"$1\"/;s/Password=postgres;Timeout/Password=postgres;$2Timeout/"; }
caught_up(){ for i in $(seq 120); do [ "$(docker exec $N-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $1 2>/dev/null | awk '$2=="orders"{r=1; s+=($6=="-" ? 1 : $6)} END{print r ? s : "unknown"}')" = 0 ] && return; sleep 1; done; echo "NOT CAUGHT UP $1"; }
what(){ applog $1 | grep -oE 'Applied|Skipped a duplicate|Parked behind|Parked bad' | sort | uniq -c | awk '{n=$1; $1=""; printf "%s%s %s", (NR>1?", ":""), substr($0,2), n}'; }
start $N-app 5000; { for i in $(seq 20); do event g$i placed 10; done; event bad changed 5; } | send; drained; say "first group" "$(what $N-app)"
start $N-app2 5001 "$(group second "")"; caught_up second; say "second group, same database" "$(what $N-app2)"
{ for i in $(seq 21 120); do event g$i placed 10; done; } | send; drained; caught_up second
a=$(applog $N-app | grep -c Applied); b=$(applog $N-app2 | grep -c Applied); say "both running, 100 more orders" "applied by both together $((a+b-20))"; echo "applied by the first $((a-20)), by the second $b"
stop $N-app2; q "create database second" >/dev/null; start $N-app2 5001 "$(group third "Database=second;")"; caught_up third; say "own database" "$(what $N-app2)"
stop $N-app2; q "create schema second" >/dev/null; start $N-app2 5001 "$(group fourth "Search Path=second;")"; caught_up fourth; say "own schema" "$(what $N-app2)"
say "orders in the schema" "$(q 'select count(*) from second.orders')"; stop $N-app2; stop $N-app; clean
