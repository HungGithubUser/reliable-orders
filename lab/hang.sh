#!/usr/bin/env bash
# hang.sh <pid> <tools dir>: what the process is waiting for
p=$1; export DOTNET_ROLL_FORWARD=Major
echo "== threads"; for t in /proc/$p/task/*; do echo "$(basename $t) $(cat $t/comm) $(sudo cat $t/wchan) $(cut -d' ' -f1 $t/syscall 2>/dev/null)"; done
echo "== sockets"; sudo ss -tnpo | grep "pid=$p," || true
echo "== containers"; docker ps -a --format '{{.ID}} {{.Image}} {{.Status}} {{.Ports}}'
for c in $(docker ps -q --filter ancestor=postgres:17-alpine); do echo "== $c"; docker logs --tail 15 $c 2>&1; docker exec $c psql -U postgres -c "select pid,application_name,state,wait_event_type,wait_event,backend_start,query_start,left(query,80) q from pg_stat_activity where backend_type='client backend'"; done
"$2/dotnet-dump" collect -p $p -o /tmp/hang.dmp --type Full
"$2/dotnet-dump" analyze /tmp/hang.dmp -c "clrthreads" -c "threadpool" -c "clrstack -all" -c "dumpasync --stacks" -c "syncblk" -c exit
