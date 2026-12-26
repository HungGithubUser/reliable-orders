#!/bin/bash
SRC=$PWD/lab
RUNS=$PWD/lab/runs
T=~/ws-ai; rm -rf $T; mkdir -p $T; cd $T
cp -r $SRC/start $SRC/end $SRC/buoc-2 $SRC/buoc-4a $SRC/buoc-4b $SRC/rec .
summ(){ grep -E '^. (tests|pass|fail) ' | tr -d '\n' | sed 's/[^a-z0-9 ]//g'; }
docker system prune -af >/dev/null; docker version --format "{{.Server.Version}}"; docker images -q | wc -l; echo "== start through compose, clean images"; date +%s
cd start; docker compose run --rm test > ../start.log 2>&1; echo rc=$?; summ < ../start.log; echo; grep -m3 -E "^✖" ../start.log
date +%s; time (cd . && docker compose run --rm test >/dev/null 2>&1)
NET=$(docker compose ps db --format '{{.Networks}}' | head -1); NM=$T/start/node_modules
one(){ # dir label
 docker run --rm --cpus 1 --network $NET -e DATABASE_URL=postgres://postgres:dev@db:5432/postgres -v $1:/app -v $NM:/app/node_modules -w /app node:24-alpine npm test > $1.log 2>&1; echo "$2 rc=$? $(summ < $1.log) | $(grep -E '^✖ ' $1.log | grep -v 'failing tests' | sort -u | sed 's/ (.*//' | tr '\n' ';')"; }
mk(){ rm -rf $T/x-$1; cp -r $T/start $T/x-$1; rm -rf $T/x-$1/node_modules; }
echo "== start + step 2"; mk s2; cp $T/buoc-2/test/* $T/x-s2/test/; one $T/x-s2 s2
echo "== end"; rm -rf $T/end/node_modules; one $T/end end
echo "== recorded files"; mk rec; cp $T/buoc-2/test/* $T/buoc-4a/test/* $T/x-rec/test/; cp $T/rec/buoc-3-payment.ts $T/x-rec/src/payment.ts; one $T/x-rec rec3
cp $T/buoc-4b/test/* $T/x-rec/test/; cp $T/rec/buoc-4b/payment.ts $T/x-rec/src/; cp $T/rec/buoc-4b/schema.sql $T/x-rec/db/; one $T/x-rec rec4b
echo "== A"; for d in $RUNS/A-*/ $RUNS/A2-*/; do n=$(basename $d); cp -r $d $T/$n; one $T/$n "$n step3"; cp $T/buoc-4a/test/* $T/$n/test/; one $T/$n "$n step4a"; done
echo "== B"; for d in $RUNS/B-*/; do n=$(basename $d); cp -r $d $T/$n; one $T/$n $n; done
echo "== C own tests, then step 4b tests"; for d in $RUNS/C-*/; do n=$(basename $d); cp -r $d $T/$n; one $T/$n "$n own"; cp $T/buoc-4b/test/* $T/$n/test/; one $T/$n "$n 4b"; done
echo "== stability of end x10"; for i in $(seq 10); do one $T/end end; done | sort | uniq -c
cd $T/start; docker compose down -v 2>&1 | tail -1
echo DONE
