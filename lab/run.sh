H=$PWD; T=~/paid-twice; mkdir -p $T; cd $T; cp -r $H/ex ex; cp -r $H/runs runs
summ(){ grep -E '^. (tests|pass|fail) ' | tr -d '\n' | sed 's/[^a-z0-9 ]//g'; }
cp -r ex/start pay-button; cd pay-button; docker compose run --rm test > ../start.log 2>&1; echo "start rc=$? $(summ < ../start.log)"
NET=$(docker compose ps db --format '{{.Networks}}' | head -1); NM=$T/pay-button/node_modules
one(){ docker run --rm --cpus 1 --network $NET -e DATABASE_URL=postgres://postgres:dev@db:5432/postgres -v $1:/app -v $NM:/app/node_modules -w /app node:24-alpine npm test > $1.log 2>&1; echo "$2 rc=$? $(summ < $1.log) | $(grep -E '^✖ ' $1.log | grep -v 'failing tests' | sort -u | sed 's/ (.*//' | tr '\n' ';')"; }
mk(){ rm -rf $T/$1; cp -r $T/ex/start $T/$1; }
mk fixed; cp $T/ex/fixed/src/* $T/fixed/src/; cp $T/ex/fixed/db/* $T/fixed/db/; cp $T/ex/fix-test/* $T/fixed/test/
for i in 1 2 3 4 5 6 7 8 9 10; do one $T/fixed "fixed"; done
cp -r $T/fixed $T/nolock; sed -i 's/ FOR UPDATE//' $T/nolock/src/payment.ts; for i in 1 2 3 4 5; do one $T/nolock "fixed without FOR UPDATE"; done
for d in $T/runs/A-*/; do d=${d%/}; n=$(basename $d); one $d "$n first"; cp $T/ex/second-test/* $d/test/; one $d "$n second"; done
for d in $H/vn/*/; do n=$(basename $d); mk vn-$n; cp $d/payment.ts $T/vn-$n/src/; cp $T/ex/second-test/* $T/vn-$n/test/; one $T/vn-$n "vietnamese $n second"; done
mk old; cp $H/vn/A-sonnet-1/payment.ts $T/old/src/; cp $T/ex/fix-test/* $T/old/test/; one $T/old "step 4 before the fix"
for d in $T/runs/B-*/; do d=${d%/}; one $d "$(basename $d)"; done
sed -n '/^✖ failing/,$p' $T/runs/A-haiku-1.log | head -14
echo DONE
