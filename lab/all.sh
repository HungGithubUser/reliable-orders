#!/bin/bash
# three full runs on both PostgreSQL versions, one after the other
cd $(dirname $0)
for v in 14 18; do for r in 1 2 3; do
 ./limits.sh $v > results/limits-pg$v-run$r.txt 2>&1
 ./run.sh dotnet $v > results/dotnet-pg$v-run$r.txt 2>&1
 ./run.sh rails $v 2>&1 | grep -vE '^\s+from ' > results/rails-pg$v-run$r.txt
done; done
