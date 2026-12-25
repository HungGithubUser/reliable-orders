#!/bin/bash
# Runs every file in sql/blocks and prints its hash. Usage: blocks.sh 14|18
cd $(dirname $0); bad=0
for f in sql/blocks/*.sql; do
 e=$(docker exec -i pgkit93e-pg$1 psql -U postgres -d lab_sql -v ON_ERROR_STOP=1 < $f 2>&1 >/dev/null) && r=PASS || { r=FAIL; bad=1; }
 echo "$r block $(sha256sum $f | cut -c1-16) $(head -1 $f | cut -c1-70) $e"
done
[ $bad = 0 ] && echo "RESULT PASS" || echo "RESULT FAIL"; exit $bad
