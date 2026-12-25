#!/bin/bash
# three full rounds on PostgreSQL 14 and 18, each on a new server, one after the other
cd "$(dirname "$0")"; bad=0
for r in 1 2 3; do for v in 14 18; do echo "##### round $r, PostgreSQL $v"; bash run.sh $v 2>&1 || bad=1; done; done
[ $bad = 0 ] && echo "ALL PASS" || echo "SOMETHING FAILED"; exit $bad
