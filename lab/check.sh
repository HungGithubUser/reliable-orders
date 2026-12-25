#!/usr/bin/env bash
# Probe: new test situations against the fixes as they were. 10 runs each, no verdict.
set -uo pipefail
variant=$1
cd "$(dirname "$0")/service"
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
echo "VARIANT $variant"; node --version
npm ci --no-audit --no-fund || exit 1
if [ "$variant" != base ]; then patch -p1 < "../fixes/$variant.patch" || exit 1; fi
if [ "$variant" = all ]; then cp ../fixes/all.test.ts test/; fi
npx tsc --noEmit || { echo "TYPES-FAILED"; exit 1; }
echo "TYPES-OK"
RUNS=10 LOG_LEVEL=silent npm test 2>&1 | grep -E "RESULT|^ℹ"
exit 0
