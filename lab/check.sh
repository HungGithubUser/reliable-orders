#!/usr/bin/env bash
# check.sh <base|F1..F7|all>: clean install, optional fix, type check, every test 50 times, then the verdict.
set -uo pipefail
variant=$1
cd "$(dirname "$0")/service"
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
echo "VARIANT $variant"; echo "NODE $(node --version)"; uname -sm
echo "LINES"; wc -l src/*.ts schema.sql
npm ci --no-audit --no-fund || exit 1
node -e "import('pg').then(async ({default: pg}) => { const c = new pg.Client(process.env.DATABASE_URL); await c.connect(); console.log('DB', (await c.query('select version()')).rows[0].version); await c.end(); })" || exit 1
npm ls --depth=0
if [ "$variant" != base ]; then patch -p1 < "../fixes/$variant.patch" || exit 1; fi
if [ "$variant" = all ]; then cp ../fixes/all.test.ts test/; fi
npx tsc --noEmit || { echo "TYPES-FAILED"; exit 1; }
echo "TYPES-OK"
RUNS=50 LOG_LEVEL=silent npm test 2>&1 | tee ../test.log
code=${PIPESTATUS[0]}
echo "TEST-EXIT $code"
if [ "$variant" != base ]; then
  patch -R -p1 < "../fixes/$variant.patch" >/dev/null || { echo "UNDO-FAILED"; exit 1; }
  rm -f test/all.test.ts
  find . -name '*.orig' -delete
  if [ -n "$(git status --porcelain .)" ]; then echo "UNDO-NOT-CLEAN"; git status --porcelain .; exit 1; fi
  echo "UNDO-OK"
fi
node ../check.mjs "$variant" "$code" ../test.log
