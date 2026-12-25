#!/usr/bin/env bash
# On GitHub's machine, in lab/: remote.sh <shard> <postgres tag or none>. The same images and build.sh as on the laptop.
set -euo pipefail
i=$1 pg=$2; o=$PWD/out; mkdir -p "$o" nuget b; cp "shards/$i/jobs.json" "$o/"
[ "$pg" = none ] || docker pull -q "postgres:$pg" &
docker run --rm -v "$PWD/nuget:/root/.nuget/packages" -v "$PWD/b:/b" -v "$PWD:/t:ro" -v "$PWD/ro:/ro:ro" -v "$o:/out" mcr.microsoft.com/dotnet/sdk:10.0 sh /t/build.sh
wait
node -e '
  const fs = require("fs"), { buildSql } = require("./sql.js"), d = process.argv[1], blocks = JSON.parse(fs.readFileSync(d + "/sql.json"));
  const res = Object.fromEntries(JSON.parse(fs.readFileSync("out/results.json")).map(x => [x.id, x]));
  fs.writeFileSync("out/run.sql", buildSql(blocks, res, {}, "ro"));' "shards/$i"
: > "$o/sql.txt"
if [ "$pg" != none ]; then
  docker run -d --rm --name snippets-pg -e POSTGRES_PASSWORD=x -v "$o:/out:ro" "postgres:$pg" > /dev/null
  for _ in $(seq 60); do docker exec snippets-pg pg_isready -h 127.0.0.1 -q && break; sleep 1; done
  docker exec snippets-pg psql -h 127.0.0.1 -U postgres -q -X -t -f /out/run.sql > "$o/sql.txt" 2>&1
fi
node -e '
  const fs = require("fs"), r = f => fs.readFileSync("out/" + f, "utf8");
  const z = require("zlib").gzipSync(JSON.stringify({ results: JSON.parse(r("results.json")), runSql: r("run.sql"), sqlText: r("sql.txt") }));
  console.log("SNIP-BEGIN " + require("crypto").createHash("sha256").update(z).digest("hex") + "\n" + z.toString("base64").replace(/.{1,4000}/g, "$&\n") + "SNIP-END");'
