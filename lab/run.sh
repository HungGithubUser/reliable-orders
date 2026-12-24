#!/bin/bash
# run.sh <tag> <times> <filter>   (in WSL). Builds once, runs the filter N times in a .NET SDK container, log: <tag>.log here.
# Containers are named d11-*. CPU: 2.5 for the SDK container, 0.75 for each broker (at most 2 at once: 4 in total).
d=$(cd "$(dirname "$0")" && pwd); log="$d/$1.log"
docker run --rm --name "d11-run-$1" --cpus "${CPUS:-2.5}" --network host -e N="${2:-5}" -e FILTER="$3" -e TESTCONTAINERS_RYUK_DISABLED=true \
 -v /var/run/docker.sock:/var/run/docker.sock -v "$d":/repo:ro -v reliable-orders-nuget:/root/.nuget/packages \
 mcr.microsoft.com/dotnet/sdk:10.0 bash -c '
mkdir /src && cp /repo/*.cs /repo/*.csproj /src && cd /src || exit 1
dotnet build -v q --nologo > /tmp/build.txt 2>&1; built=$?
grep -E "error|warn|Elapsed" /tmp/build.txt | sort -u
[ $built -eq 0 ] || { echo "=== BUILD FAILED"; exit 1; }
ok=0
for i in $(seq "$N"); do
  echo "=== run $i $(date -u +%T)"
  dotnet test --no-build --filter "$FILTER" --logger "console;verbosity=detailed" > /tmp/run.txt 2>&1 && ok=$((ok+1))
  grep -vE "^\[testcontainers|^ *at " /tmp/run.txt
done
echo "=== PASSED $ok of $N"
[ "$ok" -eq "$N" ]' > "$log" 2>&1
code=$?
grep -E '=== |^ *(Passed|Failed) |error|RESULT|Assert|Exception|Elapsed' "$log" | cut -c1-1500
exit $code
