source ${0:A:h}/lib.sh
cp -R $KIT/../tool ~/w-tool; cd ~/w-tool
if [[ $OSTYPE == darwin* ]]; then
  begin() { node check-tool.mjs > out.txt 2>&1 & PID=$!; }; again() { kill $PID; sleep 1; begin; sleep 2; }; COUNT='node check-tool.mjs count'
else
  begin() { docker compose up > out.txt 2>&1 & PID=$!; }; again() { docker compose restart; sleep 3; }; COUNT='docker compose run --rm tool count'
fi
begin; for i in {1..90}; do grep -q "Ready on http://localhost:8090" out.txt && break; sleep 1; done
run tool-up 'cat out.txt' 6
run tool-curl-1 $'curl -X POST http://localhost:8090/orders -d \'{"product":"P-10","quantity":2}\''
run tool-curl-2 $'curl -X POST http://localhost:8090/orders -d \'{"product":"P-10","quantity":2}\''
run tool-count "$COUNT"
print '{ "target": "", "rules": [ { "on": "POST /orders", "after": "DELETE /orders/*", "fail": "refuse" } ] }' > rules.json
again
run tool-cancel 'curl -s -X POST localhost:8090/orders -d "{}"; curl -s -X DELETE localhost:8090/orders/A-1; curl -s -w " %{http_code}" -X POST localhost:8090/orders -d "{}"'
run tool-count-2 "$COUNT"
print '{ "target": "", "rules": [ { "on": "POST /nothing", "fail": "lost" } ] }' > rules.json
again; curl -s -X POST localhost:8090/orders -d "{}" >/dev/null
run tool-nothing "$COUNT"
run tool-delete-log 'ls -ld log; rm -rf log; ls -d log'
[[ $OSTYPE == darwin* ]] && kill $PID || docker compose down
