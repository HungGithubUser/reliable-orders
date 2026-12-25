# Used by the scripts of the incidents and the checks. Not for the person who follows the runbook.
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd); root=$(cd "$here/../.." && pwd)
live=/srv/orders
compose() { docker compose -f "$live/compose.yaml" "$@" 2>/dev/null; }
sql() { compose exec -T db psql -U postgres -Atqc "$1" </dev/null; }

# mail H1 H2 ... : these emails arrive, through the "add" command of the worker program itself
mail() {
  jq '[.[] | select(.id as $i | $ARGS.positional | index($i)) | {id, from, subject, body: [.body]}]' --args "$@" < "$here/mail.json" > /srv/model/arriving.json
  docker run --rm --network orders -e DATABASE="Host=db;Username=postgres;Password=postgres;Database=postgres" -v /opt/order-worker:/app:ro -v /srv/model:/model:ro \
    mcr.microsoft.com/dotnet/aspnet:10.0 dotnet /app/Worker.dll add /model/arriving.json
}

# wait_for "what" "sql that gives t" [seconds]
wait_for() {
  for _ in $(seq $(( ${3:-40} * 4 ))); do [ "$(sql "$2")" = t ] && return 0; sleep 0.25; done
  echo "SETUP PROBLEM: not in time: $1"; return 1
}
status_is() { wait_for "$1 is $2" "select status = '$2' from emails where message_id = '$1'"; }

# Orders of the old system, one per line: number|customer|reference|code quantity,code quantity
old_orders() {
  curl -s --max-time 10 http://localhost:5080/orders | awk '
    /^[0-9]/ { if (o) print o; o = $1 "|" $3 "|" $4 "|"; sep = ""; next }
    /^ /     { o = o sep $4 " " $1; sep = "," }
    END      { if (o) print o }'
}
