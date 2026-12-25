set -e
if [ "$(uname -s)" = Darwin ]; then
  brew install -q postgresql@17 >/dev/null 2>&1 || true
  P=$(brew --prefix postgresql@17)/bin
  echo "$P" >> "$GITHUB_PATH"
  "$P/initdb" -D ~/pgdata -U "$USER" --auth=trust >/dev/null
  "$P/pg_ctl" -D ~/pgdata -o "-p 5432" -l ~/pg.log -w start
  "$P/psql" -h localhost -d postgres -c 'select version()'
else
  docker run -d --name db -e POSTGRES_PASSWORD=example -p 127.0.0.1:5432:5432 postgres:17-alpine
  until docker exec db psql -h 127.0.0.1 -U postgres -c 'select version()' 2>/dev/null; do sleep 1; done
fi
