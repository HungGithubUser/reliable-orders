#!/usr/bin/env bash
# Starts the system as the customer has it, with a small normal history. Needs Docker, jq and the .NET 10 SDK.
set -euo pipefail
source "$(dirname "$0")/common.sh"
bash "$here/down.sh"
if [ ! -e /opt/order-worker/Worker.dll ]; then
  sudo mkdir -p /opt/order-worker /opt/old-system; sudo chown "$USER" /opt/order-worker /opt/old-system
  dotnet publish -v q --nologo "$root/src/Worker" -o /opt/order-worker >/dev/null
  dotnet publish -v q --nologo "$root/src/OldSystem" -o /opt/old-system >/dev/null
fi
sudo mkdir -p "$live" /srv/model/answers; sudo chown -R "$USER" "$live" /srv/model

cat > "$live/compose.yaml" <<'Y'
name: orders
services:
  db:
    image: postgres:17-alpine
    environment:
      POSTGRES_PASSWORD: postgres
    healthcheck:
      test: pg_isready -U postgres -h 127.0.0.1
      interval: 1s
      retries: 60
    restart: unless-stopped
  worker:
    image: mcr.microsoft.com/dotnet/aspnet:10.0
    command: dotnet /app/Worker.dll worker
    env_file: worker.env
    volumes:
      - /opt/order-worker:/app:ro
      - ./data:/app/data:ro
      - /srv/model:/model:ro
    depends_on:
      db:
        condition: service_healthy
    restart: unless-stopped
networks:
  default:
    name: orders
    external: true
Y
cat > "$live/worker.env" <<'V'
DATABASE=Host=db;Username=postgres;Password=postgres;Database=postgres
OLD_SYSTEM=http://old-system:5080
MODEL_COMMAND=bash /model/ask-model.sh
V
mkdir -p "$live/data"; cp "$root"/data/*.json "$live/data/"

# The AI: one file per known email, named after the text that the worker sends.
cp "$here/ask-model.sh" /srv/model/
for id in $(jq -r '.[].id' "$here/mail.json"); do
  name=$(jq -r --arg i "$id" '.[] | select(.id == $i) | "Subject: \(.subject)\n\n\(.body)"' "$here/mail.json" | sha256sum | cut -c1-16)
  jq --arg i "$id" '.[] | select(.id == $i) | if .lines then
      {kind: "order", orders: [{lines: [.lines[] | {code: .[0], product_words: .[1], quantity: .[2], quantity_words: .[3], unit: .[4], unit_words: .[5]}]}], other_requests: []}
    else {kind: "other", orders: [], other_requests: []} end' "$here/mail.json" > "/srv/model/answers/$name.json"
done

docker network create orders >/dev/null
# The old system belongs to the customer's IT department, so it is not in compose.yaml.
docker run -d --name erp-legacy -p 127.0.0.1:5080:5080 -v /opt/old-system:/app:ro mcr.microsoft.com/dotnet/aspnet:10.0 dotnet /app/OldSystem.dll http://0.0.0.0:5080 >/dev/null
docker network connect --alias old-system orders erp-legacy
compose up -d --wait >/dev/null
wait_for "the tables" "select to_regclass('orders') is not null"
mail H1 H2 H3 H4 H5
status_is H1 entered; status_is H2 entered; status_is H3 person; status_is H4 person; status_is H5 entered
if getent passwd ops >/dev/null; then sudo chown -R ops "$live"; fi
echo "system is up"
