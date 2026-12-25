#!/usr/bin/env bash
# Starts the system as the customer has it, with a small normal history. Needs Docker, jq, curl and sudo.
# Run it as a user that may use Docker without sudo. It uses /srv/orders, /srv/model, /opt/order-worker and /opt/old-system.
set -euo pipefail
source "$(dirname "$0")/common.sh"
bash "$here/down.sh"
# The two programs are built once, inside a container, so the machine needs no .NET and nothing is written into the clone.
if [ ! -e /opt/order-worker/Worker.dll ] || [ ! -e /opt/old-system/OldSystem.dll ]; then
  echo "building the worker and the old system in Docker (once, a few minutes)"
  sudo mkdir -p /opt/order-worker /opt/old-system
  docker run --rm -v "$root/src":/in/src:ro -v "$root/data":/in/data:ro -v /opt/order-worker:/out/worker -v /opt/old-system:/out/old \
    mcr.microsoft.com/dotnet/sdk:10.0 sh -c "mkdir /build && cd /in && tar -cf - --exclude=bin --exclude=obj src data | tar -xf - -C /build \
      && dotnet publish -v q --nologo /build/src/Worker -o /out/worker && dotnet publish -v q --nologo /build/src/OldSystem -o /out/old"
fi
sudo mkdir -p "$live" /srv/model/answers; sudo chown -R "$(id -un)" "$live" /srv/model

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
