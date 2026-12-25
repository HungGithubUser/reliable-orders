#!/usr/bin/env bash
# A forgotten second worker holds the lock and is frozen in the middle of an order. The real worker runs, but waits.
# After this: L2 is saved in the old system and "sending" in our database, L3 and L4 are "new".
set -euo pipefail
source "$(dirname "$0")/../system/common.sh"
compose stop worker
docker run -d --name order-worker-old --network orders --env-file "$live/worker.env" -v /opt/order-worker:/app:ro -v /srv/model:/model:ro \
  mcr.microsoft.com/dotnet/aspnet:10.0 dotnet /app/Worker.dll worker >/dev/null
mail L1; status_is L1 entered                  # 4th request
mail L2                                        # 5th request: saved, no answer
for _ in $(seq 80); do case $(old_orders) in *"|100425|"*"KNIFE-18 10"*) break ;; esac; sleep 0.1; done
docker pause order-worker-old >/dev/null
compose start worker
mail L3 L4
wait_for "L3 and L4 wait" "select count(*) = 2 from emails where status = 'new'"
sleep 3
