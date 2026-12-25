#!/usr/bin/env bash
# Removes what up.sh and the incidents started. "down.sh all" also removes the two built programs in /opt.
[ -e /srv/orders/compose.yaml ] && docker compose -f /srv/orders/compose.yaml down -v >/dev/null 2>&1
docker rm -f erp-legacy order-worker-old >/dev/null 2>&1
docker network rm orders >/dev/null 2>&1
sudo rm -rf /srv/orders /srv/model
[ "${1:-}" = all ] && sudo rm -rf /opt/order-worker /opt/old-system
exit 0
