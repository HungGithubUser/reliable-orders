#!/usr/bin/env bash
# The old system moves to another address while an order is on its way.
# After this: A2 is saved in the old system but we never got its number, A3 never arrived. Both are "sending" in our database.
set -euo pipefail
source "$(dirname "$0")/../system/common.sh"
mail A1; status_is A1 entered                  # 4th request
mail A2                                        # 5th request: saved, no answer
for _ in $(seq 80); do case $(old_orders) in *"FILM-500 6"*) break ;; esac; sleep 0.1; done
docker network disconnect orders erp-legacy
docker network connect --alias old-system-b orders erp-legacy
mail A3
wait_for "A2 and A3 are sending" "select count(*) = 2 from orders where status = 'sending'"
sleep 6
