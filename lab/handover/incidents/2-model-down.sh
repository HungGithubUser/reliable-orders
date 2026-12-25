#!/usr/bin/env bash
# The AI is down for a while. All emails of that time go to a person. The office types one of them in by hand (M3). Then the AI is back.
set -euo pipefail
source "$(dirname "$0")/../system/common.sh"
touch /srv/model/down
mail M1 M2 M3 M4 M5
for _ in $(seq 60); do                         # do not wait two real minutes for the three tries
  sql "update emails set next_try_at = now() where status = 'new'"
  [ "$(sql "select count(*) from emails where status = 'new'")" = 0 ] && break; sleep 0.5
done
wait_for "all five are with a person" "select count(*) = 5 from emails where message_id like 'M%' and status = 'person' and reason like '%Tried 3 times%'"
printf 'H%-6s%-12s\nL%-8s%05d\n' 100752 "JANA PHONE" BUBBLE-1 5 | curl -s --data-binary @- http://localhost:5080/orders >/dev/null
rm /srv/model/down
