#!/usr/bin/env bash
# checks.sh [incident ...]: tests the checks themselves. Without a number: all five incidents.
# For each incident: start a fresh system, make the incident, do one of the saved repairs of test/repairs (or nothing), run the check.
#   no repair      must give "NOT repaired"
#   <n>-right.sh   must give "repaired"
#   <n>-wrong-*.sh must give "NOT repaired": a repair that looks sensible, but doubles or loses an order, or enters one that nobody should enter
#   <n>-odd-*.sh   must give "repaired": no order is harmed, but it is not what the runbook says
# The repairs run in /srv/orders, as the user "ops" if that user exists. About one minute for each line of the result.
cd "$(dirname "$0")/../.." || exit 2
[ $# -gt 0 ] || set -- 1 2 3 4 5
result=; bad=0
for n in "$@"; do
  incident=$(ls handover/incidents/"$n"-*.sh 2>/dev/null | grep -v check)
  [ -n "$incident" ] || { echo "no incident $n"; exit 2; }
  for repair in none handover/test/repairs/"$n"-*.sh; do
    name=$(basename "$repair" .sh); want="NOT repaired"
    case $name in *-right|*-odd-*) want=repaired ;; esac
    echo "=== INCIDENT $n, REPAIR $name"
    got="the system did not start"
    if bash handover/system/up.sh && bash "$incident"; then
      if [ "$repair" != none ]; then
        sudo install -m 644 "$repair" /tmp/handover-repair.sh
        if getent passwd ops >/dev/null; then as="sudo -u ops -H"; else as=; fi
        (cd /srv/orders && $as timeout -k 5 240 bash -v /tmp/handover-repair.sh </dev/null 2>&1)
      fi
      out=$(bash handover/incidents/check.sh "$n"); echo "$out"
      got=$(sed -n 's/^CHECK [0-9]: \([^|]*[^| ]\) *|.*/\1/p' <<<"$out")
    fi
    ok=ok; [ "$got" = "$want" ] || { ok="NOT AS EXPECTED"; bad=$((bad + 1)); }
    result+="incident $n | $name | expected: $want | check says: ${got:-nothing} | $ok"$'\n'
  done
done
bash handover/system/down.sh
echo "=== RESULT"; printf %s "$result"
echo "lines not as expected: $bad"
[ "$bad" = 0 ]
