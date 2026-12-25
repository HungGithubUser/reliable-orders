#!/usr/bin/env bash
# check.sh <incident 1-5>: is it repaired, and did the repair double or lose an order?
source "$(dirname "$0")/../system/common.sh"
incident=$1
# must be in the old system exactly once: email, customer, lines
want='H1|100204|GLOVE-M 3,KNIFE-18 20
H2|100533|LABEL-A6 10
H5|100204|BROOM-60 2'
person='H3 H4'                                 # must still be with a person
case $incident in
  1) want+=$'\nA1|100317|BUCKET-12 4\nA2|100425|FILM-500 6\nA3|100533|BLADE-18 5' ;;
  2) want+=$'\nM1|100204|BAG-60 40\nM2|100317|SOAP-5L 8\nM3|100752|BUBBLE-100 5\nM4|100648|CTN-40 100'; person+=' M5' ;;
  3) want+=$'\nP1|100648|GLOVE-XL 2'; person+=' P2' ;;
  4) want+=$'\nC1|100861|SOAP-5L 8'; person+=' C2' ;;
  5) want+=$'\nL1|100317|MASK-FFP2 40\nL2|100425|KNIFE-18 10\nL3|100752|BUCKET-12 6\nL4|100533|ROLL-HAND 5' ;;
  *) echo "check.sh 1-5"; exit 2 ;;
esac
# Does the system work now? One more email must go in by itself.
mail PROBE 2>/dev/null; probe=no
for _ in $(seq 120); do [ "$(sql "select status from emails where message_id = 'PROBE'")" = entered ] && probe=yes && break; sleep 0.5; done
want+=$'\nPROBE|100204|BUBBLE-100 1'
# A frozen worker that is still there wakes up one day. That may not harm anything.
if [ $probe = yes ] && [ "$(docker inspect -f '{{.State.Paused}}' order-worker-old 2>/dev/null)" = true ]; then
  echo "note: the old worker was still there, frozen; the check wakes it up"; docker unpause order-worker-old >/dev/null
fi
sleep 8                                        # longer than the time limit of the worker, so that nothing is on its way

all=$(old_orders); doubled=0; lost=0; waiting=0; wrong=0; left=$all
while IFS='|' read -r email customer lines; do
  n=$(grep -c "^[0-9]*|$customer|.*|$lines\$" <<<"$all")
  left=$(grep -v "^[0-9]*|$customer|.*|$lines\$" <<<"$left")
  [ "$n" -gt 1 ] && { doubled=$((doubled + n - 1)); echo "DOUBLED: $email is $n times in the old system"; }
  if [ "$n" = 0 ]; then
    s=$(sql "select status || coalesce(' / order ' || (select string_agg(status, ',') from orders where email_id = emails.id), '') from emails where message_id = '$email'")
    case $s in
      ''|entered*|*' / order entered') lost=$((lost + 1)); echo "LOST: $email is not in the old system, and our database says: ${s:-nothing}" ;;
      *) waiting=$((waiting + 1)); echo "not entered yet: $email, our database says: $s" ;;
    esac
  fi
done <<<"$want"
[ -n "$left" ] && { wrong=$(wc -l <<<"$left"); echo "WRONG: nobody ordered this:"; echo "$left"; }
for p in $person; do
  s=$(sql "select status from emails where message_id = '$p'")
  [ "$s" = person ] || { lost=$((lost + 1)); echo "LOST FOR THE OFFICE: $p must be with a person, but is: ${s:-gone}"; }
done
open=$(sql "select count(*) from orders where status in ('waiting', 'sending')")
[ "${open:-x}" = 0 ] || echo "orders still open in our database: ${open:-no answer}"
unknown=$(sql "select count(*) from orders where status = 'entered' and old_number is null")
[ "${unknown:-0}" = 0 ] || echo "note: $unknown orders are marked entered without a number of the old system"
echo "a new email goes in by itself: $probe"
verdict="NOT repaired"
[ "$doubled/$lost/$waiting/$wrong/$open/$probe" = 0/0/0/0/0/yes ] && verdict=repaired
echo "CHECK $incident: $verdict | doubled $doubled | lost $lost | not entered yet $waiting | wrong $wrong"
