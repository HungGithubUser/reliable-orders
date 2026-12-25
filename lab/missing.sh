#!/bin/bash
# Messages with a missing or null value, with both serializer options that the page uses.
. "$(dirname "$0")/lib.sh"; up
for o in page web; do
  [ $o = page ] && v= || v=$FIX
  start $N-app 5000 "$v"
  { for c in no-amount null-amount no-order null-order no-type null-type; do event $o-$c placed 10; done
    raw $o-no-amount "{\"type\":\"changed\",\"orderId\":\"$o-no-amount\"}"; raw $o-null-amount "{\"type\":\"changed\",\"orderId\":\"$o-null-amount\",\"amount\":null}"
    raw $o-no-order '{"type":"changed","amount":20}'; raw $o-null-order '{"type":"changed","orderId":null,"amount":20}'
    raw $o-no-type "{\"orderId\":\"$o-no-type\",\"amount\":20}"; raw $o-null-type "{\"type\":null,\"orderId\":\"$o-null-type\",\"amount\":20}"
    raw $o-new "{\"type\":\"placed\",\"orderId\":\"$o-new\"}"
    event $o-good placed 10; event $o-good changed 20; raw $o-good "{\"Type\":\"changed\",\"OrderId\":\"$o-good\",\"Amount\":0}"; event $o-good changed 30.5; } | send; drained
  for c in no-amount null-amount no-order null-order no-type null-type new good; do
    off=$(q "select \"offset\" from dead_letters where key='$o-$c' and failed and resolved_at is null")
    tries=0; [ -n "$off" ] && tries=$(( $(applog $N-app | grep -c "Offset $off failed:") + 1 ))
    say "$o $c" "amount $(q "select amount from orders where id='$o-$c'"), parked $(q "select count(*) from dead_letters where key='$o-$c'"), tries $tries"; done
  q "select key || ': ' || left(replace(error,chr(10),' '),130) from dead_letters where key like '$o-%' order by seq"
  stop $N-app
done; clean
