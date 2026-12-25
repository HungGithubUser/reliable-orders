#!/usr/bin/env bash
# Takes one protection out of the code, so that you can see its test fail. Undo it with: git checkout src
#   bash remove-protection.sh                  shows the names
#   bash remove-protection.sh look-first       then: dotnet test
set -euo pipefail
cd "$(dirname "$0")/src/Worker"

# swap <file> <old text> <new text>: the old text must be there exactly once
swap() {
  OLD="$2" NEW="$3" perl -0777 -i -pe 'my $n = () = /\Q$ENV{OLD}\E/g; die "expected this text once, found it $n times: $ENV{OLD}\n" if $n != 1; s/\Q$ENV{OLD}\E/$ENV{NEW}/' "$1"
  echo "changed $1"
}
# drop <file> <text>: removes the one line with this text
drop() {
  [ "$(grep -cF -- "$2" "$1")" = 1 ] || { echo "expected one line with: $2" >&2; exit 1; }
  grep -vF -- "$2" "$1" > "$1.new" && mv "$1.new" "$1"; echo "changed $1"
}

case "${1:-}" in
  # what breaks around the AI (tests/FailureTests.cs)
  unique-email)     swap schema.sql 'message_id   text not null unique' 'message_id   text not null'                     # break 1
                    swap Database.cs ' on conflict (message_id) do nothing' '' ;;
  look-first)       swap Worker.cs 'order.Status == "sending" ?' 'false ?' ;;                                             # breaks 2 and 4
  done-after-reply) swap Worker.cs 'SetStatusAsync(order, "sending")' 'SetStatusAsync(order, "entered")' ;;               # break 3
  one-worker)       swap Worker.cs 'while (!await database.TryBecomeTheOnlyWorkerAsync())' 'while (false)' ;;             # break 5
  model-may-fail)   swap Worker.cs 'catch (ModelFailed problem)' 'catch (ModelFailed problem) when (false)' ;;            # breaks 6, 7 and 8
  time-limit)       drop Model.cs 'limit.CancelAfter(timeLimit);' ;;                                                      # break 7
  strict-ok)        swap OldSystemClient.cs '([0-9]{6})$"' '([0-9]{6})"' ;;                                               # break 9
  same-code)        drop Checks.cs 'cannot tell this product from another one' ;;                                         # break 10
  # refused orders (tests/FailureTests.cs, the last two)
  refuse-together)  swap Worker.cs 'await database.RefuseAsync(' 'await database.SetStatusAsync(order, "refused"); await database.RefuseAsync(' ;;
  all-reasons)      swap Database.cs "concat_ws(' ', reason, \$3::text)" '$3::text' ;;
  # what code checks in the answer of the AI (tests/CheckTests.cs)
  known-product)    swap Checks.cs 'if (product is null) return (null, $"Unknown product: \"{line.ProductWords}\".");' 'product ??= products[0];' ;;
  product-words)    drop Checks.cs 'if (!Contains(text, line.ProductWords))' ;;
  quantity-words)   drop Checks.cs 'if (!Contains(text, line.QuantityWords))' ;;
  quantity-match)   drop Checks.cs 'if (line.Quantity is not > 0' ;;
  unit-words)       drop Checks.cs 'if (product.PerBox > 1' ;;
  whole-box)        drop Checks.cs 'is not a whole number of boxes' ;;
  usual-quantity)   drop Checks.cs 'if (quantity > product.UsualMax)' ;;
  named-choice)     drop Checks.cs 'does not say which one' ;;
  known-measure)    drop Checks.cs 'n.IsMeasure' ;;
  known-sender)     drop Checks.cs 'The sender is not a known customer' ;;
  other-requests)   drop Checks.cs 'if (answer.OtherRequests.Count > 0)' ;;
  plain-order)      drop Checks.cs 'if (answer.Kind != "order")' ;;
  *) grep -oE '^  [a-z-]+\)' ../../remove-protection.sh | tr -d ' )' ;;
esac
