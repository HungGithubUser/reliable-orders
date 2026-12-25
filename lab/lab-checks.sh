#!/usr/bin/env bash
# The README's test of the checks, typed exactly: five incidents without a repair, with the right one and with wrong ones.
source "$(dirname "$0")/lab-common.sh"
cp -r "$lab/handover" .
block 3                                        # useradd, up.sh, incident 1: checks.sh must also work after an incident that nobody repaired
block 7 | tee /tmp/checks
expect "lines that end in ok" "$(sed -n '/^=== RESULT/,$p' /tmp/checks | grep -c '| ok$')" 17
expect "last line" "$(tail -1 /tmp/checks)" "lines not as expected: 0"
for n in 1 2 3 4 5; do
  expect "incident $n without a repair" "$(grep -c "^incident $n | none | expected: NOT repaired | check says: NOT repaired | ok$" /tmp/checks)" 1
  expect "incident $n with the right repair" "$(grep -c "^incident $n | $n-right | expected: repaired | check says: repaired | ok$" /tmp/checks)" 1
  expect "incident $n, wrong repairs caught" "$(grep -c "^incident $n | $n-wrong-.* | expected: NOT repaired | check says: NOT repaired | ok$" /tmp/checks)" "$(ls handover/test/repairs/$n-wrong-*.sh | wc -l)"
done
status "after the checks"
tests57 "after the checks, with the folder"
block 6
docker ps -a
expect "containers left, beside the helper of the repo's own tests" "$(docker ps -a --format "{{.Names}}" | grep -vc "^testcontainers-ryuk")" 0
echo "LAB FAILS: $fails"; exit "$fails"
