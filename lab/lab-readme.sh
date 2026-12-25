#!/usr/bin/env bash
# A stranger with the README: every command typed exactly, incident 1 from start to verdict. The colleague's part is the saved right repair.
source "$(dirname "$0")/lab-common.sh"
tests57 "clean clone, before the folder is there"
cp -r "$lab/handover" .                        # until the folder is public, it is added here
status "after adding the folder"
block 1 | tee /tmp/hashes
expect "fingerprints" "$(tail -3 /tmp/hashes | cut -c1-8 | tr '\n' ' ')" "4596cc7f 97ba0679 624bb0d2 "
start=$(date +%s)
block 3                                        # useradd, up.sh, incident 1
echo "seconds for the first start and the incident: $(( $(date +%s) - start ))"
expect "the reader cannot list the clone" "$(sudo -u ops ls "$work" 2>/dev/null | wc -l)" 0
# The colleague types the saved right repair in the reader's shell. Here it is one line on that shell's input, because a command of the repair would read the rest of the input.
sudo install -m 644 handover/test/repairs/1-right.sh /tmp/reader.sh; echo "bash -v /tmp/reader.sh </dev/null" > /tmp/typed
block 4 /tmp/typed
block 5 | tee /tmp/check
expect "verdict" "$(tail -1 /tmp/check)" "CHECK 1: repaired | doubled 0 | lost 0 | not entered yet 0 | wrong 0"
status "after the incident and the check"
tests57 "after the incident, with the folder"
status "after dotnet test"
block 6                                        # down.sh all, userdel
docker ps -a
expect "containers left, beside the helper of the repo's own tests" "$(docker ps -a --format "{{.Names}}" | grep -vc "^testcontainers-ryuk")" 0
expect "folders left" "$(ls -d /srv/orders /srv/model /opt/order-worker /opt/old-system 2>/dev/null | wc -l)" 0
expect "user ops left" "$(getent passwd ops | wc -l)" 0
echo "LAB FAILS: $fails"; exit "$fails"
