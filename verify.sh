#!/bin/bash
# verify.sh EXPECTED_EXIT command...: runs the check, then looks for leaks and for files outside its folder.
want=$1; shift
stamp=$(mktemp); sleep 1
"$@"; rc=$?
echo "exit $rc, expected $want"; ok=0; [ "$rc" = "$want" ] || ok=1
f=$HOME/mac-mini-check/result.txt
echo "--- result.txt"; cat "$f" || ok=1
serial=$(ioreg -l | awk -F'"' '/IOPlatformSerialNumber/ {print $4; exit}')
for w in "$(id -un)" "$HOME" "$serial" "$(hostname -s)" HungGithubUser; do
  [ -n "$w" ] && grep -qiF -- "$w" "$f" && { echo "LEAK of ${#w} characters"; ok=1; }
done
echo "--- files written outside the folder"
find "$HOME" -newer "$stamp" -type f -not -path "$HOME/mac-mini-check/*" -not -path "$HOME/work/*" -not -path "$HOME/actions-runner/*" -not -path "$HOME/.colima/*" -not -path "$HOME/.lima/*" -not -path "$HOME/Library/*" 2>/dev/null | head -20
echo "--- in Library"; find "$HOME/Library" -newer "$stamp" -type f 2>/dev/null | grep -iE "nuget|dotnet|microsoft|docker|brew|git|testcontainers" | head -20
echo "--- processes left"; ps -axo pid,command | grep -E 'mac-mini-check/|dotnet|caffeinate' | grep -v grep | cut -c1-150 | head
du -sh "$HOME/mac-mini-check"
exit $ok
