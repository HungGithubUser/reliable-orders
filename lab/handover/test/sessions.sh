#!/usr/bin/env bash
# sessions.sh <a|b>: for each folder sessions/<group>-*: start the system, make the incident, run the saved commands of the reader, check.
# A folder holds "incident.sh" (a comment with the number, 0 for none) and the command files 01.sh, 02.sh ... in the order in which the reader gave them.
cd "$(dirname "$0")/../.."
unset MSBUILDSDKSPATH MSBuildSDKsPath MSBUILD_EXE_PATH MSBuildExtensionsPath MSBuildLoadMicrosoftTargetsReadOnly DOTNET_HOST_PATH
getent passwd ops >/dev/null || sudo useradd -m -G docker ops
sudo chmod 700 "$HOME"                         # the reader works as "ops" and cannot see the code
for dir in sessions/"$1"-*/; do
  [ -d "$dir" ] || continue
  name=$(basename "$dir"); n=$(tr -dc 0-9 < "$dir/incident.sh")
  echo "=== SESSION $name"
  incident=$(ls handover/incidents/"$n"-*.sh 2>/dev/null | grep -v check)
  if bash handover/system/up.sh && { [ "$n" = 0 ] || bash "$incident"; }; then
    for f in "$dir"[0-9]*.sh; do
      [ -e "$f" ] || continue
      echo "=== COMMANDS $(basename "$f")"
      sudo install -m 644 "$f" /tmp/commands.sh
      (cd /srv/orders && sudo -u ops -H timeout -k 5 240 bash -v /tmp/commands.sh </dev/null 2>&1 | head -c 30000; [ "${PIPESTATUS[0]}" = 124 ] && echo "(stopped after 240 seconds)")
      echo
    done
    echo "=== CHECK"
    [ "$n" = 0 ] || bash handover/incidents/check.sh "$n"
  fi
  echo "=== END $name"
done
bash handover/system/down.sh
