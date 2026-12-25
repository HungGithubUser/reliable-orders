# Used by lab-readme.sh and lab-checks.sh: a stranger's machine. Clones the public repo, adds the folder, cuts the README into its command blocks.
lab=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
unset MSBUILDSDKSPATH MSBuildSDKsPath MSBUILD_EXE_PATH MSBuildExtensionsPath MSBuildLoadMicrosoftTargetsReadOnly DOTNET_HOST_PATH
fails=0
ok()   { echo "LAB OK: $*"; }
fail() { echo "LAB FAIL: $*"; fails=$((fails + 1)); }
expect() { if [ "$2" = "$3" ]; then ok "$1: $2"; else fail "$1: got [$2], expected [$3]"; fi; }
# block <n> [stdin file]: types block n of the README, exactly, in the current folder
block() { echo; echo "=== README BLOCK $1"; cat "$blocks/$1.sh"; echo "--- output"; bash "$blocks/$1.sh" < "${2:-/dev/null}"; }
tests57() {
  local out; out=$(dotnet test 2>&1); echo "$out" | tail -4
  if echo "$out" | grep -Eiq '(passed|succeeded): +57\b' && ! echo "$out" | grep -Eiq 'failed: +[1-9]'; then ok "dotnet test in the main folder, $1: 57 passed"; else fail "dotnet test, $1: not 57 passed"; fi
}
status() { expect "git status, $1" "$(git status --short | tr '\n' ' ')" "?? handover/ "; }

# The pages, as they are in the folder
for f in $(jq -r 'keys[]' "$lab/docs.json"); do mkdir -p "$(dirname "$lab/$f")"; jq -j --arg f "$f" '.[$f]' "$lab/docs.json" > "$lab/$f"; done
blocks=$(mktemp -d)
awk -v d="$blocks" '/^```/ { if (inb) inb = 0; else { inb = 1; n++ }; next } inb { print > (d "/" n ".sh") }' "$lab/handover/README.md"
expect "command blocks in the README" "$(ls "$blocks" | wc -l)" 7

work=$(mktemp -d); cd "$work"
block 2                                        # git clone, cd
cd "$work/ai-agent-old-order-system-dotnet" || { fail "no clone"; exit 1; }
expect "commit of the public repo" "$(git rev-parse --short HEAD)" 0861c9d
