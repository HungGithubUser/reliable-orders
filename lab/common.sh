# Writes the project to a new repo, clones it, and gives each command a clean environment.
set -uo pipefail
W=$(mktemp -d); mkdir -p "$W/home" "$W/first"
python3 - project.json "$W/first" <<'PY'
import json, os, sys
for name, text in json.load(open(sys.argv[1], encoding="utf-8")).items():
    path = os.path.join(sys.argv[2], name); os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, "w", encoding="utf-8", newline="").write("\n".join(text))
PY
cat > "$W/clean" <<X
#!/usr/bin/env bash
exec env -i HOME="$W/home" PATH="$PATH" DOTNET_ROOT="${DOTNET_ROOT:-}" USER=stranger LANG=C.UTF-8 DOTNET_CLI_TELEMETRY_OPTOUT=1 "\$@"
X
chmod +x "$W/clean"
(cd "$W/first" && git init -q -b main && git config user.name demo && git config user.email demo@demo.example && git add -A && git commit -q -m demo)
git clone -q "$W/first" "$W/demo"; cd "$W/demo"
say() { echo "[$(date +%H:%M:%S)] $*"; }
# step <seconds> <command as typed>
step() { local limit=$1 t=$SECONDS code=0; shift; say "$(basename "$PWD") \$ $*"; timeout -k 5 "$limit" "$W/clean" bash -c "$*" || code=$?; say "=> exit $code after $((SECONDS - t)) s"; return 0; }
short() { grep -E '^\[|COUNTS|^ *(Passed!|Failed!|Total tests|Passed:|Failed:)|^ +Failed |[NT][0-9]{2}  |error|\.dll|expected' | cut -c1-230; }
clean() { say "git status: $(git -C "$W/demo" status --short | wc -l) changed files"; }
