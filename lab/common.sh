# Unpacks the project and starts from a clean environment, so that nothing of the outer build leaks in.
here=$1; W=$(mktemp -d); mkdir -p "$W/home" "$W/first"
python3 -c 'import json,base64,sys; sys.stdout.buffer.write(base64.b64decode(json.load(open(sys.argv[1]))["tgz"]))' "$here/project.json" | tar -xzf - -C "$W/first"
cat > "$W/clean" <<X
#!/usr/bin/env bash
exec env -i HOME="$W/home" PATH="$PATH" DOTNET_ROOT="${DOTNET_ROOT:-}" USER=stranger LANG=C.UTF-8 DOTNET_CLI_TELEMETRY_OPTOUT=1 "\$@"
X
chmod +x "$W/clean"
(cd "$W/first" && git init -q -b main && git config user.name demo && git config user.email demo@demo.example && git add -A && git commit -q -m demo)
git clone -q "$W/first" "$W/order-emails"
say() { echo "[$(date +%H:%M:%S)] $*"; }
# step <seconds> <command as typed>
step() { local limit=$1 t=$SECONDS code=0; shift; say "\$ $*"; timeout -k 5 "$limit" "$W/clean" bash -c "$*" || code=$?; say "=> exit $code after $((SECONDS - t)) s"; return 0; }
