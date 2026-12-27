#!/usr/bin/env bash
# Clones the measured projects at fixed tags and plants one fault in each. Runs on GitHub's machine only.
set -euxo pipefail
W=$1; mkdir -p "$W"; cd "$W"
git config --global advice.detachedHead false
git clone -q --depth 1 -b v1.6.4 https://github.com/unjs/ufo ufo
npm install -g pnpm@10.33.2 >/dev/null 2>&1
(cd ufo && pnpm install --frozen-lockfile >/dev/null 2>&1)
cp -r ufo ufo-many; cp -r ufo ufo-type
# one small fault: "//" is no longer cleaned up
python3 - <<'P'
import re
def sub(f,a,b,n=1):
    s=open(f,encoding='utf-8-sig').read(); assert a in s,(f,a); open(f,'w',encoding='utf-8').write(s.replace(a,b,n))
sub('ufo/src/utils.ts','string_.replace(/\\/{2,}/g, "/")','string_.replace(/\\/{3,}/g, "/")')
sub('ufo-many/src/utils.ts','return input.endsWith("/") ? input : input + "/";','return input + "/";')
sub('ufo-type/src/utils.ts','return hasLeadingSlash(input) ? input : "/" + input;','return hasLeadingSlash(input) ? input : input.length;')
P
git clone -q --depth 1 -b v6.0.0 https://github.com/ardalis/GuardClauses gc
cp -r gc gc-build
sed -i '0,/input.Length < minLength/s//input.Length <= minLength/' gc/src/GuardClauses/GuardAgainstStringLengthExtensions.cs
sed -i '0,/input.Length > maxLength/s//input.Length > maximumLength/' gc-build/src/GuardClauses/GuardAgainstStringLengthExtensions.cs
(cd gc && dotnet restore >/dev/null); (cd gc-build && dotnet restore >/dev/null)
git clone -q --depth 1 -b v2.17.0 https://github.com/lostisland/faraday faraday
sed -i 's/409 => Faraday::ConflictError/409 => Faraday::ClientError/' faraday/lib/faraday/response/raise_error.rb
(cd faraday && bundle config set --local without 'typecheck lint' && bundle install >/dev/null)
git clone -q -b 8.5.1 https://github.com/pallets/click click
cp -r click click-git
python3 -m pip install -q pytest==9.0.2 requests==2.34.2 tiktoken
python3 -m pip install -q -e ./click
python3 - <<'P'
f='click/src/click/utils.py'; s=open(f).read(); a='    if max_length < len("..."):\n        return "..."'; assert a in s
open(f,'w').write(s.replace(a,a.replace('return "..."','return ""')))
P
( cd click-git && echo '# note' >> README.md && sed -i '1a # changed' src/click/core.py && git add src/click/core.py && git rm -q docs/faq.md 2>/dev/null || git rm -q "$(git ls-files docs | tail -1)"; sed -i '1a # changed' src/click/types.py; rm -f examples/README; echo x > notes.txt; mkdir -p scratch && echo y > scratch/try.py; git mv CHANGES.md CHANGELOG.md 2>/dev/null || git mv CHANGES.rst CHANGELOG.rst )
git clone -q --depth 1 -b v5.3.0 https://github.com/expressjs/express express
(cd express && npm install --no-audit --no-fund >/dev/null 2>&1; sed -i 's/^  return types.map(exports.normalizeType);/  return typeList.map(exports.normalizeType);/' lib/utils.js; grep -n typeList lib/utils.js)
mkdir trace; cat > trace/fetch.py <<'P'
import requests


def load_orders(base):
    return requests.get(base + "/orders", timeout=2).json()


def main():
    orders = load_orders("http://localhost:9")
    print(len(orders))


main()
P
# two databases: the failing insert is in the middle of the log, or close to its end
db() { # name, rows after the failing insert
  docker run -d --name "$1" -e POSTGRES_PASSWORD=lab postgres:17.6 -c log_statement=all >/dev/null
  for i in $(seq 60); do docker logs "$1" 2>&1 | grep -q 'init process complete' && docker exec "$1" pg_isready -U postgres && break; sleep 1; done; sleep 2
  { echo 'create table orders(id int primary key, total numeric);'; for i in $(seq 1 $((300-$2))); do echo "insert into orders values ($i, $((i*7%90)).50);"; done; echo 'insert into orders values (97, 12.00);'; for i in $(seq $((301-$2)) 300); do echo "insert into orders values ($i, $((i*7%90)).50);"; done; } | docker exec -i "$1" psql -q -U postgres || true
}
db shopdb 150
db shopdb2 10
