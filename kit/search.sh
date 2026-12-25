# Ten invented secrets and ten harmless look-alikes, written here at run time.
source ${0:A:h}/lib.sh
work search; mkdir p; cd p; mkdir -p config deploy .github/workflows src test certs docs
A=abcdefghij0123456789ABCDEFGHIJ012345
print 'DB_PASSWORD=Winter-2031-example' > .env
print '{ "Main": "Server=db.example.invalid;User Id=shop;Pwd=Winter-2031-example;" }' > appsettings.json
print "amazon:\n  access_key_id: AKIA""EXAMPLE1234567AB\n  secret_access_key: ${A}wxyz" > config/storage.yml
print "Stripe.api_key = \"sk_""live_${A[1,24]}\"" > config/stripe.rb
print "services:\n  web:\n    environment:\n      DATABASE_URL: postgres://shop:Winter2031@db.example.invalid/shop" > docker-compose.yml
print -- "-----BEGIN RSA PRIVATE"" KEY-----\n${A}\n-----END RSA PRIVATE"" KEY-----" > deploy/id_rsa
print "env:\n  GH_PAT: gh""p_${A}" > .github/workflows/ci.yml
print "export const alerts = 'https://hooks.sl""ack.com/services/T00000000/B00000000/${A[1,24]}';" > src/notify.ts
print "const headers = { Authorization: 'Bearer ey""J${A[1,20]}.ey""J${A[1,20]}.${A[1,20]}' };" > test/orders.test.ts
head -c 900 /dev/urandom > certs/client.pfx
bad=(.env appsettings.json config/storage.yml config/stripe.rb docker-compose.yml deploy/id_rsa .github/workflows/ci.yml src/notify.ts test/orders.test.ts certs/client.pfx)
print 'Forgot your password? Use the link on the sign-in page.' > docs/help.md
print 'public Task Save(Order o, CancellationToken token) => store.Save(o, token);' > src/Orders.cs
print '<input type="hidden" name="csrf_token" value="<%= form_token %>">' > src/form.erb
print 'test:\n  password: <%= ENV["DB_PASSWORD"] %>' > config/database.yml
print 'API_KEY=your-key-here' > .env.example
print "{ \"integrity\": \"sha512-${A}${A}==\" }" > package-lock.json
print '9f4015c83ac38e292c5756d1126e7519b311ab9f Fix rounding' > docs/CHANGELOG.md
print "ssh-ed25519 AAAAC3Nza${A} deploy" > deploy/id_ed25519.pub
print "id: 3f2b8c1e-7d44-4a5e-9b1a-0c2d3e4f5a6b" > config/tenant.yml
print "see https://localhost:3000/@team/page" > docs/links.md
good=(docs/help.md src/Orders.cs src/form.erb config/database.yml .env.example package-lock.json docs/CHANGELOG.md deploy/id_ed25519.pub config/tenant.yml docs/links.md)
score() { # name, command
  local out=$(eval "$2" 2>&1) f found=0 alarms=0 miss=() al=()
  for f in $bad; do print -r -- "$out" | grep -qF "./$f" && found=$((found+1)) || miss+=$f; done
  for f in $good; do print -r -- "$out" | grep -qF "./$f" && { alarms=$((alarms+1)); al+=$f; }; done
  print -r -- ""; print -r -- "### $1 \$ $2"
  print -r -- "SCORE|$1|$MACHINE|found $found of 10|missed: $miss|look-alikes shown $alarms of 10: $al"
}
OLDC='LC_ALL=C grep -rnIiE "password" .'
OLD='grep -rnIiE "password|secret|api[_-]?key|token|PRIVATE KEY" .'
NEW='LC_ALL=C grep -rnIiE "passw|_pass|pwd|secret|api[_-]?key|token|PRIVATE KEY|bearer |_live_|gh[opsu]_|hooks\.slack|://[^/ :@]+:[^/ @]+@" .'
FILES='find . -name "*.pfx" -o -name "*.p12" -o -name "*.jks" -o -name "*.keystore"'
run search-old "$OLD >/dev/null"
score old "$OLD"; score new "$NEW"; score new+files "$NEW; $FILES"
print "== extra cases"
work search2; mkdir q; cd q
print 'DB_PASS=Winter-2031-example' > a.env
print '{ "Password": "Winter-2031" }' | iconv -f UTF-8 -t UTF-16 > utf16.json
printf 'caf\351 password=Winter-2031\n' > latin1.txt
git init -q; print 'password=Winter-2031' > old.txt; git add -A; git -c user.name=E -c user.email=e@example.invalid commit -qm one; rm old.txt; git rm -q --cached old.txt; git -c user.name=E -c user.email=e@example.invalid commit -qm two
print "[remote \"origin\"]\n  url = https://x:gh""p_${A}@github.com/example/shop.git" >> .git/config
run extra-old "$OLD"
run extra-new "$NEW"
run extra-lc "$OLDC"
run extra-history 'git log -p --all | grep -aiE "passw" '
