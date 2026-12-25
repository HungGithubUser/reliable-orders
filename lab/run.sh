#!/usr/bin/env bash
# One charge per order, also when the answer of the payment company is lost or the customer pays twice.
# App under test: https://github.com/openSUSE/osem (MIT licence), commit below. fix.sh holds the change as a patch.
set -uo pipefail
exec 2>&1
BASE=9f4015c83ac38e292c5756d1126e7519b311ab9f
RUBY=3.4.13
SPEC=spec/requests/double_charge_spec.rb
LAB=$PWD
W=$(mktemp -d)
R=/opt/hostedtoolcache/Ruby/$RUBY/x64
echo "== machine: $(nproc) processors, $(. /etc/os-release; echo "$PRETTY_NAME")"
if [ ! -x $R/bin/ruby ]; then
  sudo mkdir -p /opt/hostedtoolcache/Ruby/$RUBY && sudo chown -R "$USER" /opt/hostedtoolcache/Ruby/$RUBY
  curl -sSfL "https://github.com/ruby/ruby-builder/releases/download/ruby-$RUBY/ruby-$RUBY-ubuntu-24.04-x64.tar.gz" | tar -xz -C /opt/hostedtoolcache/Ruby/$RUBY
fi
export PATH=$R/bin:$PATH OSEM_DB_HOST=localhost RAILS_ENV=test CI=true
ruby -v || exit 1
docker run -d --name db -e POSTGRES_PASSWORD=mysecretpassword -p 5432:5432 postgres:16-alpine > /dev/null || exit 1
until docker exec db pg_isready -h 127.0.0.1 -q; do sleep 1; done
docker exec db psql -U postgres -Atc 'show server_version'
git clone -q https://github.com/openSUSE/osem.git "$W/app" && cd "$W/app" && git checkout -q $BASE || exit 1
bash "$LAB/fix.sh" > "$W/fix.patch"; sha256sum < "$W/fix.patch"
export BUNDLE_FROZEN=true BUNDLE_PATH=$W/gems
bundle install --jobs 4 --quiet || exit 1
git status --short

db() { bundle exec rake db:drop db:setup > "$W/db.log" || { tail -30 "$W/db.log"; exit 1; }; }
old() { git checkout -q -f $BASE; git clean -qfd; git apply --include='spec/*' "$W/fix.patch"; db; }   # old code, new test
new() { git checkout -q -f $BASE; git clean -qfd; git apply "$W/fix.patch"; db; }
short() { grep -E '^ +(expected|got|actual)|^rspec |examples?,|Finished|error|Error' | sed 's/^ *//'; }
ten() { # label, prefix command, example
  local bad=0
  for i in $(seq 10); do
    out=$($2 bundle exec rspec $SPEC -e "$3" 2>&1); code=$?
    [ $code = 0 ] || bad=$((bad+1))
    echo "$1 run $i: exit $code; $(echo "$out" | grep -E '^ *got: |examples?,' | sort | uniq -c | tr -s ' ' | tr '\n' ' ')"
  done
  echo "RESULT $1 | $3 | failed $bad of 10"
}
suite() {
  for s in models features controllers ability leftovers; do
    start=$(date +%s); bundle exec rake "spec:$s" > "$W/$s.log" 2>&1
    echo "SUITE $1 $s: $(grep -E '^[0-9]+ examples' "$W/$s.log" | tail -1), $(( $(date +%s) - start )) s"; grep -E '^rspec ' "$W/$s.log"
  done
}

for PHASE in $(echo "${FILTER:-check}" | tr + " "); do echo "=== $PHASE"
case "$PHASE" in
check)
  new; bundle exec rubocop | tail -40; bundle exec rspec $SPEC --format documentation | tail -120
  echo "== old code"; old; bundle exec rspec $SPEC --format documentation | short ;;
proof)
  for cores in 0-3 0,1; do
    for v in old new; do $v; for e in 'charges once if the customer pays again' 'charges once, and both pages say thanks'; do ten "$v, processors $cores" "taskset -c $cores" "$e"; done; done
  done ;;
control) # what the test says when a part of the change is missing, or when the payment company ignores the key
  part() { echo "== without: $1"; new; sed -i "$2" "$3"; git diff --quiet || true; bundle exec rspec $SPEC | grep -E '^rspec |examples?,'; }
  part 'keys honoured by the stand-in' 's/if key \&\& @results.key?(key)/if false/' spec/support/payment_stand_in.rb
  part 'key sent' 's/{ idempotency_key: idempotency_key }/{}/' app/models/payment.rb
  part 'lock while waiting for the answer' 's/with_lock { send_charge if awaiting_answer? }/send_charge if awaiting_answer?/' app/models/payment.rb
  part 'lock when starting a payment' 's/payment = user.with_lock do/payment = transaction do/' app/models/payment.rb
  part 'check when choosing tickets again' 's/next true if .*/next true if false/' app/controllers/ticket_purchases_controller.rb
  part 'time limit' 's/RESEND_LIMIT = 23.hours/RESEND_LIMIT = 23.years/' app/models/payment.rb ;;
suite-old) git checkout -q -f $BASE; db; bundle exec rake webdrivers:chromedriver:update; suite old ;;
suite-new) new; bundle exec rake webdrivers:chromedriver:update; suite new; bundle exec rubocop | tail -5; bundle exec haml-lint app/views | tail -3 ;;
*) . "$LAB/$PHASE.sh" ;;
esac
done
exit 0
