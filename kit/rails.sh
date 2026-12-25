source ${0:A:h}/lib.sh
print "mac system ruby:"; /usr/bin/ruby --version; ruby --version; bundle --version
if [[ $OSTYPE == darwin* ]]; then OK=(PGHOST=localhost); else OK=(PGHOST=127.0.0.1 PGUSER=postgres PGPASSWORD=example); fi
work rails; gem install rails --no-document -q >/dev/null; rails --version
rails new shop --database=postgresql --minimal --skip-git -q >/dev/null 2>&1; cd shop
grep -vE '^ *#|^$' config/database.yml | head -20
env $OK bundle exec rails g model booking seat:integer >/dev/null
env $OK RAILS_ENV=test bundle exec rails db:create db:migrate >/dev/null; env $OK RAILS_ENV=test bundle exec rails db:drop >/dev/null 2>&1
rm -f test/fixtures/*.yml
git init -q; git add -A; git commit -qm start
run bundle-frozen 'BUNDLE_FROZEN=true bundle install; git status --short' 5
grep -A8 '^PLATFORMS' Gemfile.lock
run bundle-frozen-linux-lock 'cp -R . ../linux; cd ../linux; ruby -i -pe "BEGIN{\$s=false}; \$s=true if /^PLATFORMS/; \$s=false if /^DEPENDENCIES/; \$_=\"\" if \$s && /^  / && !/x86_64-linux/" Gemfile.lock; grep -q x86_64-linux Gemfile.lock || perl -0pi -e "s/PLATFORMS\n/PLATFORMS\n  x86_64-linux\n/" Gemfile.lock; grep -A3 PLATFORMS Gemfile.lock; BUNDLE_FROZEN=true bundle install' 12
run bundle-frozen-changed 'cp -R . ../changed; cd ../changed; echo "gem \"csv\"" >> Gemfile; BUNDLE_FROZEN=true bundle install' 8
run db-nohost 'RAILS_ENV=test bundle exec rails db:create db:schema:load' 6
env $OK RAILS_ENV=test bundle exec rails db:drop >/dev/null 2>&1
run db-pghost "PGHOST=$( [[ $OSTYPE == darwin* ]] && print localhost || print 127.0.0.1 ) RAILS_ENV=test bundle exec rails db:create db:schema:load" 6
run db-pghost-user "$OK RAILS_ENV=test bundle exec rails db:create db:schema:load; git status --short" 6
body() { cat <<X
require "test_helper"
class SeatTest < ActiveSupport::TestCase
  $1
  test "one seat is booked once" do
    Booking.delete_all
    checked = Queue.new; go = Queue.new; pids = Queue.new
    t = 4.times.map { Thread.new { ActiveRecord::Base.connection_pool.with_connection { |c| pids << c.select_value("select pg_backend_pid()"); free = !Booking.where(seat: 1).exists?; checked << 1; go.pop; Booking.create!(seat: 1) if free } } }
    4.times { checked.pop }; 4.times { go << 1 }
    t.each(&:join)
    puts "transactional=#{self.class.use_transactional_tests} connections=#{Array.new(pids.size) { pids.pop }.uniq.size} bookings=#{Booking.where(seat: 1).count}"
    Booking.delete_all
  end
end
X
}
body 'use_transactional_tests = false' > test/seat_test.rb
run tx-as-printed "for i in 1 2 3; do $OK bundle exec rails test test/seat_test.rb 2>&1 | grep transactional; done"
body 'self.use_transactional_tests = false' > test/seat_test.rb
run tx-self "for i in 1 2 3; do $OK bundle exec rails test test/seat_test.rb 2>&1 | grep transactional; done"
rm test/seat_test.rb
env $OK bundle exec rails g migration AddNoteToBookings note:string >/dev/null
perl -pi -e 's/^  create_table "bookings", force: :cascade/  create_table "bookings",  force: :cascade/' db/schema.rb; git add -A; git commit -qm patch
run schema-rewrite "$OK RAILS_ENV=test bundle exec rails db:migrate; git status --short; git checkout -q db/schema.rb; git status --short | wc -l" 12
print "== stripe"
work stripe; print 'source "https://rubygems.org"\ngem "stripe"' > Gemfile; bundle install --quiet
cat > s.rb <<'X'
require "stripe"; require "socket"; require "json"
hits = 0; s = TCPServer.new("127.0.0.1", 0)
Thread.new { loop { c = s.accept; Thread.new { len = 0; while (l = c.gets) && l != "\r\n"; len = l.split(":")[1].to_i if l =~ /^content-length/i; end; c.read(len); hits += 1; b = { id: "ch_1", object: "charge", amount: 500 }.to_json; c.write "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: #{b.size}\r\nConnection: close\r\n\r\n#{b}"; c.close } } }
base = "http://127.0.0.1:#{s.addr[1]}"; before = Stripe.api_base; key = Stripe.api_key
Stripe.api_base = base; Stripe.api_key = "made-up"; Stripe.max_network_retries = 0
Stripe::Charge.create(amount: 500, currency: "eur", source: "tok_example")
puts "stripe #{Stripe::VERSION} Stripe::Charge reached the stand-in: #{hits}"
begin
  Stripe::StripeClient.new("made-up").v1.charges.create({ amount: 500, currency: "eur", source: "tok_example" })
rescue => e then puts "StripeClient: #{e.class}" end
puts "after StripeClient: #{hits}"
Stripe::StripeClient.new("made-up", base_addresses: { api: base }).v1.charges.create({ amount: 500, currency: "eur", source: "tok_example" })
puts "StripeClient with base_addresses: #{hits}"
Stripe.api_base = before; Stripe.api_key = key; puts "put back: #{Stripe.api_base} #{Stripe.api_key.inspect}"
X
run stripe-base 'bundle exec ruby s.rb'
