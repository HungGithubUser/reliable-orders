# The delivery, followed step by step on a clean machine with only what the message says.
c=$W/client; rm -rf "$c"; git clone -q https://github.com/openSUSE/osem.git "$c"; cd "$c"; git checkout -q $BASE
cp "$W/fix.patch" ../fix.patch
bundle install --jobs 4 --quiet
echo "-- a database made by the old code, with 100000 old payments"
bundle exec rails db:drop db:setup > /dev/null 2>&1
sql() { docker exec db psql -U postgres -d osem_test -c '\timing on' -c "$1"; }
sql "insert into users(email, username, encrypted_password, created_at, updated_at) select 'u'||i||'@example.com', 'u'||i, '', now(), now() from generate_series(1,1000) i"
sql "insert into payments(user_id, conference_id, status, amount, created_at, updated_at) select 1 + i % 1000, 1 + i % 20, 1, 2000, now(), now() from generate_series(1,100000) i"
echo "-- step 1: the test on the old code"
git apply --include='spec/*' ../fix.patch
bundle exec rspec spec/requests/double_charge_spec.rb 2>&1 | short
git checkout -q -f . ; git clean -qfd
bundle exec rails db:drop db:setup > /dev/null 2>&1
sql "insert into payments(user_id, conference_id, status, amount, created_at, updated_at) select 1 + i % 1000, 1 + i % 20, 1, 2000, now(), now() from generate_series(1,100000) i"
echo "-- step 2: the change"
git apply --check ../fix.patch && git apply ../fix.patch; git status --short
time bundle exec rails db:migrate 2>&1 | grep -v DEPREC
echo "-- schema.rb after the migration, compared with the delivered one:"; git diff --no-index <(git show $BASE:db/schema.rb) db/schema.rb | grep -E '^[+-]' | head -40
sql "analyze payments"
sql "explain (analyze, buffers) select * from payments where charge_request is not null and user_id = 5 and conference_id = 6 limit 1"
echo "-- step 3: the test on the new code"
bundle exec rspec spec/requests/double_charge_spec.rb 2>&1 | short
echo "-- the read-only list"
docker exec -i db psql -U postgres -d osem_test < "$LAB/list-double-payments.sql" | tail -3
echo "-- closing a payment by hand (both outcomes), as described in the message"
cat > "$W/close.rb" <<'RUBY'
u = User.create!(email: 'close@example.com', username: 'close', password: 'changeme', password_confirmation: 'changeme', confirmed_at: Time.now)
c = Conference.create!(title: 'Close', short_title: 'close', timezone: 'UTC', start_date: Date.today, end_date: Date.today + 5, start_hour: 9, end_hour: 20)
t = Ticket.create!(title: 'Seat', price: 10, price_currency: 'USD', conference: c)
wait = lambda do
  TicketPurchase.create!(ticket: t, user: u, conference: c, quantity: 2, amount_paid: 10)
  Payment.create!(user: u, conference: c, stripe_customer_token: 'x', stripe_customer_email: u.email).tap(&:prepare_charge)
end
id = wait.call.id
# not charged:
Payment.find(id).update!(status: 'failure', charge_request: nil)
puts "not charged: waiting #{Payment.awaiting_answer.count}, unpaid orders #{u.ticket_purchases.unpaid.count}"
u.ticket_purchases.unpaid.destroy_all
id = wait.call.id
charge = 'ch_from_dashboard'
# charged:
payment = Payment.find(id)
payment.update!(status: 'success', amount: payment.charge_request['amount'], authorization_code: charge, charge_request: nil)
payment.ticket_purchases.unpaid.each { |purchase| purchase.pay(payment) }
puts "charged: waiting #{Payment.awaiting_answer.count}, unpaid orders #{u.ticket_purchases.unpaid.count}, tickets #{PhysicalTicket.count}, amount #{payment.amount}"
RUBY
bundle exec rails runner "$W/close.rb" 2>&1 | grep -v DEPREC | tail -5
echo "-- undo"
bundle exec rails db:rollback 2>&1 | grep -v DEPREC; git apply -R ../fix.patch; git status --short
cd "$W/app"
