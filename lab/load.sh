# 40 customers, 4 payments each within a few milliseconds, through the real web server (2 processes, 4 threads each).
# One answer in four is lost. After that every customer pays again until the page says thanks (at most 5 times).
cat > "$W/load.rb" <<'RUBY'
require Rails.root.join('spec/support/payment_stand_in.rb')
require 'net/http'
Thread.report_on_exception = false
class PaymentStandIn
  private

  def write_reply(socket, reply)
    @count = @count.to_i + 1
    super_write(socket, reply) unless @lossy && (@count % 4).zero?
  end

  public

  attr_accessor :lossy
end
RUBY
cat >> "$W/load.rb" <<'RUBY'
class Browser
  def initialize; @cookies = {}; end

  def send_request(request)
    request['Cookie'] = @cookies.map { |k, v| "#{k}=#{v}" }.join('; ')
    reply = Net::HTTP.start('127.0.0.1', 3999, read_timeout: 120) { |http| http.request(request) }
    reply.get_fields('set-cookie').to_a.each { |c| k, v = c.split(';').first.split('=', 2); @cookies[k] = v }
    reply
  end

  def post(path, data)
    request = Net::HTTP::Post.new(path)
    request.set_form_data(data)
    send_request(request)
  end
end

ActiveRecord::Base.connection.disable_query_cache!
n = 40
conference = Conference.create!(title: 'Load', short_title: 'load', timezone: 'UTC', start_date: Date.today, end_date: Date.today + 5,
                                start_hour: 9, end_hour: 20)
ticket = Ticket.create!(title: 'Seat', price: 10, price_currency: 'USD', conference: conference)
users = Array.new(n) do |i|
  User.create!(email: "load#{i}@example.com", username: "load#{i}", name: "load#{i}", password: 'changeme', password_confirmation: 'changeme', confirmed_at: Time.now)
end
stripe = PaymentStandIn.new
stripe.delay = 0.1
File.write('config/initializers/zz_stand_in.rb', "Stripe.api_base = '#{stripe.url}'\nStripe.api_key = 'made_up_key'\n")
env = { 'WEB_CONCURRENCY' => '2', 'RAILS_MAX_THREADS' => '4', 'PORT' => '3999', 'STRIPE_PUBLISHABLE_KEY' => 'made_up_key' }
pid = spawn(env, 'bundle', 'exec', 'puma', '-e', 'test', '-w', '2', '-p', '3999', out: '/tmp/puma.log', err: '/tmp/puma.log')
sleep 1 until (TCPSocket.new('127.0.0.1', 3999).close || true rescue false)
browsers = users.map do |user|
  browser = Browser.new
  browser.post('/accounts/sign_in', 'user[login]' => user.username, 'user[password]' => 'changeme')
  browser.post('/conferences/load/ticket_purchases', "tickets[][#{ticket.id}]" => '2')
  browser
end
8.times { browsers.first.dup.send_request(Net::HTTP::Get.new('/conferences/load/payments/new')) }
puts "ready: #{TicketPurchase.unpaid.count} unpaid orders"
stripe.lossy = true
codes = Queue.new
started = Time.now
browsers.each_with_index.flat_map do |browser, i|
  Array.new(4) { |j| Thread.new { sleep j * 0.005; codes << browser.dup.post('/conferences/load/payments', 'stripeToken' => "t#{i}-#{j}", 'stripeEmail' => 'a@example.com').code } }
end.each(&:join)
puts "first round: #{Array.new(codes.size) { codes.pop }.tally}, #{(Time.now - started).round(1)} s"
again = 0
browsers.each_with_index do |browser, i|
  5.times do |j|
    break if TicketPurchase.unpaid.where(user: users[i]).none?
    again += 1
    browser.post('/conferences/load/payments', 'stripeToken' => "again#{i}-#{j}", 'stripeEmail' => 'a@example.com')
  end
end
per_customer = stripe.charges.group_by { |c| c[:description] }.transform_values(&:size)
puts "paid again: #{again} times"
puts "RESULT customers #{n}, charges #{stripe.charges.size}, charged more than once #{per_customer.count { |_, c| c > 1 }}, " \
     "without tickets #{TicketPurchase.unpaid.count}, wrong number of tickets #{users.count { |u| PhysicalTicket.joins(:ticket_purchase).where(ticket_purchases: { user_id: u.id }).count != 2 }}, " \
     "still waiting #{Payment.column_names.include?('charge_request') ? Payment.where.not(charge_request: nil).count : 'n/a'}, requests to the stand-in #{stripe.requests.size}"
puts "deadlocks: #{ActiveRecord::Base.connection.select_value('select deadlocks from pg_stat_database where datname = current_database()')}"
Process.kill('TERM', pid); Process.wait(pid)
puts File.read('/tmp/puma.log').lines.grep(/error|exception/i).first(5)
RUBY
sed -i 's/  def write_reply(socket, reply)/  alias super_write write_reply\n\n  def write_reply(socket, reply)/' "$W/load.rb"
for v in old new; do echo "== load, $v code"; $v; bundle exec rails runner "$W/load.rb" 2>&1 | grep -v DEPRECATION | tail -30; done
echo "== the list of double payments on the old code"
old; bundle exec rails runner "$W/load.rb" 2>&1 | grep RESULT
docker exec -i db psql -U postgres -d osem_test < "$LAB/list-double-payments.sql" > "$W/list.txt"; head -4 "$W/list.txt"; tail -2 "$W/list.txt"
docker exec db psql -U postgres -d osem_test -Atc "select 'saved payments: '||count(*)||', orders: '||(select count(*) from ticket_purchases) from payments where status = 1"
