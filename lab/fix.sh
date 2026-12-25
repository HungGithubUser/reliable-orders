# Prints the patch. Based on https://github.com/openSUSE/osem, MIT licence, Copyright (c) 2013 Matt Barringer and contributors.
cat <<'END_OF_PATCH'
diff --git a/app/controllers/payments_controller.rb b/app/controllers/payments_controller.rb
index 5dae6d1..55d5c92 100644
--- a/app/controllers/payments_controller.rb
+++ b/app/controllers/payments_controller.rb
@@ -11,6 +11,13 @@ class PaymentsController < ApplicationController
   end
 
   def new
+    waiting = current_user.payments.awaiting_answer.find_by(conference: @conference)
+    if waiting
+      return redirect_to_tickets if waiting.settle.success?
+
+      flash.now[:error] = waiting.errors.full_messages.to_sentence
+    end
+
     @total_amount_to_pay = Ticket.total_price(@conference, current_user, paid: false)
     if @total_amount_to_pay.zero?
       raise CanCan::AccessDenied.new('Nothing to pay for!', :new, Payment)
@@ -20,16 +27,16 @@ class PaymentsController < ApplicationController
   end
 
   def create
-    @payment = Payment.new payment_params
+    @payment = Payment.charge(user: current_user, conference: @conference,
+                              token: params[:stripeToken], email: params[:stripeEmail])
 
-    if @payment.purchase && @payment.save
-      update_purchased_ticket_purchases
-      redirect_to conference_physical_tickets_path,
-                  notice: 'Thanks! Your ticket is booked successfully.'
+    if @payment.nil? || @payment.success?
+      redirect_to_tickets
     else
       @total_amount_to_pay = Ticket.total_price(@conference, current_user, paid: false)
       @unpaid_ticket_purchases = current_user.ticket_purchases.unpaid.by_conference(@conference)
-      flash.now[:error] = @payment.errors.full_messages.to_sentence + ' Please try again with correct credentials.'
+      flash.now[:error] = @payment.errors.full_messages.to_sentence
+      flash.now[:error] += ' Please try again with correct credentials.' if @payment.failure?
       render :new
     end
   end
@@ -43,9 +50,8 @@ class PaymentsController < ApplicationController
                  user: current_user, conference: @conference)
   end
 
-  def update_purchased_ticket_purchases
-    current_user.ticket_purchases.by_conference(@conference).unpaid.each do |ticket_purchase|
-      ticket_purchase.pay(@payment)
-    end
+  def redirect_to_tickets
+    redirect_to conference_physical_tickets_path,
+                notice: 'Thanks! Your ticket is booked successfully.'
   end
 end
diff --git a/app/controllers/ticket_purchases_controller.rb b/app/controllers/ticket_purchases_controller.rb
index b5e957c..b0f3028 100644
--- a/app/controllers/ticket_purchases_controller.rb
+++ b/app/controllers/ticket_purchases_controller.rb
@@ -7,8 +7,17 @@ class TicketPurchasesController < ApplicationController
   authorize_resource
 
   def create
-    current_user.ticket_purchases.by_conference(@conference).unpaid.destroy_all
-    message = TicketPurchase.purchase(@conference, current_user, params[:tickets].try(:first))
+    message = nil
+    # The same lock as in Payment.charge: these tickets may be part of a payment that has no answer yet.
+    payment_waiting = current_user.with_lock do
+      next true if current_user.payments.awaiting_answer.exists?(conference: @conference)
+
+      current_user.ticket_purchases.by_conference(@conference).unpaid.destroy_all
+      message = TicketPurchase.purchase(@conference, current_user, params[:tickets].try(:first))
+      false
+    end
+    return redirect_to(new_conference_payment_path) if payment_waiting
+
     if message.blank?
       if current_user.ticket_purchases.by_conference(@conference).unpaid.any?
         redirect_to new_conference_payment_path,
diff --git a/app/models/payment.rb b/app/models/payment.rb
index 4d28887..6fc85c8 100644
--- a/app/models/payment.rb
+++ b/app/models/payment.rb
@@ -1,6 +1,10 @@
 # frozen_string_literal: true
 
 class Payment < ApplicationRecord
+  # Stripe can forget an idempotency key after 24 hours. After that, sending
+  # the same request again would be a new charge.
+  RESEND_LIMIT = 23.hours
+
   has_many :ticket_purchases
   belongs_to :user
   belongs_to :conference
@@ -18,26 +22,88 @@ class Payment < ApplicationRecord
     failure: 2
   }
 
+  # The charge was sent, or was about to be, and we do not know the result.
+  scope :awaiting_answer, -> { where.not(charge_request: nil) }
+
+  # Pays everything the user still has to pay for this conference, once. An
+  # earlier payment without an answer is settled first. Returns nil if there is
+  # nothing left to pay.
+  def self.charge(user:, conference:, token:, email:)
+    loop do
+      started = nil
+      payment = user.with_lock do
+        awaiting_answer.find_by(user: user, conference: conference) ||
+          (started = start(user: user, conference: conference, stripe_customer_token: token, stripe_customer_email: email))
+      end
+      payment&.settle
+      return payment if payment.nil? || started || !payment.failure?
+    end
+  end
+
+  def self.start(attributes)
+    payment = new(attributes)
+    return unless payment.amount_to_pay.positive?
+
+    payment.save!
+    payment.prepare_charge
+    payment
+  end
+  private_class_method :start
+
   def amount_to_pay
     Ticket.total_price(conference, user, paid: false).cents
   end
 
-  def purchase
-    gateway_response = Stripe::Charge.create source:        stripe_customer_token,
-                                             receipt_email: stripe_customer_email,
-                                             description:   "ticket purchases(#{user.username})",
-                                             amount:        amount_to_pay,
-                                             currency:      conference.tickets.first.price_currency
+  def awaiting_answer?
+    !charge_request.nil?
+  end
 
-    self.amount = gateway_response[:amount]
-    self.last4 = gateway_response[:source][:last4]
-    self.authorization_code = gateway_response[:id]
-    self.status = 'success'
-    true
+  def purchase # rubocop:disable Naming/PredicateMethod
+    prepare_charge unless success? || awaiting_answer?
+    settle.success?
+  end
 
-  rescue Stripe::StripeError => error
+  # Saves the exact request before it is sent, so that it can be repeated.
+  def prepare_charge
+    update!(status:          'unpaid',
+            idempotency_key: SecureRandom.uuid,
+            charge_request:  { source:        stripe_customer_token,
+                               receipt_email: stripe_customer_email,
+                               description:   "ticket purchases(#{user.username})",
+                               amount:        amount_to_pay,
+                               currency:      conference.tickets.first.price_currency,
+                               metadata:      { payment_id: id } })
+    user.ticket_purchases.by_conference(conference).unpaid.update_all(payment_id: id)
+  end
+
+  # Sends the saved request, or sends it again: with the same idempotency key
+  # Stripe answers with the first result instead of charging again. The lock
+  # makes a second click wait for the answer to the first one.
+  def settle
+    with_lock { send_charge if awaiting_answer? }
+    self
+  end
+
+  private
+
+  def send_charge
+    if updated_at < RESEND_LIMIT.ago
+      errors.add(:base, 'We could not find out whether your last payment went through. ' \
+                        'Please contact the organizers before you pay again.')
+      return
+    end
+
+    response = Stripe::Charge.create(charge_request.deep_symbolize_keys, { idempotency_key: idempotency_key })
+    update!(amount: response[:amount], last4: response[:source][:last4], authorization_code: response[:id],
+            status: 'success', charge_request: nil)
+    ticket_purchases.unpaid.each { |ticket_purchase| ticket_purchase.pay(self) }
+  rescue Stripe::CardError, Stripe::InvalidRequestError => error
+    # Stripe refused: nothing was charged.
+    update!(status: 'failure', charge_request: nil)
     errors.add(:base, error.message)
-    self.status = 'failure'
-    false
+  rescue Stripe::StripeError => error
+    logger.error("Payment #{id}: no answer from Stripe: #{error.class}: #{error.message}")
+    errors.add(:base, 'We did not get an answer about your payment, so we do not know yet whether it went through. ' \
+                      'Please try again in a minute. You will not be charged twice.')
   end
 end
diff --git a/db/migrate/20261225090000_add_charge_request_to_payments.rb b/db/migrate/20261225090000_add_charge_request_to_payments.rb
new file mode 100644
index 0000000..be92cce
--- /dev/null
+++ b/db/migrate/20261225090000_add_charge_request_to_payments.rb
@@ -0,0 +1,8 @@
+# frozen_string_literal: true
+
+class AddChargeRequestToPayments < ActiveRecord::Migration[7.0]
+  def change
+    add_column :payments, :idempotency_key, :string
+    add_column :payments, :charge_request, :json
+  end
+end
diff --git a/db/schema.rb b/db/schema.rb
index 298e77a..56e437f 100644
--- a/db/schema.rb
+++ b/db/schema.rb
@@ -10,7 +10,7 @@
 #
 # It's strongly recommended that you check this file into your version control system.
 
-ActiveRecord::Schema[7.0].define(version: 2024_11_21_114727) do
+ActiveRecord::Schema[7.0].define(version: 2026_12_25_090000) do
   # These are extensions that must be enabled in order to support this database
   enable_extension "plpgsql"
 
@@ -295,6 +295,8 @@ ActiveRecord::Schema[7.0].define(version: 2024_11_21_114727) do
     t.integer "conference_id", null: false
     t.datetime "created_at", null: false
     t.datetime "updated_at", null: false
+    t.string "idempotency_key"
+    t.json "charge_request"
   end
 
   create_table "physical_tickets", force: :cascade do |t|
diff --git a/spec/requests/double_charge_spec.rb b/spec/requests/double_charge_spec.rb
new file mode 100644
index 0000000..cd452d4
--- /dev/null
+++ b/spec/requests/double_charge_spec.rb
@@ -0,0 +1,219 @@
+# frozen_string_literal: true
+
+require 'spec_helper'
+
+# Counts charges at a stand-in for Stripe (spec/support/payment_stand_in.rb),
+# over real HTTP and with a real, committed database.
+describe 'Paying for tickets' do
+  include Warden::Test::Helpers
+
+  # Two requests at once need two database connections.
+  self.use_transactional_tests = false
+
+  let(:stripe) { PaymentStandIn.new }
+  let(:conference) { create(:conference) }
+  let!(:ticket) { create(:ticket, price: 10, price_currency: 'USD', conference: conference) }
+  let(:user) { create(:user) }
+
+  around do |example|
+    before = [Stripe.api_base, Stripe.api_key]
+    Stripe.api_base = stripe.url
+    Stripe.api_key = 'made_up_key'
+    example.run
+    Stripe.api_base, Stripe.api_key = before
+    stripe.stop
+  end
+
+  before do
+    allow(ENV).to receive(:fetch).and_call_original
+    allow(ENV).to receive(:fetch).with('STRIPE_PUBLISHABLE_KEY').and_return('made_up_key')
+  end
+
+  after do
+    Warden.test_reset!
+    DatabaseCleaner.clean_with(:truncation)
+    Rails.application.load_seed
+  end
+
+  def browser_for(customer)
+    login_as(customer, scope: :user)
+    open_session { |browser| browser.get(conference_tickets_path(conference.short_title)) }
+  end
+
+  def choose_tickets(browser, quantity)
+    browser.post(conference_ticket_purchases_path(conference.short_title), params: { tickets: [{ ticket.id.to_s => quantity.to_s }] })
+  end
+
+  def pay(browser, token)
+    browser.post(conference_payments_path(conference.short_title), params: { stripeToken: token, stripeEmail: 'guest@example.com' })
+    browser
+  end
+
+  def at_the_same_moment(*actions)
+    ready = Queue.new
+    go = Queue.new
+    threads = actions.map do |action|
+      Thread.new do
+        ready << true
+        go.pop
+        action.call
+      end
+    end
+    actions.each { ready.pop }
+    actions.size.times { go << true }
+    threads.each(&:join)
+  end
+
+  def tickets_of(customer)
+    PhysicalTicket.joins(:ticket_purchase).where(ticket_purchases: { user_id: customer.id }).count
+  end
+
+  def expect_one_charge(amount: 2000, tickets: 2)
+    expect(stripe.charges.pluck(:amount)).to eq([amount])
+    expect(tickets_of(user)).to eq(tickets)
+    expect(user.ticket_purchases.unpaid.count).to eq(0)
+    expect(Payment.success.pluck(:authorization_code)).to eq(['ch_1'])
+  end
+
+  context 'when the answer from Stripe is lost' do
+    let(:browser) { browser_for(user) }
+
+    before do
+      choose_tickets(browser, 2)
+      stripe.answer = :lose
+      pay(browser, 'first_token')
+      stripe.answer = :send
+    end
+
+    it 'charges once if the customer pays again' do
+      pay(browser, 'second_token')
+      expect_one_charge
+    end
+
+    it 'charges once if the customer reloads the page' do
+      pay(browser, 'first_token')
+      expect_one_charge
+    end
+
+    it 'charges once if the customer chooses the tickets again' do
+      choose_tickets(browser, 2)
+      pay(browser, 'second_token')
+      expect_one_charge
+    end
+
+    it 'gives the tickets if the customer only opens the payment page again' do
+      browser.get(new_conference_payment_path(conference.short_title))
+      expect_one_charge
+    end
+
+    it 'does not say that the card was wrong' do
+      stripe.answer = :lose
+      pay(browser, 'second_token')
+      page = CGI.unescapeHTML(browser.response.body)
+      expect(page).to include('You will not be charged twice.')
+      expect(page).not_to include('correct credentials')
+    end
+
+    it 'does not charge again after a day, when Stripe may have forgotten the first charge' do
+      stripe.forget_keys
+      Timecop.travel(1.day.from_now) { pay(browser_for(user), 'second_token') }
+      expect(stripe.charges.size).to eq(1)
+    end
+  end
+
+  it 'charges once if the site fails right after the charge' do
+    browser = browser_for(user)
+    choose_tickets(browser, 2)
+    allow(Mailbot).to receive(:ticket_confirmation_mail).and_raise('the site fails')
+    expect { pay(browser, 'first_token') }.to raise_error('the site fails')
+    allow(Mailbot).to receive(:ticket_confirmation_mail).and_call_original
+    pay(browser, 'second_token')
+    expect_one_charge
+  end
+
+  it 'charges once if the first request never reached Stripe' do
+    browser = browser_for(user)
+    choose_tickets(browser, 2)
+    stripe.answer = :never_arrives
+    pay(browser, 'first_token')
+    stripe.answer = :send
+    pay(browser, 'second_token')
+    expect_one_charge
+  end
+
+  context 'when the customer pays twice at the same moment' do
+    let(:browsers) { [browser_for(user), browser_for(user)] }
+
+    before do
+      choose_tickets(browsers.first, 2)
+      stripe.delay = 1
+    end
+
+    it 'charges once, and both pages say thanks' do
+      at_the_same_moment(-> { pay(browsers[0], 'first_token') }, -> { pay(browsers[1], 'second_token') })
+      expect_one_charge
+      expect(browsers.map { |browser| browser.flash[:notice] }).to all(include('Thanks!'))
+    end
+
+    it 'charges once if one of the two cards is declined' do
+      at_the_same_moment(-> { pay(browsers[0], 'declined_token') }, -> { pay(browsers[1], 'second_token') })
+      expect_one_charge
+    end
+  end
+
+  it 'charges once if a declined card is followed by a good one' do
+    browser = browser_for(user)
+    choose_tickets(browser, 2)
+    pay(browser, 'declined_token')
+    expect(browser.response.body).to include('Your card was declined. Please try again with correct credentials.')
+    pay(browser, 'second_token')
+    expect_one_charge
+  end
+
+  it 'charges again for tickets that are bought later' do
+    browser = browser_for(user)
+    choose_tickets(browser, 2)
+    pay(browser, 'first_token')
+    choose_tickets(browser, 1)
+    pay(browser, 'second_token')
+    expect(stripe.charges.pluck(:amount)).to eq([2000, 1000])
+    expect(tickets_of(user)).to eq(3)
+  end
+
+  it 'charges two customers who pay at the same moment' do
+    other = create(:user)
+    browsers = [user, other].map { |customer| browser_for(customer).tap { |browser| choose_tickets(browser, 2) } }
+    stripe.delay = 1
+    at_the_same_moment(-> { pay(browsers[0], 'first_token') }, -> { pay(browsers[1], 'second_token') })
+    expect(stripe.charges.pluck(:amount)).to eq([2000, 2000])
+    expect([tickets_of(user), tickets_of(other)]).to eq([2, 2])
+  end
+
+  describe 'the stand-in' do
+    def charge(token, key = nil)
+      Stripe::Charge.create({ source: token, amount: 500, currency: 'USD' }, { idempotency_key: key }.compact)
+    end
+
+    it 'charges every request without a key' do
+      charge('a')
+      charge('b')
+      expect(stripe.charges.size).to eq(2)
+    end
+
+    it 'repeats the first result for the same key, and refuses other parameters' do
+      first = charge('a', 'key')
+      expect(charge('a', 'key').id).to eq(first.id)
+      expect { charge('b', 'key') }.to raise_error(Stripe::IdempotencyError)
+      expect(stripe.charges.size).to eq(1)
+    end
+
+    it 'answers 409 while the first request with that key is still running' do
+      stripe.delay = 1
+      first = Thread.new { charge('a', 'key') }
+      sleep 0.3
+      expect { charge('a', 'key') }.to raise_error(Stripe::StripeError) { |error| expect(error.http_status).to eq(409) }
+      first.join
+      expect(stripe.charges.size).to eq(1)
+    end
+  end
+end
diff --git a/spec/support/payment_stand_in.rb b/spec/support/payment_stand_in.rb
new file mode 100644
index 0000000..56176bf
--- /dev/null
+++ b/spec/support/payment_stand_in.rb
@@ -0,0 +1,120 @@
+# frozen_string_literal: true
+
+require 'json'
+require 'socket'
+require 'rack/utils'
+
+# A small stand-in for Stripe, on this computer only. It keeps every charge it
+# makes, so a test can count what the customer really paid. It follows these
+# documented rules (API v1):
+#   https://docs.stripe.com/api/idempotent_requests
+#   https://docs.stripe.com/error-low-level
+#   https://docs.stripe.com/api/tokens
+#   https://docs.stripe.com/currencies#minimum-and-maximum-charge-amounts
+# - same key, same parameters: the first result again, nothing charged
+# - same key, other parameters: 400 idempotency_error
+# - same key while the first request is still running: 409
+# - no key: every request is a new charge
+# - a card token works once
+# - no charge below 50 cents
+# It is not Stripe: it knows only POST /v1/charges.
+class PaymentStandIn
+  Reply = Struct.new(:status, :body)
+
+  attr_reader :charges, :requests
+  attr_accessor :delay, :answer
+
+  def initialize
+    @server = TCPServer.new('127.0.0.1', 0)
+    @lock = Mutex.new
+    @results = {}
+    @used_tokens = []
+    @charges = []
+    @requests = []
+    @delay = 0
+    @answer = :send # :send, :lose (charge, then hang up) or :never_arrives (hang up before charging)
+    @thread = Thread.new { loop { serve(@server.accept) } }
+  end
+
+  def url
+    "http://127.0.0.1:#{@server.addr[1]}"
+  end
+
+  def stop
+    @thread.kill
+    @server.close
+  end
+
+  # What Stripe may do once a key is 24 hours old.
+  def forget_keys
+    @lock.synchronize { @results.clear }
+  end
+
+  private
+
+  def serve(socket)
+    Thread.new do
+      params, key = read_request(socket)
+      answer = @answer
+      next if answer == :never_arrives
+
+      reply = handle(params, key)
+      write_reply(socket, reply) unless answer == :lose
+    ensure
+      socket.close
+    end
+  end
+
+  def read_request(socket)
+    socket.gets
+    headers = {}
+    while (line = socket.gets.to_s.chomp) != ''
+      name, value = line.split(': ', 2)
+      headers[name.downcase] = value
+    end
+    params = Rack::Utils.parse_nested_query(socket.read(headers['content-length'].to_i))
+    [params, headers['idempotency-key']]
+  end
+
+  def handle(params, key)
+    @lock.synchronize do
+      @requests << { key: key, params: params }
+      if key && @results.key?(key)
+        first_params, first_reply = @results[key]
+        return error(400, 'idempotency_error', 'Keys for idempotent requests can only be used with the same parameters.') if first_params != params
+
+        return first_reply || error(409, 'invalid_request_error', 'Another request with this key is still running.')
+      end
+      @results[key] = [params, nil] if key
+    end
+    sleep @delay
+    @lock.synchronize do
+      reply = charge(params)
+      @results[key] = [params, reply] if key
+      reply
+    end
+  end
+
+  def charge(params)
+    return error(400, 'invalid_request_error', 'Amount must be at least 50 cents.') if params['amount'].to_i < 50
+
+    token = params['source']
+    return error(400, 'invalid_request_error', 'You cannot use a Stripe token more than once.') if @used_tokens.include?(token)
+
+    @used_tokens << token
+    return error(402, 'card_error', 'Your card was declined.') if token.start_with?('declined')
+
+    @charges << { id: "ch_#{@charges.size + 1}", amount: params['amount'].to_i, description: params['description'] }
+    Reply.new(200, @charges.last.merge(object: 'charge', source: { object: 'card', last4: '4242' }))
+  end
+
+  def error(status, type, message)
+    Reply.new(status, { error: { type: type, message: message } })
+  end
+
+  def write_reply(socket, reply)
+    body = reply.body.to_json
+    socket.write("HTTP/1.1 #{reply.status} Stand-in\r\nContent-Type: application/json\r\n" \
+                 "Content-Length: #{body.bytesize}\r\nConnection: close\r\n\r\n#{body}")
+  end
+end
END_OF_PATCH
