require "json"
require "action_dispatch/testing/integration"
Rails.application.eager_load!
Thread.report_on_exception = false
$bad = 0
def out(id, ok, data) = (($bad += 1 unless ok); puts "#{ok ? 'PASS' : 'FAIL'} #{id} #{data.to_json}")
ActiveRecord::Base.connection_pool.disable_query_cache! # rails runner turns it on, and cached answers would spoil the numbers
def sql(s) = ActiveRecord::Base.connection.execute(s)
def one(s) = ActiveRecord::Base.connection.select_value(s)
# starts n callers at the same moment
def together(n)
  go = Queue.new
  t = n.times.map { |i| Thread.new { go.pop; ActiveRecord::Base.connection_pool.with_connection { yield i } } }
  sleep 0.2; n.times { go << 1 }
  t.map(&:value)
end
def ms
  yield
  3.times.map { a = Process.clock_gettime(Process::CLOCK_MONOTONIC); yield; ((Process.clock_gettime(Process::CLOCK_MONOTONIC) - a) * 1000).round(2) }.sort[1]
end
def queries # each request gets its own query cache, as in the real app
  n = 0
  s = ActiveSupport::Notifications.subscribe("sql.active_record") { |*, p| n += 1 unless p[:name] == "SCHEMA" || p[:cached] }
  yield; n
ensure
  ActiveSupport::Notifications.unsubscribe(s)
end
def plan(rel) = rel.explain(:analyze, :buffers).inspect
def migrate(v = nil) = ActiveRecord::Base.connection_pool.migration_context.migrate(v)

sql "DROP INDEX IF EXISTS index_orders_on_customer_id_and_created_at_and_id"
sql "DROP INDEX IF EXISTS index_coupon_uses_on_customer_id_and_code"
sql "DROP INDEX IF EXISTS index_customers_on_lower_email"
sql "DROP TABLE IF EXISTS schema_migrations, ar_internal_metadata"
sql "TRUNCATE coupon_uses"; sql "DELETE FROM orders WHERE id > 1000000"

# 1 lost updates
stock = -> { one("SELECT stock FROM products WHERE id=1") }
sql "UPDATE products SET stock=10 WHERE id=1"
r = together(20) { Before.reserve(1) }.count(true)
out "lost-update-before", r > 10 - stock.(), { buyers: 20, stock: 10, confirmed: r, stockAfter: stock.() }
%w[reserve reserve_with_lock].each do |m|
  sql "UPDATE products SET stock=10 WHERE id=1"
  r = together(20) { After.send(m, 1) }.count(true)
  out "lost-update-after-#{m}", r == 10 && stock.() == 0, { confirmed: r, stockAfter: stock.() }
end
sql "UPDATE products SET stock=10 WHERE id=1"; sql "ALTER TABLE products ADD COLUMN lock_version int NOT NULL DEFAULT 0"; Product.reset_column_information
r = together(20) { Before.reserve(1) rescue ($!.is_a?(ActiveRecord::StaleObjectError) ? :stale : raise) }
out "lost-update-after-lock_version", r.count(true) == 10 - stock.(), { confirmed: r.count(true), stale: r.count(:stale), stockAfter: stock.() }
sql "ALTER TABLE products DROP COLUMN lock_version"; Product.reset_column_information

# 2 double rows
inval = together(20) { Before.use_coupon(7, "WELCOME") && 0 rescue ($!.is_a?(ActiveRecord::RecordInvalid) ? 1 : raise) }.sum
n = one("SELECT count(*) FROM coupon_uses")
out "double-rows-before", n > 1, { requests: 20, rows: n, failedWithRecordInvalid: inval, note: "the model has validates uniqueness" }
e = begin; migrate(20260101000001); "ok"; rescue => x; x.message.lines.grep(/ERROR:|could not create/).first.to_s.strip; end
inv = one("SELECT count(*) FROM pg_index WHERE NOT indisvalid")
out "unique-index-fails-on-doubles", e != "ok" && inv == 1, { error: e, invalidIndexLeft: inv }
again = begin; migrate(20260101000001); "ok"; rescue => x; x.message.lines.grep(/already exists/).first.to_s.strip; end
out "migrating-again-stops", again.include?("already exists"), { again: again }
sql "DROP INDEX CONCURRENTLY index_coupon_uses_on_customer_id_and_code"
sql "DELETE FROM coupon_uses a USING coupon_uses b WHERE a.customer_id=b.customer_id AND a.code=b.code AND a.id>b.id"
CouponUse.reset_column_information; migrate(20260101000001)
sql "TRUNCATE coupon_uses"
a1 = together(20) { After.use_coupon(7, "WELCOME") }.count(true)
a0 = together(20) { Before.use_coupon(6, "WELCOME") && 0 rescue ($!.is_a?(ActiveRecord::RecordInvalid) ? 1 : raise) }.sum
r0 = one("SELECT count(*) FROM coupon_uses WHERE customer_id=6")
CouponUse.clear_validators!
a2 = together(20) { CouponUse.create_or_find_by!(customer_id: 8, code: "WELCOME").id }.uniq.size
a3 = together(20) { CouponUse.find_or_create_by!(customer_id: 9, code: "WELCOME").id }.uniq.size
out "double-rows-after", a1 == 1 && a2 == 1 && a3 == 1 && one("SELECT count(*) FROM coupon_uses") == 4, { indexAndValidationRows: r0, indexAndValidationRecordInvalid: a0, insertAdded: a1, create_or_find_by: a2, find_or_create_by_with_index: a3 }

# 3 long transaction
blocked = lambda do |svc|
  p = Thread.new { ActiveRecord::Base.connection_pool.with_connection { svc.pay(5, -> { sleep 2 }) } }; sleep 0.5
  t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  u = Thread.new { ActiveRecord::Base.connection_pool.with_connection { |c| c.execute("UPDATE orders SET total_cents=total_cents WHERE id=5"); ((Process.clock_gettime(Process::CLOCK_MONOTONIC) - t) * 1000).round } }
  sleep 0.3
  st = one("SELECT coalesce((SELECT b.state FROM pg_stat_activity w CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) x(pid) JOIN pg_stat_activity b ON b.pid=x.pid WHERE w.wait_event_type='Lock' AND w.datname=current_database() LIMIT 1),'none')")
  [u.value, st].tap { p.join }
end
b = blocked.(Before); a = blocked.(After)
out "long-transaction-before", b[0] > 1000 && b[1] == "idle in transaction", { providerMs: 2000, otherUpdateWaitedMs: b[0], blocker: b[1] }
out "long-transaction-after", a[0] < 600 && a[1] == "none", { otherUpdateMs: a[0], blocker: a[1] }

# 4 pool exhaustion: own pool of 5, wait 2 s
ActiveRecord::Base.connection_handler.clear_active_connections!
cfg = ActiveRecord::Base.connection_db_config.configuration_hash
ActiveRecord::Base.establish_connection(cfg.merge(pool: 5, checkout_timeout: 2))
pool = lambda do |svc|
  msg = nil; st = nil
  t = 30.times.map do |i|
    Thread.new do
      svc.pay(100 + i, -> { sleep 1 })
      0
    rescue => x
      msg = "#{x.class}: #{x.message}"
      1
    ensure
      ActiveRecord::Base.connection_handler.clear_active_connections!
    end
  end
  sleep 0.6; st = ActiveRecord::Base.connection_pool.stat
  [t.sum(&:value), msg, st]
end
b = pool.(Before); a = pool.(After)
out "pool-before", b[0] > 0, { requests: 30, pool: 5, failed: b[0], msg: b[1], stat: b[2] }
out "pool-after", a[0] == 0, { failed: a[0], msg: a[1] }
ActiveRecord::Base.establish_connection(cfg)
ActiveRecord::Base.connection_pool.disable_query_cache!

# 5 N+1 through the real controller
app = ActionDispatch::Integration::Session.new(Rails.application); app.host! "localhost"
get = ->(p) { app.get(p); raise app.response.body[0, 300] unless app.response.status == 200; app.response.body }
get.("/orders/latest_before"); get.("/orders/latest")
q1 = queries { get.("/orders/latest_before") }; q2 = queries { get.("/orders/latest") }
same = JSON.parse(get.("/orders/latest_before")).map { |x| x["products"].sort } == JSON.parse(get.("/orders/latest")).map { |x| x["products"].sort }
out "n-plus-1", q1 == 51 && q2 == 2 && same, { before: q1, after: q2, sameRows: same, beforeMs: ms { get.("/orders/latest_before") }, afterMs: ms { get.("/orders/latest") } }
s = begin; Order.strict_loading.first.order_lines.to_a; "no error"; rescue => x; x.class.name; end
out "strict-loading", s == "ActiveRecord::StrictLoadingViolationError", { s: s }

# 6 missing index
rel = Order.where(customer_id: 4242).order(created_at: :desc, id: :desc).limit(20)
t1 = ms { rel.reset; rel.to_a }; p1 = plan(rel); migrate; sql "ANALYZE orders"; t2 = ms { rel.reset; rel.to_a }; p2 = plan(rel)
out "index", !p1.include?("index_orders_on_customer") && p2.include?("index_orders_on_customer"), { beforeMs: t1, afterMs: t2 }
puts p1, p2
class BadIdx < ActiveRecord::Migration[8.1]; def change = add_index(:orders, :total_cents, algorithm: :concurrently); end
m = begin; ActiveRecord::Base.transaction { BadIdx.new.exec_migration(ActiveRecord::Base.connection, :up) }; "ok"; rescue => x; x.message.lines.first.strip; end
out "concurrently-in-transaction-fails", m != "ok", { m: m }

# 7 pagination
last = Before.page(19999, 25).last
x = Before.page(20000, 25).map(&:id); k = After.page(last.created_at, last.id, 25).map(&:id)
t1 = ms { Before.page(20000, 25) }; t2 = ms { After.page(last.created_at, last.id, 25) }
out "pagination", x == k && t2 < t1, { offset: 500000, offsetMs: t1, keysetMs: t2, sameRows: x == k }
first = Before.page(0, 25); sql "INSERT INTO orders(customer_id,status,total_cents,created_at) VALUES (1,'paid',1,'2027-01-01Z')"
o = (Before.page(1, 25).map(&:id) & first.map(&:id)).size; k = (After.page(first.last.created_at, first.last.id, 25).map(&:id) & first.map(&:id)).size
out "pagination-new-row", o == 1 && k == 0, { offsetShownTwice: o, keysetShownTwice: k }
sql "DELETE FROM orders WHERE created_at='2027-01-01Z'"

# 8 wrong types
pair = lambda do |id, b, a, idx, &between|
  bm = ms { b.reset; b.to_a }; bp = plan(b); br = b.to_a.size
  between&.call
  am = ms { a.reset; a.to_a }; ap = plan(a); ar = a.to_a.size
  puts bp, ap if id == "type-date"
  out id, !bp.include?(idx) && ap.include?(idx) && br == ar, { beforeMs: bm, afterMs: am, rows: br, filterBefore: bp.lines.grep(/Filter:/).first.to_s.strip }
end
day = Time.utc(2026, 3, 1)
number = BigDecimal("777777")
pair.("type-decimal", Order.where("id = #{number}"), Order.where(id: number), "orders_pkey")
pair.("type-date", Order.where("created_at::date = ?", day.to_date), Order.where(created_at: day...(day + 1.day)), "ix_orders_created_at_id")
pair.("type-lower", Customer.where("lower(email) = ?", "user4242@example.com"), Customer.where("lower(email) = ?", "user4242@example.com"), "index_customers_on_lower_email") { ActiveRecord::Base.connection.add_index(:customers, "lower(email)", name: "index_customers_on_lower_email", algorithm: :concurrently); sql "ANALYZE customers" }

e = begin; Order.where("id = ?", number).to_a; "ok"; rescue => x; x.message.lines.first.strip; end
ActiveRecord::Base.establish_connection(cfg.merge(prepared_statements: false)); ActiveRecord::Base.connection_pool.disable_query_cache!
pl = plan(Order.where("id = ?", number))
ActiveRecord::Base.establish_connection(cfg); ActiveRecord::Base.connection_pool.disable_query_cache!
out "type-placeholder", e.include?("invalid input syntax") && pl.include?("Seq Scan"), { withPreparedStatements: e, withoutPreparedStatements: pl.lines.grep(/Filter:/).first.to_s.strip }

# 9 counts
paid = Order.where(status: "paid")
c1 = ms { paid.count > 0 }; c2 = ms { paid.exists? }; c3 = ms { paid.limit(1001).count }
c0 = ms { Order.where(status: "pending").present? }; c00 = ms { Order.where(status: "pending").exists? }
est = nil; exact = Order.count; c4 = ms { est = one("SELECT reltuples::float8 FROM pg_class WHERE oid = 'orders'::regclass") }
out "counts", c2 < c1 && c3 < c1 && (est - exact).abs < exact * 0.05, { countMs: c1, existsMs: c2, cappedCountMs: c3, estimateMs: c4, exact: exact, est: est, present5000RowsMs: c0, exists5000RowsMs: c00 }
puts $bad == 0 ? "RESULT PASS" : "RESULT #{$bad} FAILED"
exit 1 if $bad > 0
