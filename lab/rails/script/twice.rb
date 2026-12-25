require "json"
Rails.application.eager_load!
Thread.report_on_exception = false
ActiveJob::Base.logger = Logger.new(nil)
ActiveJob::Base.queue_adapter = :async # runs jobs in threads and really tries again
$bad = 0
def out(id, ok, data) = (($bad += 1 unless ok); puts "#{ok ? 'PASS' : 'FAIL'} #{id} #{data.to_json}")
ActiveRecord::Base.connection_pool.disable_query_cache!
def sql(s) = ActiveRecord::Base.connection.execute(s)
def one(s) = ActiveRecord::Base.connection.select_value(s)
def together(n)
  go = Queue.new
  t = n.times.map { |i| Thread.new { go.pop; ActiveRecord::Base.connection_pool.with_connection { yield i } } }
  sleep 0.2; n.times { go << 1 }
  t
end
def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
status = -> { one("SELECT status FROM orders WHERE id=200") }
pending = -> { sql("UPDATE orders SET status='pending' WHERE id=200") }

# one order, more clicks
clicks = lambda do |n, svc, m|
  pending.(); charges = Queue.new
  t = together(n) { svc.send(m, 200, -> { sleep 1.5; charges << 1 }) }
  sleep 0.4; s = now; sql "UPDATE orders SET total_cents=total_cents WHERE id=200"; other = ((now - s) * 1000).round
  t.each(&:join); { clicks: n, charges: charges.size, status: status.(), otherUpdateMs: other }
end
r = clicks.(2, Twice, :pay_in_lock); out "pay-in-lock", r[:charges] == 1 && r[:otherUpdateMs] > 700, r
r = clicks.(2, After, :pay); out "pay-lock-removed-no-claim", r[:charges] == 2, r
[2, 20].each { |n| r = clicks.(n, Twice, :pay); out "pay-claim-#{n}", r[:charges] == 1 && r[:status] == "paid" && r[:otherUpdateMs] < 500, r }
r = clicks.(2, Twice, :pay_claim_not_committed); out "pay-claim-not-committed-locks-again", r[:charges] == 1 && r[:otherUpdateMs] > 700, r
pending.(); Twice.pay(200, -> { raise Twice::Refused }); s1 = status.(); n = 0; Twice.pay(200, -> { n += 1 })
out "pay-refused-then-again", s1 == "pending" && n == 1 && status.() == "paid", { afterRefusal: s1, secondTry: status.() }
pending.(); (Twice.pay(200, -> { raise IOError }) rescue nil); s1 = status.(); n = 0; Twice.pay(200, -> { n += 1 })
out "pay-timeout-stays-paying", s1 == "paying" && n == 0, { afterTimeout: s1, chargesOfNextClick: n }

# the last step fails once and the job runs again
points = -> { one("SELECT points FROM loyalty_accounts WHERE id=1") }
clean = -> { sql "TRUNCATE done_works, loyalty_accounts"; sql "INSERT INTO loyalty_accounts VALUES (1, 0)" }
job = lambda do |k|
  clean.(); tries = 0; sent = Queue.new
  $mail = -> { (tries += 1) == 1 ? raise(IOError, "mail server gone") : sent << 1 }
  k.perform_later(300, 1); s = now; sleep 0.05 until sent.size > 0 || now - s > 20
  sleep 0.5; { right: 10, points: points.(), runs: tries, mails: sent.size }
end
r = job.(PointsBeforeJob); out "points-retry-before", r[:points] == 20 && r[:runs] == 2, r
r = job.(PointsAfterJob); out "points-retry-after", r[:points] == 10 && r[:runs] == 2 && r[:mails] == 1, r
clean.(); c = together(20) { Twice.add_points(301, 1) }.map(&:value).count(true); out "points-20-at-once", c == 1 && points.() == 10, { right: 10, points: points.() }
clean.(); (Twice.add_points(302, 1) { raise IOError } rescue nil); mid = points.(); Twice.add_points(302, 1)
out "points-crash-before-commit", mid == 0 && points.() == 10, { afterCrash: mid, afterRetry: points.() }

# baskets A,B and B,A
baskets = lambda do |n, m|
  sql "UPDATE products SET stock=1000 WHERE id IN (10,11)"; err = nil
  t = together(n) do |i|
    Twice.send(m, i.even? ? [10, 11] : [11, 10])
    0
  rescue ActiveRecord::Deadlocked => x
    err = "#{x.class} > #{x.message.lines.first.strip}"
    1
  end
  d = t.sum(&:value)
  { baskets: n, deadlocks: d, sold: 2000 - one("SELECT sum(stock) FROM products WHERE id IN (10,11)").to_i, error: err }
end
[2, 20].each do |n|
  r = baskets.(n, :reserve); out "deadlock-before-#{n}", r[:deadlocks] > 0 && r[:sold] == 2 * (n - r[:deadlocks]), r
  r = baskets.(n, :reserve_sorted); out "deadlock-after-#{n}", r[:deadlocks] == 0 && r[:sold] == 2 * n, r
end
puts $bad == 0 ? "RESULT PASS" : "RESULT #{$bad} FAILED"
exit 1 if $bad > 0
