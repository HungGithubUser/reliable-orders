require "active_job"
class PointsAfterJob < ActiveJob::Base
  retry_on IOError, wait: 0.1, attempts: 3
  def perform(order_id, customer_id)
    Twice.add_points(order_id, customer_id)
    $mail.call # not skipped on the second run: only the points are
  end
end
