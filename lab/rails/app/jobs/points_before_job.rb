require "active_job"
class PointsBeforeJob < ActiveJob::Base
  retry_on IOError, wait: 0.1, attempts: 3
  def perform(order_id, customer_id)
    LoyaltyAccount.find(customer_id).increment!(:points, 10)
    $mail.call
  end
end
