class CouponUse < ApplicationRecord
  validates :code, uniqueness: { scope: :customer_id }
end
