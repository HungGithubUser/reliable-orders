class AddUniqueCouponUse < ActiveRecord::Migration[8.1]
  disable_ddl_transaction!

  def change
    add_index :coupon_uses, [:customer_id, :code], unique: true, algorithm: :concurrently
  end
end
