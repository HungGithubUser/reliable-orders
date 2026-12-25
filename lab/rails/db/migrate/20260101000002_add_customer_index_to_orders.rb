class AddCustomerIndexToOrders < ActiveRecord::Migration[8.1]
  disable_ddl_transaction!

  def change
    add_index :orders, [:customer_id, :created_at, :id],
              order: { created_at: :desc, id: :desc }, algorithm: :concurrently
  end
end
