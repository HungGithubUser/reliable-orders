module Twice
  module_function

  Refused = Class.new(StandardError)

  # one charge, but the row is locked during the call
  def pay_in_lock(order_id, provider)
    order = Order.find(order_id)
    order.with_lock do
      next if order.status != "pending"
      provider.call
      order.update!(status: "paid")
    end
  end

  def pay(order_id, provider)
    mine = Order.where(id: order_id, status: "pending").update_all(status: "paying") == 1
    return unless mine
    begin
      provider.call
    rescue Refused
      Order.where(id: order_id, status: "paying").update_all(status: "pending")
      return
    end
    Order.where(id: order_id, status: "paying").update_all(status: "paid")
  end

  # the same claim, but in a transaction that stays open during the call
  def pay_claim_not_committed(order_id, provider)
    Order.transaction { pay(order_id, provider) }
  end

  def add_points(order_id, customer_id)
    DoneWork.transaction do
      is_new = DoneWork.insert({ work_key: "points-order-#{order_id}" }, unique_by: :work_key).any?
      LoyaltyAccount.find(customer_id).increment!(:points, 10) if is_new
      yield if block_given?
      is_new
    end
  end

  def reserve(product_ids)
    Product.transaction do
      product_ids.each do |id|
        Product.where(id: id).where("stock >= 1").update_all("stock = stock - 1")
        sleep 0.1
      end
    end
  end

  def reserve_sorted(product_ids) = reserve(product_ids.sort)
end
