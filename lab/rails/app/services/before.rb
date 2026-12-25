module Before
  module_function

  def reserve(id)
    product = Product.find(id)
    return false if product.stock < 1
    product.update!(stock: product.stock - 1)
    true
  end

  def use_coupon(customer_id, code)
    CouponUse.find_or_create_by!(customer_id: customer_id, code: code)
  end

  def pay(order_id, provider)
    order = Order.find(order_id)
    order.with_lock do
      provider.call
      order.update!(status: order.status == "paid" ? "pending" : "paid")
    end
  end

  def page(number, size)
    Order.order(created_at: :desc, id: :desc).offset(number * size).limit(size).to_a
  end
end
