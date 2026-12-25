module After
  module_function

  def reserve(id)
    Product.where(id: id).where("stock >= 1").update_all("stock = stock - 1") == 1
  end

  def reserve_with_lock(id)
    product = Product.find(id)
    product.with_lock do
      next false if product.stock < 1
      product.update!(stock: product.stock - 1)
      true
    end
  end

  def use_coupon(customer_id, code)
    CouponUse.insert({ customer_id: customer_id, code: code }, unique_by: [:customer_id, :code]).any?
  end

  def pay(order_id, provider)
    order = Order.find(order_id)
    provider.call
    Order.where(id: order.id).update_all(status: "paid")
  end

  def page(last_created_at, last_id, size)
    Order.where("(created_at, id) < (?, ?)", last_created_at, last_id)
         .order(created_at: :desc, id: :desc).limit(size).to_a
  end
end
