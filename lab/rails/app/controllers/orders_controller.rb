class OrdersController < ApplicationController
  def latest_before
    orders = Order.order(id: :desc).limit(50)
    render json: orders.map { |o| { id: o.id, products: o.order_lines.map(&:product_id) } }
  end

  def latest
    orders = Order.includes(:order_lines).order(id: :desc).limit(50)
    render json: orders.map { |o| { id: o.id, products: o.order_lines.map(&:product_id) } }
  end
end
