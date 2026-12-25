Rails.application.routes.draw do
  get "/orders/latest_before" => "orders#latest_before"
  get "/orders/latest" => "orders#latest"
end
