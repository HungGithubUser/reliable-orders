# Does a model query keep the connection for the rest of the request/thread? Usage: ruby held.rb <activerecord version>
gem "activerecord", ARGV[0]; require "active_record"
ActiveRecord::Base.establish_connection(adapter: "postgresql", host: ENV["PGHOST"], username: "postgres", password: "local_only", database: "lab_rails", pool: 5, checkout_timeout: 2)
class Order < ActiveRecord::Base; end
class Product < ActiveRecord::Base; end
Order.first; ActiveRecord::Base.connection_handler.clear_active_connections!
run = ->(release) { 30.times.map { |i| Thread.new { begin; Order.find(100 + i); ActiveRecord::Base.connection_pool.release_connection if release; sleep 1; Order.where(id: 100 + i).update_all(status: "paid"); 0; rescue ActiveRecord::ConnectionTimeoutError; 1; ensure ActiveRecord::Base.connection_handler.clear_active_connections!; end } }.sum(&:value) }
puts "activerecord #{ActiveRecord.version}: failed without release #{run.(false)} of 30, with release_connection #{run.(true)} of 30"
Product.where(id: 2).update_all(stock: 1000)
20.times.map { Thread.new { ActiveRecord::Base.connection_pool.with_connection { Product.find(2).decrement!(:stock) } } }.each(&:join)
puts "decrement! 20 at once on 1000: #{Product.find(2).stock}"
