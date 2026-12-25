source ${0:A:h}/lib.sh
git config --global user.name Example; git config --global user.email example@example.invalid
print "== stripe client"
work stripe; print 'source "https://rubygems.org"\ngem "stripe"' > Gemfile; bundle install --quiet
cat > s.rb <<'X'
require "stripe"; require "socket"; require "json"
hits = 0; s = TCPServer.new("127.0.0.1", 0)
Thread.new { loop { c = s.accept; Thread.new { len = 0; while (l = c.gets) && l != "\r\n"; len = l.split(":")[1].to_i if l =~ /^content-length/i; end; c.read(len); hits += 1; b = { id: "ch_1", object: "charge", amount: 500 }.to_json; c.write "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: #{b.size}\r\nConnection: close\r\n\r\n#{b}"; c.close } } }
base = "http://127.0.0.1:#{s.addr[1]}"
p Stripe::StripeClient.instance_method(:initialize).parameters
Stripe::StripeClient.new("made-up", api_base: base).v1.charges.create({ amount: 500, currency: "eur", source: "tok_example" })
puts "StripeClient with api_base: #{hits}"
X
run stripe-client 'bundle exec ruby s.rb'
