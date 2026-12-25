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
print "== one worker"
work jest; print '{ "name":"shop","version":"1.0.0","private":true }' > package.json; npm install --silent -D jest@30
for i in 1 2 3 4; do print "test('t', async () => { process.stderr.write('PID ' + process.pid + '\\\\n'); await new Promise(r => setTimeout(r, 500)); });" > $i.test.js; done
run jest-default 'npx jest 2>&1 | grep -o "PID [0-9]*" | sort -u | wc -l'
run jest-one 'npx jest --runInBand 2>&1 | grep -o "PID [0-9]*" | sort -u | wc -l'
work rails; gem install rails --no-document -q >/dev/null; rails new shop --database=sqlite3 --minimal --skip-git -q >/dev/null 2>&1; cd shop
print 'require "test_helper"\nclass ManyTest < ActiveSupport::TestCase\n  80.times { |i| test("t#{i}") { File.write("/tmp/pids", "#{Process.pid}\\n", mode: "a"); sleep 0.02 } }\nend' > test/many_test.rb
run rails-default 'rm -f /tmp/pids; bundle exec rails test | grep -i -E "running|runs"; sort -u /tmp/pids | wc -l'
run rails-one 'rm -f /tmp/pids; PARALLEL_WORKERS=1 bundle exec rails test | grep -i -E "running|runs"; sort -u /tmp/pids | wc -l'
work xunit; dotnet new xunit -o shop >/dev/null; cd shop; rm UnitTest1.cs
cat > T.cs <<'X'
public static class C { static int now, max; public static async Task Go() { var n = Interlocked.Increment(ref now); lock (typeof(C)) { if (n > max) max = n; File.WriteAllText("/tmp/max", max.ToString()); } await Task.Delay(700); Interlocked.Decrement(ref now); } }
public class A { [Fact] public Task T() => C.Go(); }
public class B { [Fact] public Task T() => C.Go(); }
public class D { [Fact] public Task T() => C.Go(); }
X
grep -o 'Include="xunit[^"]*" Version="[^"]*"' *.csproj
run xunit-default 'dotnet test 2>&1 | tail -1; echo "at once: $(cat /tmp/max)"'
run xunit-one 'dotnet test -- xUnit.ParallelizeTestCollections=false 2>&1 | tail -1; echo "at once: $(cat /tmp/max)"'
