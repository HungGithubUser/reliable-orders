source ${0:A:h}/lib.sh
git config --global user.name Example; git config --global user.email example@example.invalid
work rails; gem install rails --no-document -q >/dev/null; rails new shop --database=sqlite3 --minimal --skip-git -q >/dev/null 2>&1; cd shop
print 'require "test_helper"\nclass ManyTest < ActiveSupport::TestCase\n  80.times { |i| test("t#{i}") { File.write("/tmp/pids", "#{Process.pid}\\n", mode: "a"); sleep 0.02 } }\nend' > test/many_test.rb
run rails-two "rm -f /tmp/pids; PARALLEL_WORKERS=2 timeout 60 bundle exec rails test | grep -i -E \"running|runs\"; sort -u /tmp/pids | wc -l"
run rails-one 'rm -f /tmp/pids; PARALLEL_WORKERS=1 timeout 60 bundle exec rails test | grep -i -E "running|runs"; sort -u /tmp/pids | wc -l'
