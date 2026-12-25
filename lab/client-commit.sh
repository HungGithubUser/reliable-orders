# The delivery, followed command by command on a clean machine. Only fix.patch and list-double-payments.sql are added to the project.
rm -rf "$W/client"; git clone -q https://github.com/openSUSE/osem.git "$W/client"; cd "$W/client"; git checkout -q $BASE
git config user.name client; git config user.email client@example.com
cp "$W/fix.patch" fix.patch; cp "$LAB/list-double-payments.sql" .
bundle install --jobs 4 --quiet
bundle exec rails db:drop db:setup > /dev/null 2>&1
set -x
git apply --include='spec/*' fix.patch
bundle exec rspec spec/requests/double_charge_spec.rb 2>&1 | grep 'examples,'
git clean -fdq spec
git apply --index fix.patch && git commit -qm "Charge once when the answer from Stripe is lost"
bundle exec rails db:migrate 2>&1 | grep migrat
git checkout -q db/schema.rb
bundle exec rspec spec/requests/double_charge_spec.rb 2>&1 | grep 'examples,'
git status --short
bundle exec rails db:rollback 2>&1 | grep revert
git checkout -q db/schema.rb
git revert --no-edit HEAD | tail -1
git diff --stat $BASE
bundle exec rspec spec/models/payment_spec.rb 2>&1 | grep 'examples,'
set +x
cd "$W/app"
