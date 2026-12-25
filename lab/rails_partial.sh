#!/bin/bash
# Does a Rails insert work with a unique index that covers successful messages only?
set -e
gem install -q --no-document activerecord:8.1.1 pg > /dev/null
cat > /tmp/t.rb <<'R'
require "active_record"
ActiveRecord::Base.establish_connection(ENV["DATABASE_URL"])
ActiveRecord::Schema.verbose = false
c = ActiveRecord::Base.connection
c.drop_table :partial_events, if_exists: true
c.create_table(:partial_events) { |t| t.string :event_id; t.boolean :success; t.bigint :amount_cents; t.timestamps }
c.add_index :partial_events, :event_id, unique: true, where: "success", name: "partial_events_unique", algorithm: :concurrently
class PartialEvent < ActiveRecord::Base; end
ins = ->(id, ok) { PartialEvent.insert({ event_id: id, success: ok, amount_cents: 5000 }, unique_by: :partial_events_unique).rows.any? }
puts "RESULT|rails #{ActiveRecord.version}|failed first=#{ins.("r1", false)} success after=#{ins.("r1", true)} copy=#{ins.("r1", true)} rows=#{PartialEvent.count}"
R
ruby /tmp/t.rb
