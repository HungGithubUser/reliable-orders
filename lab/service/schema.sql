create table if not exists appliances (
  id          text primary key,
  customer_id text not null,
  kind        text not null
);

create table if not exists messages (
  id              text primary key,
  conversation_id text not null,
  customer_id     text not null,
  text            text not null,
  reply           text,
  received_at     timestamptz not null default clock_timestamp()
);

create table if not exists bookings (
  id              uuid primary key,
  conversation_id text not null,
  customer_id     text not null,
  appliance_id    text not null references appliances (id),
  visit_date      text not null,
  time_window     text not null,
  note            text not null,
  status          text not null, -- requested, booked, failed
  planning_number text,
  created_at      timestamptz not null default clock_timestamp()
);

create table if not exists handovers (
  id              bigint generated always as identity primary key,
  conversation_id text not null,
  reason          text not null,
  created_at      timestamptz not null default clock_timestamp()
);
