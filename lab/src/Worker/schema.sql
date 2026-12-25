-- Two programs that start at the same moment would otherwise both create the tables, and one would fail.
select pg_advisory_xact_lock(4712);

create table if not exists emails (
    id           bigint generated always as identity primary key,
    message_id   text not null unique,
    sender       text not null,
    subject      text not null,
    body         text not null,
    status       text not null default 'new',   -- new, entering, entered, person
    reason       text,                          -- why a person must look
    tries        int  not null default 0,       -- how often the model failed on this email
    next_try_at  timestamptz not null default now(),
    model_answer text
);

create table if not exists orders (
    id         bigint generated always as identity primary key,
    email_id   bigint not null references emails (id),
    number     int  not null,                   -- 1, 2, ... inside one email
    customer   text not null,
    lines      jsonb not null,
    status     text not null default 'waiting', -- waiting, sending, entered, refused
    old_number text,                            -- the number that the old system gave
    unique (email_id, number)
);

create or replace view for_a_person as
    select id, message_id, sender, subject, body, reason from emails where status = 'person' order by id;
