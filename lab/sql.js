// SQL blocks, and SQL strings inside C# blocks, against an empty PostgreSQL. A statement with parameters is PREPAREd
// (names and types are checked, nothing runs); other statements run. SQL Server blocks are only parsed (checker).
const fs = require('fs'), path = require('path');
const isTsql = c => /\[\w+\]\.\[|\bSELECT TOP\b/.test(c);

// Tables that a page uses but does not create. The sample service's own schema comes first.
const EXTRA = `create table accounts(id uuid primary key, balance numeric);
create table orders(id uuid primary key, customer_id text, total numeric);
create table jobs(id bigint primary key, done boolean not null default false, locked_until timestamptz);
create table fence(id int primary key, term bigint); create table "Stock"("Id" int primary key, "Quantity" int);
create table "OutboxMessage"("SequenceNumber" bigint, "MessageId" uuid);
create table payment_events(id bigint primary key, event_id text, order_id bigint, amount_cents bigint);
create schema basket; create table basket."OutboxMessages"("Id" uuid, "ProcessedOn" timestamptz, "OccuredOn" timestamptz);
create schema wolverine; create table wolverine.wolverine_outgoing_envelopes(id uuid, owner_id int); create table wolverine.wolverine_incoming_envelopes(id uuid, status text, owner_id int, attempts int, message_type text, received_at text); create table wolverine.wolverine_nodes(node_number int, health_check timestamptz);`;
// Pages whose table differs from the sample service's.
const PAGE = {
  // v2 creates its tables in a C# string of the same file
  'outbox-pattern-dotnet|from outbox where published_at is null order by seq limit 100': 'drop table outbox cascade; create table outbox(seq bigint generated always as identity primary key, id uuid, order_id uuid, type text, payload jsonb, published_at timestamptz);',
  'outbox-pattern-dotnet|insert into order_status': 'create table order_status(order_id uuid primary key, status text, messages int);',
  'outbox-commit-order-postgresql|where id > @lastPublishedId': 'drop table outbox cascade; create table outbox(id bigint generated always as identity primary key, type text, payload jsonb);',
  'outbox-commit-order-postgresql|add column tx xid8': 'drop table outbox cascade; create table outbox(id bigint generated always as identity primary key, type text, payload jsonb);',
  'kafka-ordering-dotnet|insert into order_summaries': 'drop table order_summaries cascade; create table order_summaries(order_id uuid primary key, status text, version int);',
  'retries-dead-letters-dotnet|': "drop table if exists orders, processed_messages, dead_letters cascade; create table orders (id text primary key, amount numeric not null); create table processed_messages (message_id text primary key); create table dead_letters ( seq bigint generated always as identity primary key, message_id text not null unique, key text not null, payload bytea not null, headers text not null, topic text not null, partition int not null, \"offset\" bigint not null, failed boolean not null, error text not null, parked_at timestamptz not null default now(), resolved_at timestamptz null, resolution text null ); create index dead_letters_open on dead_letters using hash (key) where resolved_at is null; create index dead_letters_failed on dead_letters (parked_at) where failed and resolved_at is null;",
  'idempotent-consumers-dotnet|and version < $3': 'drop table order_summaries cascade; create table order_summaries(order_id uuid primary key, status text, version int);',
};

const clean = s => s.replace(/--.*$/gm, '');
const split = s => { const o = []; let cur = '', q = false; for (const p of clean(s).split(/(\$\$|;)/)) { if (p === '$$') q = !q; if (p === ';' && !q) { o.push(cur); cur = ''; } else cur += p; } o.push(cur); return o.map(x => x.trim()).filter(Boolean); };
let n = 0;
const run = s => split(s).map(st => {
  const names = []; const t = st.replace(/@(\w+)/g, (_, k) => { if (!names.includes(k)) names.push(k); return '$' + (names.indexOf(k) + 1); });
  return /\$\d/.test(t) && /^(select|insert|update|delete|with)/i.test(t) ? `prepare q${n++} as ${t};` : `${st};`;
}).join('\n');
const created = s => [...clean(s).matchAll(/create table (\w+)/gi)].map(m => m[1]);

function buildSql(blocks, res, info, api) {
  const schema = /"""([\s\S]*?)"""/.exec(fs.readFileSync(path.join(api, 'src/Orders.Api/Infrastructure/Schema.cs'), 'utf8'))[1];
  const ddl = slug => blocks.filter(b => b.slug === slug && /^\s*create table/im.test(clean(b.code)));
  const items = blocks.filter(b => !isTsql(b.code)).map(b => ({ id: b.id, slug: b.slug, code: b.code, own: b }));
  for (const [id, x] of Object.entries(res)) for (const [i, code] of (x.sql || []).entries()) if (!/\b(into|from|update)\s+@/i.test(code)) items.push({ id: `${id} (C# string ${i + 1})`, slug: id.split('#')[0], code: code.replace(/'(@\w+)'/g, '$1') });   // '{x}' in an interpolated string is a value too
  let o = '\\set ON_ERROR_STOP off\nset client_min_messages = warning;\n';
  for (const it of items) {
    const before = ddl(it.slug).filter(b => !it.own || b !== it.own && blocks.indexOf(b) < blocks.indexOf(it.own));
    const tables = [...before, ...(it.own ? [it.own] : [])].flatMap(b => created(b.code));
    const special = Object.entries(PAGE).filter(([k]) => { const [s, a] = k.split('|'); return s === it.slug && it.code.includes(a); }).map(([, v]) => v);
    o += `rollback;\ndrop schema if exists s, basket, wolverine cascade; create schema s; set search_path = s;\n\\echo == ${it.id}\n${schema};\n${EXTRA}\n` +
      tables.map(t => `drop table if exists ${t} cascade;`).join('') + '\n' + before.map(b => b.code + ';').join('\n') + '\n' + special.join('\n') + `\n\\echo -- block\n${run(it.code)}\n`;
  }
  return o;
}
function readSql(text, blocks) {
  const rows = [];
  for (const part of text.split(/^== /m).slice(1)) {
    const id = part.split('\n')[0].trim(), [setup, body] = part.split(/^-- block$/m);
    const err = s => (s || '').split('\n').filter(l => /ERROR:/.test(l)).map(l => l.replace(/^.*ERROR:\s*/, ''));
    const e = [...err(setup).map(x => 'setup: ' + x), ...err(body), ...(body === undefined ? ['did not run'] : [])];
    const b = blocks.find(b => b.id === id);
    rows.push({ id, sql: true, places: b ? b.places : [], status: e.length ? 'FAILED' : b ? 'ran' : 'string ran', errors: e });
  }
  for (const b of blocks.filter(b => !isTsql(b.code) && !rows.some(r => r.id === b.id))) rows.push({ id: b.id, sql: true, places: b.places, status: 'FAILED', errors: ['did not run'] });
  return rows;
}
module.exports = { buildSql, readSql, isTsql };
