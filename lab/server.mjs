// One process, two jobs: (1) an order service that saves a row per POST, (2) a scripted stand-in for the model
// that speaks the OpenAI chat completions format. No real model is used.
import http from 'node:http';
import { DatabaseSync } from 'node:sqlite';
const db = new DatabaseSync('orders.db');
db.exec('CREATE TABLE orders(id INTEGER PRIMARY KEY, ref TEXT NOT NULL, op_key TEXT UNIQUE)');
const insert = db.prepare('INSERT INTO orders(ref, op_key) VALUES(?, ?) ON CONFLICT(op_key) DO NOTHING');
const count = db.prepare('SELECT count(*) AS n FROM orders WHERE ref = ?');
const posts = new Map(), asks = new Map(), told = new Map();
const bump = (m, k) => (m.set(k, (m.get(k) ?? 0) + 1), m.get(k));
// Longer than the default time limit of the HTTP client the tool uses: httpx 5 s, HttpClient 100 s, Node fetch 300 s.
const slowMs = ref => ref.startsWith('aisdk') ? 310_000 : ref.startsWith('maf') ? 110_000 : 7_000;
const sleep = ms => new Promise(r => setTimeout(r, ms));
const json = (res, code, o) => { if (!res.destroyed) { res.writeHead(code, { 'content-type': 'application/json' }); res.end(JSON.stringify(o)); } };

http.createServer(async (req, res) => {
  res.on('error', () => {});
  let raw = ''; for await (const c of req) raw += c;
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/health') return json(res, 200, { ok: true });
  if (url.pathname === '/stats') {
    const ref = url.searchParams.get('ref');
    return json(res, 200, { orders: count.get(ref).n, posts: posts.get(ref) ?? 0, asks: asks.get(ref) ?? 0, told: told.get(ref) ?? '' });
  }
  if (url.pathname === '/orders') {
    const { ref } = JSON.parse(raw), fault = ref.split('-')[1].replace(/(?<=.[a-z0-9])k$/, ''); // a last k means: the tool sends an operation key
    insert.run(ref, req.headers['idempotency-key'] ?? null); // committed before anything goes wrong
    const n = bump(posts, ref);
    if (fault === 'lost1' && n === 1) return req.socket.destroy();
    if (fault === 'slow1' && n === 1) await sleep(slowMs(ref));
    return json(res, 200, { result: `SAVED ${ref}`, post: n });
  }
  if (url.pathname.endsWith('/chat/completions')) {
    const b = JSON.parse(raw);
    if (b.stream) console.log('UNEXPECTED stream');
    // Path /text/v1 plays a provider without tool support, so a framework has to use its text format (if it has one).
    if (url.pathname.startsWith('/text/') && b.tools?.length) return json(res, 400, { error: { message: 'this model does not support tools', type: 'invalid_request_error' } });
    const all = JSON.stringify(b.messages), m = /ref=([a-z0-9]+-[a-z0-9]+-(once|again|rerun)-m\d+-\d+)/.exec(all);
    if (!m) { console.log('NO REF', all.slice(0, 500)); return json(res, 400, { error: { message: 'no ref in prompt' } }); }
    const [, ref, policy] = m, asked = asks.get(ref) ?? 0;
    if (asked > 0 && !told.has(ref)) { const i = all.lastIndexOf('Observation:'), c = url.pathname.startsWith('/text/') && i > 0 ? all.slice(i) : b.messages.at(-1).content; told.set(ref, (typeof c === 'string' ? c : JSON.stringify(c)).replace(/\s+/g, ' ').slice(0, 220)); }
    // rerun: a new conversation starts from zero, as after a restart by the caller
    const ask = asked === 0 || (policy === 'rerun' && !b.messages.some(m => m.role === 'tool')) || (policy === 'again' && asked < 2 && !all.includes(`SAVED ${ref}`));
    let message;
    if (!ask) message = { role: 'assistant', content: url.pathname.startsWith('/text/') ? 'Thought: I now can give a great answer\nFinal Answer: finished' : 'finished' };
    else {
      const id = `call_${bump(asks, ref)}_${ref}`;
      message = url.pathname.startsWith('/text/')
        ? { role: 'assistant', content: `Thought: I should save the order\nAction: save_order\nAction Input: {"ref": "${ref}"}` }
        : { role: 'assistant', content: null, tool_calls: [{ id, type: 'function', function: { name: 'save_order', arguments: JSON.stringify({ ref }) } }] };
    }
    return json(res, 200, { id: 'chatcmpl-1', object: 'chat.completion', created: 1, model: b.model, choices: [{ index: 0, message, finish_reason: message.tool_calls ? 'tool_calls' : 'stop', logprobs: null }], usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 } });
  }
  console.log('UNEXPECTED', req.method, req.url); json(res, 404, { error: { message: 'not found' } });
}).listen(5100, '127.0.0.1');
