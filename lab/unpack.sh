set -e; mkdir -p tool/test
cat > tool/check-tool.mjs <<'END-OF-FILE'
// Stands between a program and a system with an HTTP API, and forces failures by rules.json. See README.md.
// node check-tool.mjs        start (stand-in, or in between when rules.json names a target)
// node check-tool.mjs count  read the newest log
import http from 'node:http';
import https from 'node:https';
import zlib from 'node:zlib';
import { readFileSync, readdirSync, mkdirSync, appendFileSync, existsSync } from 'node:fs';

const FAILS = { // the extra fields each failure may have
  lost: [], slow: ['seconds'], cut: [], error500: ['body'], errorInOk: ['body'], twice: [], refuse: ['status', 'body'], wrong: ['set', 'replace'],
};
const NOT_PASSED_ON = ['errorInOk', 'refuse']; // the other system never sees these

const stop = text => { console.error('STOPPED: ' + text); process.exit(1); };
const readJson = file => { try { return JSON.parse(readFileSync(file, 'utf8')); } catch (e) { stop(`${file}: ${e.message}`); } };
const checkOn = (on, where) => { if (!/^(\*|[A-Z]+) [/*]/.test(on ?? '')) stop(`${where}: write "on" and "after" like "POST /orders" or "* /orders/*"`); };
const matches = (on, req) => {
  const [method, path] = on.split(' ');
  const url = path.includes('?') ? req.url : req.url.split('?')[0];
  return (method === '*' || method === req.method) && new RegExp('^' + path.split('*').map(p => p.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('.*') + '$').test(url);
};
const header = (raw, name) => { for (let i = 0; i < raw.length; i += 2) if (raw[i].toLowerCase() === name) return raw[i + 1]; };
const without = (raw, ...names) => raw.flatMap((h, i) => i % 2 || names.includes(h.toLowerCase()) ? [] : [h, raw[i + 1]]);
const toBytes = body => Buffer.from(typeof body === 'string' ? body : JSON.stringify(body));
const typeOf = body => typeof body !== 'string' ? 'application/json' : body.startsWith('<') ? 'text/xml' : 'text/plain';
const answer = (status, body) => ({ status, headers: ['Content-Type', typeOf(body)], body: toBytes(body) });
const parse = bytes => { try { return JSON.parse(bytes); } catch { return undefined; } };

const unpack = (bytes, encoding) => ({ gzip: zlib.gunzipSync, br: zlib.brotliDecompressSync, deflate: zlib.inflateSync })[encoding]?.(bytes) ?? bytes;
function text(bytes, encoding) { // for the log only
  try { return new TextDecoder('utf-8', { fatal: true }).decode(unpack(bytes, encoding)); }
  catch { return 'base64:' + bytes.toString('base64'); }
}

function count() {
  const file = existsSync('log') && readdirSync('log').filter(f => f.endsWith('.jsonl')).sort().at(-1);
  if (!file) stop('no log yet');
  const lines = readFileSync('log/' + file, 'utf8').trim().split('\n').map(l => JSON.parse(l));
  const start = lines.shift(), groups = new Map();
  lines.sort((a, b) => a.nr - b.nr);
  for (const l of lines) { const k = `${l.method} ${l.url} ${l.body}`; groups.set(k, [...groups.get(k) ?? [], l]); }
  console.log(`log/${file} (${start.mode})`);
  for (const [k, g] of groups) {
    console.log(`\n${k}\n  arrived ${g.length}x, handled by the other system ${g.reduce((n, l) => n + l.system.length, 0)}x`);
    for (const l of g) console.log(`  #${l.nr} ${l.time} ${l.key ? 'key ' + l.key + ' ' : ''}${l.rule ? 'RULE ' + l.rule : 'no rule'} -> caller got ${l.got}${l.gotBody ? ' ' + l.gotBody : ''}${l.warning ? '  <- ' + l.warning.toUpperCase() : ''}`);
  }
  console.log('');
  start.rules.forEach((r, i) => {
    const used = lines.filter(l => l.ruleNr === i + 1).length;
    console.log(`rule ${i + 1} ${JSON.stringify(r)}: used ${used}x${used ? '' : '  <- NOTHING WAS FORCED'}`);
  });
}

function start() {
  const config = readJson('rules.json'), rules = config.rules ?? [], target = config.target ? new URL(config.target) : null;
  for (const k of Object.keys(config)) if (!['target', 'rules'].includes(k)) stop(`rules.json: unknown "${k}"`);
  rules.forEach((r, i) => {
    const where = `rules.json, rule ${i + 1}`;
    if (!FAILS[r.fail]) stop(`${where}: "fail" must be one of ${Object.keys(FAILS).join(', ')}`);
    for (const k of Object.keys(r)) if (!['on', 'call', 'after', 'contains', 'fail', ...FAILS[r.fail]].includes(k)) stop(`${where}: unknown "${k}"`);
    checkOn(r.on, where); if (r.after) checkOn(r.after, where);
    if (r.call !== undefined && ![r.call].flat().every(n => Number.isInteger(n) && n > 0)) stop(`${where}: "call" is a number from 1, or a list of them`);
    if (r.fail === 'slow' && !(r.seconds > 0)) stop(`${where}: "slow" needs "seconds"`);
    if (r.fail === 'wrong' && !r.set && !r.replace) stop(`${where}: "wrong" needs "set" or "replace"`);
  });
  const answers = target ? [] : readJson('answers.json');
  answers.forEach((a, i) => checkOn(a.on, `answers.json, answer ${i + 1}`));

  const mode = target ? `in between, passes on to ${target.origin}` : 'stand-in, answers from answers.json';
  mkdirSync('log', { recursive: true });
  const log = `log/${new Date().toISOString().replace(/[:.]/g, '-')}.jsonl`;
  const write = o => appendFileSync(log, JSON.stringify(o) + '\n');
  write({ started: new Date().toISOString(), mode, target: target?.href, rules });

  const state = rules.map(() => ({ calls: 0, open: false })), handled = answers.map(() => 0), busy = new Map();
  let nr = 0;

  const pick = (req, body) => { // the first rule that applies; every rule counts its own calls
    let found = -1;
    rules.forEach((r, i) => {
      const s = state[i];
      if (matches(r.on, req) && (!r.contains || body.includes(r.contains)) && (!r.after || s.open)) {
        s.calls++;
        if (found < 0 && (r.call === undefined || [r.call].flat().includes(s.calls))) found = i;
      }
      if (r.after && matches(r.after, req)) s.open = true;
    });
    return found;
  };

  const standIn = (req, body) => {
    const i = answers.findIndex(a => matches(a.on, req));
    if (i < 0) return { ...answer(404, { error: `answers.json has no answer for ${req.method} ${req.url}` }), missing: true };
    const n = ++handled[i], sent = parse(body);
    const value = path => path === 'n' ? n : path.slice(5).split('.').reduce((o, k) => o?.[k], sent);
    const fill = v => typeof v === 'string' ? (/^\{body\.[\w.]+\}$/.test(v) ? value(v.slice(1, -1)) ?? null : v.replace(/\{(n|body\.[\w.]+)\}/g, (_, p) => value(p) ?? ''))
      : Array.isArray(v) ? v.map(fill) : v && typeof v === 'object' ? Object.fromEntries(Object.entries(v).map(([k, x]) => [k, fill(x)])) : v;
    return answer(answers[i].status ?? 200, fill(answers[i].body ?? ''));
  };

  const passOn = (req, body) => new Promise((resolve, reject) => {
    const headers = without(req.rawHeaders, 'host', 'connection', 'keep-alive', 'expect');
    const out = (target.protocol === 'https:' ? https : http).request({
      protocol: target.protocol, hostname: target.hostname, port: target.port, method: req.method,
      path: target.pathname.replace(/\/$/, '') + req.url, headers: ['Host', target.host, ...headers],
    }, res => {
      const parts = [];
      res.on('data', d => parts.push(d)).on('error', reject)
        .on('end', () => resolve({ status: res.statusCode, message: res.statusMessage, headers: without(res.rawHeaders, 'connection', 'keep-alive'), body: Buffer.concat(parts) }));
    });
    out.on('error', reject).end(body);
  });

  const server = http.createServer(async (req, res) => {
    const began = Date.now(), line = { nr: ++nr, time: new Date().toISOString(), method: req.method, url: req.url };
    const parts = []; let left = false;
    res.on('close', () => { left = !res.writableFinished; });
    try { for await (const d of req) parts.push(d); } catch { /* the caller stopped while sending */ }
    const body = Buffer.concat(parts), i = req.complete ? pick(req, body) : -1, rule = rules[i], fail = rule?.fail;
    Object.assign(line, { key: req.headers['idempotency-key'], body: text(body, req.headers['content-encoding']), ruleNr: i + 1 || undefined, rule: fail, system: [] });
    busy.set(line.nr, line);
    const done = (got, gotBody) => {
      if (!busy.delete(line.nr)) return;
      write({ ...line, got, gotBody, ms: Date.now() - began });
      console.log(`#${line.nr} ${line.method} ${line.url} ${fail ? 'RULE ' + fail : 'no rule'} -> caller got ${got}`);
    };
    if (!req.complete) return done('nothing: it stopped before the whole request was here');

    let a;
    try {
      for (let t = NOT_PASSED_ON.includes(fail) ? 0 : fail === 'twice' ? 2 : 1; t > 0; t--) {
        a = target ? await passOn(req, body) : standIn(req, body);
        if (!a.missing) line.system.push({ status: a.status, body: text(a.body, header(a.headers, 'content-encoding')) });
      }
    } catch (e) {
      line.targetError = e.code ?? e.message;
      a = answer(502, { error: `check-tool got no answer from the target: ${line.targetError}` });
    }

    if (fail === 'error500') a = answer(500, rule.body ?? { error: 'Internal Server Error' });
    if (fail === 'errorInOk') a = answer(200, rule.body ?? { success: false, error: 'Not saved' });
    if (fail === 'refuse') a = answer(rule.status ?? 409, rule.body ?? { error: 'Refused' });
    if (fail === 'wrong') {
      const packed = a.body, before = unpack(packed, header(a.headers, 'content-encoding')), json = rule.set && parse(before);
      a.body = before;
      if (json) {
        for (const [path, v] of Object.entries(rule.set)) {
          const keys = path.split('.'), last = keys.pop(), o = keys.reduce((x, k) => x?.[k], json);
          if (o && typeof o === 'object') o[last] = v;
        }
        a.body = toBytes(json);
      }
      for (const [from, to] of Object.entries(rule.replace ?? {})) a.body = toBytes(a.body.toString().replaceAll(from, to));
      if (before.equals(a.body)) { a.body = packed; line.warning = 'the rule changed nothing in this answer'; }
      else a.headers = without(a.headers, 'content-length', 'content-encoding', 'transfer-encoding', 'etag', 'content-md5', 'digest');
    }
    if (fail === 'slow') await new Promise(r => { const t = setTimeout(r, rule.seconds * 1000); res.on('close', () => { clearTimeout(t); r(); }); });

    if (left) return done(`nothing: it left after ${((Date.now() - began) / 1000).toFixed(1)} s, before the answer`);
    if (fail === 'lost') { req.socket.resetAndDestroy(); return done('nothing: connection closed without an answer'); }

    res.sendDate = !target;
    if (header(a.headers, 'content-length') === undefined && (fail === 'cut' || header(a.headers, 'transfer-encoding') === undefined) && req.method !== 'HEAD' && ![204, 304].includes(a.status))
      a.headers = [...without(a.headers, 'transfer-encoding'), 'Content-Length', String(a.body.length)];
    if (fail === 'cut') {
      const half = a.body.subarray(0, Math.floor(a.body.length / 2));
      res.writeHead(a.status, a.message, a.headers);
      res.flushHeaders();
      res.write(half, () => { req.socket.destroy(); done(`status ${a.status} and ${half.length} of ${a.body.length} bytes, then closed`, text(half)); });
      return;
    }
    res.on('close', () => res.writableFinished ? done(`status ${a.status}`, text(a.body, header(a.headers, 'content-encoding'))) : done('nothing or a part: it left during the answer'));
    res.writeHead(a.status, a.message, a.headers);
    res.end(a.body);
  });
  server.requestTimeout = 0;
  server.listen(8090, () => console.log(`Ready on http://localhost:8090 (${mode}), ${rules.length} rule(s), log in ${log}`));
  for (const s of ['SIGTERM', 'SIGINT']) process.on(s, () => {
    for (const l of busy.values()) write({ ...l, got: 'nothing yet: the tool was stopped' });
    process.exit(0);
  });
}

if (process.argv[2] === 'count') count(); else start();
END-OF-FILE
cat > tool/compose.yaml <<'END-OF-FILE'
services:
  tool:
    image: node:24-alpine
    init: true
    working_dir: /work
    volumes: [".:/work"]
    ports: ["127.0.0.1:8090:8090"]                      # only this machine can reach it
    extra_hosts: ["host.docker.internal:host-gateway"]  # a test system on this machine
    entrypoint: ["node", "check-tool.mjs"]
END-OF-FILE
cat > tool/answers.json <<'END-OF-FILE'
[
  { "on": "POST /orders", "status": 201, "body": { "orderId": "A-{n}", "product": "{body.product}", "quantity": "{body.quantity}" } },
  { "on": "DELETE /orders/*", "status": 200, "body": { "cancelled": true } },
  { "on": "GET /orders/*", "status": 200, "body": { "orderId": "A-1", "product": "P-10", "quantity": 2 } }
]
END-OF-FILE
cat > tool/rules.json <<'END-OF-FILE'
{
  "target": "",
  "rules": [
    { "on": "POST /orders", "call": 1, "fail": "lost" }
  ]
}
END-OF-FILE
cat > tool/test/target.mjs <<'END-OF-FILE'
// The "other system" of the test, a separate program with its own count: GET /hits gives every request it got.
import http from 'node:http';
import zlib from 'node:zlib';
let hits = [], orders = 0;
http.createServer(async (req, res) => {
  const parts = []; for await (const d of req) parts.push(d);
  const body = Buffer.concat(parts), json = (s, o) => res.writeHead(s, { 'Content-Type': 'application/json' }).end(JSON.stringify(o));
  if (req.url === '/hits') { json(200, hits); hits = []; orders = 0; return; }
  hits.push({ method: req.method, url: req.url, headers: req.rawHeaders, body: body.toString('base64') });
  const at = req.method + ' ' + req.url.split('?')[0];
  if (at === 'POST /orders') { const b = JSON.parse(body); return json(201, { orderId: 'A-' + ++orders, product: b.product, quantity: b.quantity }); }
  if (at.startsWith('DELETE /orders/')) return json(200, { cancelled: true });
  if (at === 'GET /orders/A-1') return json(200, { orderId: 'A-1', product: 'P-10', quantity: 2 });
  if (at === 'GET /xml') return res.writeHead(200, { 'Content-Type': 'text/xml', 'Content-Encoding': 'gzip' }).end(zlib.gzipSync('<order><price>12.50</price></order>'));
  if (at === 'GET /gzip') return res.writeHead(200, { 'Content-Type': 'text/plain', 'Content-Encoding': 'gzip', ETag: '"x1"' }).end(zlib.gzipSync('packed text'));
  if (at === 'GET /cookies') return res.writeHead(200, 'Fine', ['Set-Cookie', 'a=1', 'Set-Cookie', 'b=2', 'X-Mixed-Case', 'Yes', 'Content-Length', '2']).end('ok');
  if (at === 'GET /empty') return res.writeHead(204).end();
  if (at === 'GET /moved') return res.writeHead(302, { Location: '/orders/A-1' }).end();
  if (at === 'GET /chunks') { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.write('one '); setTimeout(() => res.end('two'), 50); return; }
  if (at === 'GET /binary') return res.writeHead(200, { 'Content-Type': 'application/octet-stream' }).end(Buffer.from([0, 255, 128, 10, 13]));
  if (at === 'PUT /echo') return res.writeHead(200, { 'Content-Type': 'application/octet-stream' }).end(body);
  json(404, { error: 'unknown' });
}).listen(9000, '0.0.0.0', () => console.log('target ready'));
END-OF-FILE
cat > tool/test/client.mjs <<'END-OF-FILE'
// Small Node client: plain fetch, no retries. In: {base, parallel, calls}. Out: what this program got, per call.
const { base, parallel, calls } = JSON.parse(process.argv[2]);
const call = async c => {
  const began = Date.now(); let status = 0, headers = [];
  const end = (outcome, body = Buffer.alloc(0)) => ({ outcome, status, headers, body: Buffer.from(body).toString('base64'), ms: Date.now() - began });
  try {
    const r = await fetch(base + c.path, { method: c.method, body: c.body, redirect: 'manual', signal: AbortSignal.timeout(c.timeoutMs ?? 10000), headers: { 'Idempotency-Key': 'k-1', ...c.body ? { 'Content-Type': 'application/json' } : {} } });
    status = r.status; headers = [...r.headers].map(([k, v]) => `${k}: ${v}`);
    return end('answer', await r.arrayBuffer());
  } catch (e) { return end(e.name === 'TimeoutError' ? 'timeout' : status ? 'cut' : 'no answer'); }
};
const out = [];
if (parallel) out.push(...await Promise.all(calls.map(call))); else for (const c of calls) out.push(await call(c));
console.log(JSON.stringify(out));
END-OF-FILE
cat > tool/test/mockserver-probe.sh <<'END-OF-FILE'
# Can MockServer do it with rule files alone? Prints what the client got and what the target got. No pass or fail.
docker run -d --name ms -p 127.0.0.1:1080:1080 --add-host host.docker.internal:host-gateway mockserver/mockserver:latest >/dev/null 2>&1
for i in $(seq 60); do curl -sf -X PUT localhost:1080/mockserver/status >/dev/null && break; sleep 1; done
curl -s -X PUT localhost:1080/mockserver/status; echo
curl -s localhost:9000/hits >/dev/null
try() {
  curl -s -X PUT localhost:1080/mockserver/reset
  curl -s -o /dev/null -w "PROBE $1: rule accepted %{http_code}\n" -X PUT localhost:1080/mockserver/expectation -d "{\"httpRequest\":{\"path\":\"/orders\"},\"httpForward\":{\"host\":\"host.docker.internal\",\"port\":9000},\"chaos\":$2}"
  curl -s -i --max-time 5 -X POST -d '{"product":"P-10","quantity":2}' localhost:1080/orders; e=$?; echo; echo "PROBE $1: curl exit $e"
  echo "PROBE $1: target got $(curl -s localhost:9000/hits | jq length)"
  echo "PROBE $1: recorded: $(curl -s -X PUT 'localhost:1080/mockserver/retrieve?type=REQUEST_RESPONSES' | jq -c .)"
}
try none '{}'
try drop '{"dropConnectionProbability":1.0}'
try truncate '{"truncateBodyAtFraction":0.5}'
try error500 '{"errorStatus":500,"errorProbability":1.0}'
docker rm -f ms >/dev/null
END-OF-FILE
sha256sum tool/check-tool.mjs tool/compose.yaml
