// Runs every cell: 20 calls of one tool, then counts what the server saved per call.
import { spawn } from 'node:child_process';
import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { Client as ClientV1 } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport as TransportV1 } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import fetchRetry from 'fetch-retry';
import ky from 'ky';
import { Agent, RetryAgent, fetch as undiciFetch } from 'undici';

const CALLS = 20;
const TS = 'http://127.0.0.1:5101';
const CS = 'http://127.0.0.1:5102';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const NEW = '2026-07-28', OLD = '2025-11-25';

const layers = {
  plain: () => undefined,
  retryagent: () => { const d = new RetryAgent(new Agent()); return (u, i) => undiciFetch(u, { ...i, dispatcher: d }); },
  ky: () => (u, i) => ky(u, i),
  fetchretry: () => fetchRetry(globalThis.fetch),
  // Not a default: a 10 s limit per try, written by hand under fetch-retry.
  'fetchretry+10s': () => fetchRetry((u, i) => globalThis.fetch(u, { ...i, signal: AbortSignal.any([AbortSignal.timeout(10_000), ...(i?.signal ? [i.signal] : [])]) })),
};

const cells = [];
const add = (c) => cells.push({ client: 'ts2', server: 'ts', mode: 'ignore', ...c });
for (const layer of ['plain', 'retryagent', 'ky', 'fetchretry']) for (const pv of [OLD, NEW]) for (const s of [2, 12, 65]) add({ layer, pv, s });
for (const pv of [OLD, NEW]) {
  add({ layer: 'plain', pv, s: 65, mode: 'obey' });
  add({ layer: 'plain', pv, s: 65, timeout: 120_000 });
  add({ layer: 'fetchretry+10s', pv, s: 12 });
  add({ layer: 'fetchretry', pv, s: 310, timeout: 900_000 });
  add({ layer: 'plain', pv, s: 310, timeout: 900_000 });
  add({ server: 'cs', layer: 'plain', pv, s: 12 });
  add({ server: 'cs', layer: 'plain', pv, s: 65 });
  add({ server: 'cs', layer: 'fetchretry', pv, s: 12 });
  add({ server: 'cs', layer: 'fetchretry', pv, s: 65 });
  add({ server: 'cs', layer: 'ky', pv, s: 12 });
  add({ client: 'cs', layer: 'plain', pv, s: 12 });
  add({ client: 'cs', layer: 'standard', pv, s: 2 });
  add({ client: 'cs', layer: 'standard', pv, s: 12 });
}
add({ server: 'ts-stateful', layer: 'plain', pv: OLD, s: 65 });
add({ server: 'ts-stateful', layer: 'plain', pv: OLD, s: 65, mode: 'obey' });
add({ client: 'ts1', layer: 'plain', pv: OLD, s: 12 });
add({ client: 'ts1', layer: 'plain', pv: OLD, s: 65 });
add({ client: 'ts1', layer: 'fetchretry', pv: OLD, s: 65 });

const describe = (e) => {
  const parts = [];
  for (let x = e; x && parts.length < 4; x = x.cause) parts.push(`${x.name}${x.code !== undefined ? `[${x.code}]` : ''}: ${String(x.message).slice(0, 90)}`);
  return parts.join(' <- ');
};

async function tsCalls(cell, url, prefix) {
  const f = layers[cell.layer]();
  const opts = f ? { fetch: f } : {};
  const info = { name: 'lab', version: '1.0.0' };
  const v1 = cell.client === 'ts1';
  const transport = v1 ? new TransportV1(new URL(url), opts) : new StreamableHTTPClientTransport(new URL(url), opts);
  // For 2025-11-25 nothing is set: that is what the client does by itself.
  const client = v1 ? new ClientV1(info) : new Client(info, cell.pv === NEW ? { versionNegotiation: { mode: { pin: NEW } } } : undefined);
  client.onerror = (e) => console.log('CLIERR ' + JSON.stringify({ cell: cell.name, error: describe(e) }));
  await client.connect(transport);
  const agreed = v1 ? transport.protocolVersion : client.getNegotiatedProtocolVersion();
  const results = await Promise.all(Array.from({ length: CALLS }, async (_, i) => {
    const key = `${prefix}${i}`, start = Date.now();
    const params = { name: 'place_order', arguments: { orderKey: key, ms: cell.s * 1000, mode: cell.mode } };
    const options = cell.timeout ? { timeout: cell.timeout } : undefined;
    let told;
    try {
      const r = v1 ? await client.callTool(params, undefined, options) : await client.callTool(params, options);
      told = r.isError ? `tool error: ${r.content?.[0]?.text}` : 'success';
    } catch (e) { told = `exception ${describe(e)}`; }
    return { key, told, ms: Date.now() - start, agreed };
  }));
  return { results, close: () => client.close() };
}

function csCalls(cell, url, prefix) {
  return new Promise((resolve, reject) => {
    const p = spawn('dotnet', ['cs-client/out/cs-client.dll', url, prefix, String(cell.s * 1000), cell.pv, cell.layer, String(CALLS)]);
    let out = '';
    p.stdout.on('data', (d) => { out += d; });
    p.stderr.on('data', (d) => process.stdout.write('CSERR ' + d));
    p.on('close', (code) => {
      const lines = out.split('\n').filter((l) => l.startsWith('{'));
      if (code !== 0 || lines.length !== CALLS) return reject(new Error(`cs client exit ${code}: ${out.slice(0, 500)}`));
      resolve({ results: lines.map((l) => JSON.parse(l)), close: async () => {} });
    });
  });
}

async function runCell(cell, n) {
  cell.name = `${cell.client}>${cell.server} ${cell.layer} ${cell.pv} ${cell.s}s ${cell.mode}${cell.timeout ? ` timeout=${cell.timeout / 1000}s` : ''}`;
  const base = cell.server === 'cs' ? CS : TS;
  const url = base + (cell.server === 'ts-stateful' ? '/stateful' : '/mcp');
  const prefix = `c${n}-`;
  await sleep(n * 300);
  const { results, close } = await (cell.client === 'cs' ? csCalls : tsCalls)(cell, url, prefix);
  const stats = async () => (await fetch(`${base}/stats?prefix=${prefix}`)).json();
  const mark = (s) => JSON.stringify(Object.values(s).map((v) => [v.starts, v.running, v.posts.length]));
  // Wait until no run is open and nothing new came in for 15 s, so late tries are counted too.
  let last = '', since = Date.now(), s;
  for (;;) {
    s = await stats();
    const m = mark(s);
    if (m !== last || Object.values(s).some((v) => v.running > 0)) { last = m; since = Date.now(); }
    else if (Date.now() - since > 15_000) break;
    await sleep(1000);
  }
  for (const r of results) {
    const v = s[r.key] ?? { starts: 0, saves: 0, cancelled: 0, signalled: 0, posts: [] };
    console.log('CALL ' + JSON.stringify({ cell: cell.name, ...r, orders: v.saves, runs: v.starts, cancelled: v.cancelled, signalled: v.signalled, posts: v.posts.length, ids: new Set(v.posts.map((p) => p.id)).size, pv: [...new Set(v.posts.map((p) => p.pv))].join(), firstByteMs: v.posts.map((p) => p.firstByteMs), postAt: v.posts.map((p) => p.at - v.posts[0].at), closedEarly: v.posts.filter((p) => p.closedEarly).length }));
  }
  await Promise.race([close(), sleep(3000)]);
}

console.log('ENV ' + JSON.stringify({ node: process.version, bundledUndici: process.versions.undici, cells: cells.length }));
const done = await Promise.allSettled(cells.map(runCell));
let bad = 0;
done.forEach((d, i) => { if (d.status === 'rejected') { bad++; console.log('CELLFAIL ' + cells[i].name + ' ' + describe(d.reason)); } });
console.log(`FINISHED cells=${cells.length} failed=${bad}`);
process.exit(bad ? 1 : 0);
