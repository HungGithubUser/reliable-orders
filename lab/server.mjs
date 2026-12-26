// MCP server with one tool. It waits, then saves one order (counted in memory).
// /mcp = createMcpHandler with its defaults (serves both protocol versions). /stateful = 2025-11-25 with sessions.
// /transport = one NodeStreamableHTTPServerTransport per request, as in the README of the node package. /v1 = the same with SDK 1.x.
import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';
import { createMcpHandler, McpServer } from '@modelcontextprotocol/server';
import { NodeStreamableHTTPServerTransport, toNodeHandler } from '@modelcontextprotocol/node';
import { McpServer as McpServerV1 } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StreamableHTTPServerTransport as TransportV1 } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { z } from 'zod';

const port = Number(process.argv[2]);
const t0 = Date.now();
const log = (o) => console.log('SRV ' + JSON.stringify({ t: Date.now() - t0, ...o }));
const stats = new Map();
const shape = { orderKey: z.string(), ms: z.number(), mode: z.string() };
const of = (key) => {
  if (!stats.has(key)) stats.set(key, { starts: 0, saves: 0, running: 0, cancelled: 0, signalled: 0, posts: [] });
  return stats.get(key);
};

function makeServer(Type = McpServer) {
  const server = new Type({ name: 'orders', version: '1.0.0' });
  server.registerTool('place_order', {
    description: 'Saves one order after a slow step.',
    inputSchema: Type === McpServer ? z.object(shape) : shape,
  }, async ({ orderKey, ms, mode }, ctx) => {
    const s = of(orderKey);
    const run = ++s.starts;
    s.running++;
    const signal = ctx.mcpReq?.signal ?? ctx.signal;
    let open = true;
    signal.addEventListener('abort', () => { if (!open) return; s.signalled++; log({ ev: 'tool-signal', key: orderKey, run }); }, { once: true });
    log({ ev: 'tool-start', key: orderKey, run, id: ctx.mcpReq?.id ?? ctx.requestId });
    try {
      await new Promise((resolve, reject) => {
        const timer = setTimeout(resolve, ms);
        if (mode === 'obey') signal.addEventListener('abort', () => { clearTimeout(timer); reject(new Error('cancelled')); }, { once: true });
      });
      s.saves++;
      log({ ev: 'tool-saved', key: orderKey, run, signalAborted: signal.aborted });
      return { content: [{ type: 'text', text: `saved ${orderKey} run ${run}` }] };
    } catch (e) {
      s.cancelled++;
      log({ ev: 'tool-cancelled', key: orderKey, run });
      throw e;
    } finally {
      open = false;
      s.running--;
    }
  });
  return server;
}

const handler = toNodeHandler(createMcpHandler(() => makeServer()));
const sessions = new Map();
async function stateful(req, res, body) {
  let transport = sessions.get(req.headers['mcp-session-id']);
  if (!transport) {
    transport = new NodeStreamableHTTPServerTransport({
      sessionIdGenerator: () => randomUUID(),
      onsessioninitialized: (id) => { sessions.set(id, transport); },
    });
    await makeServer().connect(transport);
  }
  await transport.handleRequest(req, res, body);
}

const perRequest = (Transport, Type) => async (req, res, body) => {
  const transport = new Transport({ sessionIdGenerator: undefined });
  await makeServer(Type).connect(transport);
  await transport.handleRequest(req, res, body);
};
const routes = { '/stateful': stateful, '/transport': perRequest(NodeStreamableHTTPServerTransport, McpServer), '/v1': perRequest(TransportV1, McpServerV1) };

createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/stats') {
    const out = {};
    for (const [k, v] of stats) if (k.startsWith(url.searchParams.get('prefix'))) out[k] = v;
    res.setHeader('content-type', 'application/json');
    return res.end(JSON.stringify(out));
  }
  let body;
  if (req.method === 'POST') {
    const chunks = [];
    for await (const c of req) chunks.push(c);
    body = JSON.parse(Buffer.concat(chunks).toString());
  }
  const start = Date.now();
  const key = body?.params?.arguments?.orderKey ?? '-';
  const post = { id: body?.id, method: body?.method ?? req.method, pv: req.headers['mcp-protocol-version'] ?? '-', at: start - t0, firstByteMs: -1, closedEarly: false };
  if (key !== '-') of(key).posts.push(post);
  log({ ev: 'recv', key, ...post });
  // writeHead alone does not send anything in Node; the first write, end or flush does.
  for (const name of ['write', 'end', 'flushHeaders']) {
    const original = res[name].bind(res);
    res[name] = (...args) => { if (post.firstByteMs < 0 && !res.destroyed) post.firstByteMs = Date.now() - start; return original(...args); };
  }
  res.on('close', () => {
    post.closedEarly = !res.writableFinished;
    log({ ev: 'done', key, id: post.id, method: post.method, status: res.statusCode, type: res.getHeader('content-type'), firstByteMs: post.firstByteMs, endMs: Date.now() - start, closedEarly: post.closedEarly });
  });
  try {
    await (routes[url.pathname] ?? handler)(req, res, body);
  } catch (e) {
    log({ ev: 'handler-error', key, error: String(e) });
    if (!res.headersSent) res.writeHead(500);
    res.end();
  }
}).listen(port, '127.0.0.1', () => log({ ev: 'listening', port }));
