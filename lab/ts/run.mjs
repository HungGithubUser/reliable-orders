import { ToolLoopAgent, tool } from 'ai';
import { createOpenAI } from '@ai-sdk/openai';
import { z } from 'zod';
import { randomUUID } from 'node:crypto';
import { saveOrderTool } from './tool-with-key.mjs';
const B = 'http://127.0.0.1:5100', N = +process.env.N, M = process.env.M, entries = new Map();
const save_order = tool({
  description: 'Saves an order.',
  inputSchema: z.object({ ref: z.string() }),
  execute: async ({ ref }) => {
    entries.set(ref, (entries.get(ref) ?? 0) + 1);
    const fault = ref.split('-')[1], headers = { 'content-type': 'application/json' };
    if (fault === 'throwkey') headers['idempotency-key'] = ref;
    const r = await fetch(`${B}/orders`, { method: 'POST', headers, body: JSON.stringify({ ref }) });
    const j = await r.json();
    if (fault === 'throwall' || fault === 'throwkey' || (fault === 'throw1' && j.post === 1)) throw new Error('could not write the receipt');
    return j.result;
  },
});
const model = createOpenAI({ baseURL: `${B}/v1`, apiKey: 'none' }).chat('gpt-4.1');
const withKey = ref => /^(okk|lost1k|slow1k)$/.test(ref.split('-')[1]);
async function one(ref) {
  let end; const t = Date.now();
  try { const r = await new ToolLoopAgent({ model, tools: { save_order: withKey(ref) ? saveOrderTool(randomUUID()) : save_order } }).generate({ prompt: `Save the order ref=${ref}` }); end = `answer:${r.text}`; }
  catch (e) { end = `raised:${e.name}`; }
  const ms = Date.now() - t; await new Promise(r => setTimeout(r, 2000));
  const s = await (await fetch(`${B}/stats?ref=${ref}`)).json();
  console.log('RUN|' + JSON.stringify({ ref, ...s, entries: withKey(ref) ? null : entries.get(ref) ?? 0, end, ms }));
}
for (const f of process.env.FAULTS.split(' ')) await Promise.all(['once', 'again'].flatMap(p => Array.from({ length: N }, (_, i) => one(`aisdk-${f}-${p}-m${M}-${i}`))));
