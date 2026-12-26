import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import pg from 'pg';
import { buildApp } from '../../src/app.ts';
import type { ChatMessage, Model, ModelRequest, TextBlock, ToolResultBlock, ToolUseBlock } from '../../src/model.ts';
import { PlanningClient } from '../../src/planningClient.ts';
import { PlanningStandIn } from './planningStandIn.ts';

export const databaseUrl = process.env.DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/postgres';
export const RUNS = Number(process.env.RUNS ?? 3);

export type Blocks = (TextBlock | ToolUseBlock)[];
export const say = (text: string): Blocks => [{ type: 'text', text }];
let calls = 0;
export const use = (name: string, input: unknown): ToolUseBlock => ({ type: 'tool_use', id: `call-${++calls}`, name, input });
export const book = (change: Record<string, unknown> = {}): Blocks => [
  use('book_visit', { applianceId: 'WASH-1', date: '2026-07-16', window: 'morning', note: 'Does not drain.', ...change }),
];

export function toolResults(messages: ChatMessage[]): ToolResultBlock[] {
  return messages.flatMap((m) => (m.role === 'user' ? m.content : [])).filter((b) => b.type === 'tool_result');
}

export type World = {
  planning: PlanningStandIn;
  db: pg.Pool;
  send(text: string, messageId?: string, customerId?: string): Promise<{ code: number; reply: string }>;
};

type Setup = { model: (request: ModelRequest) => Blocks | Promise<Blocks>; now?: string; planningIsDown?: boolean };

export async function emptyDatabase(db: pg.Pool): Promise<void> {
  await db.query('drop table if exists bookings, handovers, messages, appliances');
  await db.query(readFileSync(new URL('../../schema.sql', import.meta.url), 'utf8'));
  await db.query(`insert into appliances values ('WASH-1', 'anna', 'washing machine'), ('OVEN-1', 'anna', 'oven'), ('WASH-2', 'bram', 'washing machine')`);
}

export async function withWorld(setup: Setup, act: (world: World) => Promise<void>): Promise<void> {
  const db = new pg.Pool({ connectionString: databaseUrl });
  const planning = new PlanningStandIn();
  const url = await planning.start();
  if (setup.planningIsDown) await planning.stop();
  const model: Model = { answer: async (request) => setup.model(request) };
  const now = new Date(setup.now ?? '2026-07-14T10:00:00Z');
  const app = buildApp({ db, model, planning: new PlanningClient(url, 250), now: () => now });
  let sent = 0;
  try {
    await emptyDatabase(db);
    await act({
      planning,
      db,
      async send(text, messageId = `m-${++sent}`, customerId = 'anna') {
        const response = await app.inject({
          method: 'POST',
          url: '/conversations/c-1/messages',
          headers: { 'x-customer-id': customerId },
          payload: { messageId, text },
        });
        return { code: response.statusCode, reply: (response.json() as { reply?: string }).reply ?? '' };
      },
    });
  } finally {
    planning.release();
    await app.close();
    if (!setup.planningIsDown) await planning.stop();
    await db.end();
  }
}

// Runs one situation RUNS times, prints how often it went wrong, and fails if it ever did.
export async function forced(finding: string, once: () => Promise<string | null>): Promise<void> {
  const problems = new Map<string, number>();
  let wrong = 0;
  for (let run = 0; run < RUNS; run++) {
    const problem = await once();
    if (problem === null) continue;
    wrong++;
    problems.set(problem, (problems.get(problem) ?? 0) + 1);
  }
  const details = [...problems].map(([problem, times]) => `${problem} (${times}x)`).join('; ');
  console.log(`RESULT ${finding}: wrong in ${wrong} of ${RUNS} runs${details && `: ${details}`}`);
  assert.equal(wrong, 0, `${finding}: ${details}`);
}

export async function until(condition: () => boolean | Promise<boolean>, what: string, ms = 5000): Promise<void> {
  const end = Date.now() + ms;
  while (!(await condition())) {
    if (Date.now() > end) throw new Error(`waited ${ms} ms for: ${what}`);
    await new Promise((done) => setTimeout(done, 5));
  }
}
