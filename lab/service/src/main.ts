import { readFileSync } from 'node:fs';
import pg from 'pg';
import { buildApp } from './app.ts';
import type { Deps } from './deps.ts';
import { PlanningClient } from './planningClient.ts';
import { savedAnswers } from './savedAnswers.ts';

function setting(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is not set`);
  return value;
}

const deps: Deps = {
  db: new pg.Pool({ connectionString: setting('DATABASE_URL') }),
  model: savedAnswers(setting('SAVED_ANSWERS')),
  planning: new PlanningClient(setting('PLANNING_URL'), Number(process.env.PLANNING_TIMEOUT_MS ?? 10_000)),
  now: () => new Date(),
};

await deps.db.query(readFileSync(new URL('../schema.sql', import.meta.url), 'utf8'));
const app = buildApp(deps);
await app.listen({ host: '0.0.0.0', port: Number(process.env.PORT ?? 3000) });

process.once('SIGTERM', async () => {
  await app.close();
  await deps.db.end();
});
