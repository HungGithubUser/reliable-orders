import { test } from 'node:test';
import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import { PlanningStandIn } from './support/planningStandIn.ts';
import { databaseUrl, emptyDatabase, forced, until } from './support/world.ts';

const PORT = 3999;
const url = `http://127.0.0.1:${PORT}/conversations/c-1/messages`;

async function startService(planningUrl: string): Promise<ChildProcess> {
  const child = spawn(process.execPath, [fileURLToPath(new URL('../src/main.ts', import.meta.url))], {
    stdio: 'ignore',
    env: {
      ...process.env,
      DATABASE_URL: databaseUrl,
      PLANNING_URL: planningUrl,
      PORT: String(PORT),
      SAVED_ANSWERS: fileURLToPath(new URL('../answers/book.json', import.meta.url)),
      RECOVER_AFTER_MS: '500', // used by the fix only
    },
  });
  await until(() => fetch(url).then(() => true, () => false), 'the service to start', 15_000);
  return child;
}

async function kill(child: ChildProcess): Promise<void> {
  const exit = once(child, 'exit');
  child.kill('SIGKILL');
  await exit;
}

const send = () =>
  fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'x-customer-id': 'anna' },
    body: JSON.stringify({ messageId: 'm-1', text: 'Thursday 16 July, in the morning.' }),
  });

const STUCK = '00000000-0000-4000-8000-000000000001';

for (const [name, olderBookingIsStuck] of [
  ['F4 the service is killed after the planning system saved the visit', false],
  ['F4b the same, while the look-up of an older open booking is refused', true],
] as const) {
 test(name, () =>
  forced(name, async () => {
    const db = new pg.Pool({ connectionString: databaseUrl });
    const planning = new PlanningStandIn();
    const planningUrl = await planning.start();
    let child: ChildProcess | undefined;
    try {
      await emptyDatabase(db);
      if (olderBookingIsStuck) {
        await db.query(
          `insert into bookings (id, conversation_id, customer_id, appliance_id, visit_date, time_window, note, status, created_at)
           values ($1, 'c-0', 'anna', 'OVEN-1', '2099-07-17', 'morning', 'No heat.', 'requested', now() - interval '1 hour')`,
          [STUCK],
        );
        planning.lookUpRefusedFor.add(STUCK);
      }
      child = await startService(planningUrl);
      planning.behaviour = 'hold';
      const lost = send().catch(() => null);
      await until(() => planning.visits.length === 1, 'the visit');
      await kill(child);
      await lost;
      planning.release();

      child = await startService(planningUrl);
      let code = 0;
      const end = Date.now() + 4000;
      while (code !== 200 && Date.now() < end) {
        await new Promise((done) => setTimeout(done, 200));
        code = (await send()).status;
      }
      const { rows } = await db.query(`select status from bookings where conversation_id = 'c-1'`);
      const visits = planning.visits.length;
      if (code === 200 && visits === 1 && rows.length === 1 && rows[0].status === 'booked') return null;
      return `${visits} visit in the planning system, our status "${rows[0]?.status}", the customer's message still answered with ${code} 4 seconds after the restart`;
    } finally {
      if (child && child.exitCode === null && child.signalCode === null) await kill(child);
      await planning.stop();
      await db.end();
    }
  }));
}
