import { test } from 'node:test';
import { book, forced, say, toolResults, withWorld } from './support/world.ts';

const name = 'F6 the booking fails, but the assistant writes that it worked';
test(name, () =>
  forced(name, async () => {
    let problem: string | null = null;
    await withWorld(
      { planningIsDown: true, model: ({ messages }) => (toolResults(messages).length ? say('All set! Your visit is booked for Thursday morning.') : book()) },
      async ({ db, send }) => {
        const { reply } = await send('Thursday morning is fine.');
        const { rows } = await db.query('select status from bookings');
        if (rows[0]?.status !== 'failed') problem = `unexpected status ${rows[0]?.status}`;
        else if (!/no visit has been booked/i.test(reply)) problem = `our status "failed", customer told only: "${reply}"`;
      },
    );
    return problem;
  }));
