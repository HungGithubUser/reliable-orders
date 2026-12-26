import { test } from 'node:test';
import { book, forced, say, toolResults, withWorld } from './support/world.ts';

const name = 'F3 the planning system refuses with an error inside a 200 answer';
test(name, () =>
  forced(name, async () => {
    let problem: string | null = null;
    const model = ({ messages }: Parameters<Parameters<typeof withWorld>[0]['model']>[0]) => {
      const result = toolResults(messages).at(-1);
      if (!result) return book();
      return say(result.is_error ? 'I could not book the visit.' : 'Your visit is booked.');
    };
    await withWorld({ model }, async ({ planning, db, send }) => {
      planning.behaviour = 'refuse';
      const { reply } = await send('Thursday morning is fine.');
      const { rows } = await db.query('select status, planning_number from bookings');
      if (rows[0]?.status === 'booked' || reply === 'Your visit is booked.') {
        problem = `${planning.visits.length} visits in the planning system, our status "${rows[0]?.status}" with number ${rows[0]?.planning_number}, customer told: "${reply}"`;
      }
    });
    return problem;
  }));
