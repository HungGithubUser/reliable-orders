import { test } from 'node:test';
import { book, forced, say, toolResults, use, withWorld, type Blocks } from './support/world.ts';
import type { ModelRequest } from '../src/model.ts';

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

// One visit is booked and one fails. The customer must read which one failed, and nothing against the one that is booked.
const oven = () => use('book_visit', { applianceId: 'OVEN-1', date: '2025-07-16', window: 'morning', note: 'No heat.' }); // a day in the past
const cases: [string, Blocks[]][] = [
  ['F6b a first visit is booked, a later one fails, the assistant writes that both worked', [book(), [oven()]]],
  ['F6c two visits in one answer, one fails, the assistant writes that both worked', [[...book(), oven()]]],
];
for (const [mixed, rounds] of cases) {
  test(mixed, () =>
    forced(mixed, async () => {
      let problem: string | null = null;
      // Answer n is given after n tool results.
      const model = ({ messages }: ModelRequest) => rounds[toolResults(messages).length] ?? say('Both visits are booked.');
      await withWorld({ model }, async ({ planning, send }) => {
        const { reply } = await send('The washing machine and the oven, please.');
        const added = reply.replace('Both visits are booked.', '').trim();
        if (planning.visits.length !== 1) problem = `${planning.visits.length} visits in the planning system`;
        else if (!/no visit has been booked for OVEN-1/.test(added) || added.includes('WASH-1') || added.includes('this request')) {
          problem = `washing machine booked, oven not, customer told: "${reply.replaceAll('\n\n', ' / ')}"`;
        }
      });
      return problem;
    }));
}
