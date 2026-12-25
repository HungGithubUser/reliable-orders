import { test } from 'node:test';
import { book, forced, say, toolResults, withWorld } from './support/world.ts';

// Only for the code with all fixes: the fixes for F1 and F6 must agree on what the customer reads.
const name = 'ALL nobody knows whether the visit was saved: the customer is not told yes or no';
test(name, () =>
  forced(name, async () => {
    let problem: string | null = null;
    await withWorld({ model: ({ messages }) => (toolResults(messages).length ? say('One moment.') : book()) }, async ({ planning, db, send }) => {
      planning.behaviour = 'allSilent';
      const { reply } = await send('Thursday morning is fine.');
      const { rowCount } = await db.query('select 1 from handovers');
      if (rowCount !== 1 || !reply.includes('a colleague checks') || reply.includes('no visit')) problem = `${rowCount} handovers, "${reply}"`;
    });
    return problem;
  }));
