import { test } from 'node:test';
import { book, forced, say, toolResults, withWorld } from './support/world.ts';

const name = 'F7 the customer writes "tomorrow" at 00:30 in Amsterdam';
test(name, () =>
  forced(name, async () => {
    let problem: string | null = null;
    // Reads today's date from the prompt and adds one day, as a model would.
    const model = ({ system, messages }: Parameters<Parameters<typeof withWorld>[0]['model']>[0]) => {
      if (toolResults(messages).length) return say('Your visit is booked for tomorrow morning.');
      const day = new Date(`${/Today is (\d{4}-\d\d-\d\d)/.exec(system)![1]}T00:00:00Z`);
      day.setUTCDate(day.getUTCDate() + 1);
      return book({ date: day.toISOString().slice(0, 10) });
    };
    await withWorld({ model, now: '2026-07-14T22:30:00Z' }, async ({ planning, send }) => {
      await send('Can someone come tomorrow morning?'); // in Amsterdam it is 15 July, 00:30
      if (planning.visits[0]?.date !== '2026-07-16') problem = `booked for ${planning.visits[0]?.date}, not for 2026-07-16`;
    });
    return problem;
  }));
