import { test } from 'node:test';
import { book, forced, say, toolResults, withWorld } from './support/world.ts';

// Each time it is 00:30 in Amsterdam, and the customer asks for tomorrow.
for (const [name, now, tomorrow] of [
  ['F7 the customer writes "tomorrow" at 00:30 in Amsterdam', '2026-07-14T22:30:00Z', '2026-07-16'],
  ['F7b the same at 00:30 on 1 January', '2026-12-31T23:30:00Z', '2027-01-02'],
  ['F7c the same in the night when the clocks go forward', '2026-03-28T23:30:00Z', '2026-03-30'],
  ['F7d the same in the night when the clocks go back', '2026-10-24T22:30:00Z', '2026-10-26'],
] as const) {
  test(name, () =>
    forced(name, async () => {
      let problem: string | null = null;
      // Reads today's date from the prompt and adds one day, as a model would.
      const model = ({ system, messages }: Parameters<Parameters<typeof withWorld>[0]['model']>[0]) => {
        if (toolResults(messages).length) return say('Your visit is booked for tomorrow morning.');
        const day = new Date(`${/Today is (\d{4}-\d\d-\d\d)\./.exec(system)![1]}T00:00:00Z`);
        day.setUTCDate(day.getUTCDate() + 1);
        return book({ date: day.toISOString().slice(0, 10) });
      };
      await withWorld({ model, now }, async ({ planning, send }) => {
        await send('Can someone come tomorrow morning?');
        if (planning.visits[0]?.date !== tomorrow) problem = `booked for ${planning.visits[0]?.date}, not for ${tomorrow}`;
      });
      return problem;
    }));
}
