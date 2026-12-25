import { test } from 'node:test';
import { book, forced, say, toolResults, withWorld } from './support/world.ts';

const long = 'Washing machine does not drain and leaves water in the drum. Second floor. Gate code 4471.';
const short = 'Does not drain, 2nd floor gate code 4471'; // 40 characters

const name = 'F5 the planning system cuts a long note';
test(name, () =>
  forced(name, async () => {
    let problem: string | null = null;
    const model = ({ messages }: Parameters<Parameters<typeof withWorld>[0]['model']>[0]) => {
      const results = toolResults(messages);
      const last = results.at(-1);
      if (!last) return book({ note: long });
      if (last.is_error && results.length === 1) return book({ note: short });
      return say(last.is_error ? 'I could not book the visit.' : 'Your visit is booked, the technician has your gate code.');
    };
    await withWorld({ model }, async ({ planning, send }) => {
      const { reply } = await send('Thursday morning. The gate code is 4471.');
      const note = planning.visits[0]?.note;
      if (planning.visits.length !== 1 || !note?.includes('4471')) {
        problem = `the technician sees "${note}", customer told: "${reply}"`;
      }
    });
    return problem;
  }));
