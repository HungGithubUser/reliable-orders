import { test } from 'node:test';
import { book, forced, say, toolResults, withWorld } from './support/world.ts';
import type { ModelRequest } from '../src/model.ts';

// Tries once more after an error, then reports what the tool said.
function triesAgain({ messages }: ModelRequest) {
  const results = toolResults(messages);
  const last = results.at(-1);
  if (!last || (last.is_error && results.length < 2)) return book();
  return say(last.is_error ? 'I could not confirm the visit.' : 'Your visit is booked.');
}

for (const [name, behaviour] of [
  ['F1a the answer is lost, the assistant tries again', 'saveThenSilent'],
  ['F1b the answer is lost and a look-up gets no answer either', 'allSilent'],
] as const) {
  test(name, () =>
    forced(name, async () => {
      let problem: string | null = null;
      await withWorld({ model: triesAgain }, async ({ planning, send }) => {
        planning.behaviour = behaviour;
        const { code, reply } = await send('Thursday morning is fine.');
        if (code !== 200) problem = `the customer got error ${code}`;
        else if (planning.visits.length !== 1) problem = `${planning.visits.length} visits in the planning system, customer told: "${reply}"`;
      });
      return problem;
    }));
}

for (const [name, behaviour] of [
  ['F1d the answer starts with 200, but its body never arrives', 'saveThenHalf'],
  ['F1e the visit is saved, but the answer is a page that is not JSON', 'saveThenHtml'],
] as const) {
  test(name, () =>
    forced(name, async () => {
      let problem: string | null = null;
      await withWorld({ model: triesAgain }, async ({ planning, send }) => {
        planning.behaviour = behaviour;
        let { code, reply } = await send('Thursday morning is fine.', 'm-1');
        if (code === 500) ({ code, reply } = await send('Thursday morning is fine.', 'm-1')); // the widget sends it again
        if (planning.visits.length !== 1) problem = `${planning.visits.length} visits in the planning system, the customer got ${code === 200 ? `"${reply}"` : `error ${code}`}`;
        else if (code !== 200) problem = `the customer got error ${code}`;
      });
      return problem;
    }));
}

const otherName = 'F1f the answer is lost, and the look-up calls the visit number "number"';
test(otherName, () =>
  forced(otherName, async () => {
    let problem: string | null = null;
    await withWorld({ model: triesAgain }, async ({ planning, db, send }) => {
      planning.behaviour = 'saveThenSilent';
      planning.lookUpForm = 'number';
      const { reply } = await send('Thursday morning is fine.');
      const { rows } = await db.query(`select 1 from bookings where status = 'booked' and planning_number is null`);
      if (planning.visits.length !== 1) problem = `${planning.visits.length} visits in the planning system, customer told: "${reply}"`;
      else if (rows.length) problem = `our status "booked" with number null, customer told: "${reply}"`;
    });
    return problem;
  }));

const again = 'F1c the answer is lost, the customer asks again in the next message';
test(again, () =>
  forced(again, async () => {
    let problem: string | null = null;
    const model = ({ messages }: ModelRequest) => {
      const last = messages.at(-1)!;
      const result = last.role === 'user' && last.content.find((block) => block.type === 'tool_result');
      if (!result) return book();
      return say(result.is_error ? 'I could not confirm the visit.' : 'Your visit is booked.');
    };
    await withWorld({ model }, async ({ planning, send }) => {
      planning.behaviour = 'allSilent';
      await send('Thursday morning is fine.');
      planning.behaviour = 'answer';
      await send('Please try again.');
      if (planning.visits.length !== 1) problem = `${planning.visits.length} visits in the planning system`;
    });
    return problem;
  }));
