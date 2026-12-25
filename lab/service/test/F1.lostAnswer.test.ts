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
