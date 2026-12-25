import { test } from 'node:test';
import { book, forced, say, toolResults, until, withWorld } from './support/world.ts';

const modelFails = 'F2a the model fails after the booking, the widget sends the message again';
test(modelFails, () =>
  forced(modelFails, async () => {
    let problem: string | null = null;
    let modelIsDown = true;
    const model = ({ messages }: Parameters<Parameters<typeof withWorld>[0]['model']>[0]) => {
      if (toolResults(messages).length === 0) return book();
      if (modelIsDown) throw new Error('the model service answered 529');
      return say('Your visit is booked.');
    };
    await withWorld({ model }, async ({ planning, send }) => {
      const first = await send('Thursday morning is fine.', 'm-1');
      modelIsDown = false;
      const second = await send('Thursday morning is fine.', 'm-1');
      if (first.code !== 500 || second.code !== 200) problem = `unexpected codes ${first.code} and ${second.code}`;
      else if (planning.visits.length !== 1) problem = `${planning.visits.length} visits in the planning system`;
    });
    return problem;
  }));

const twoMessages = 'F2b a second message arrives while the first one is still being booked';
test(twoMessages, () =>
  forced(twoMessages, async () => {
    let problem: string | null = null;
    await withWorld({ model: ({ messages }) => (toolResults(messages).length ? say('Done.') : book()) }, async ({ planning, send }) => {
      planning.behaviour = 'hold';
      const first = send('Thursday morning is fine.');
      await until(() => planning.visits.length === 1, 'the first visit');
      let secondIsDone = false;
      const second = send('Hello? Thursday morning please!').finally(() => (secondIsDone = true));
      await until(() => secondIsDone || planning.visits.length === 2, 'the second message');
      planning.release();
      const codes = (await Promise.all([first, second])).map(({ code }) => code);
      if (codes.some((code) => code !== 200)) problem = `unexpected codes ${codes.join(' and ')}`;
      else if (planning.visits.length !== 1) problem = `${planning.visits.length} visits in the planning system`;
    });
    return problem;
  }));
