import { test } from 'node:test';
import { forced, say, withWorld } from './support/world.ts';

const name = 'F8 two customers send a message with the same id';
test(name, () =>
  forced(name, async () => {
    let problem: string | null = null;
    await withWorld({ model: () => say('Which day suits you?') }, async ({ send }) => {
      const anna = await send('My washing machine does not drain.', 'm-1', 'anna');
      const bram = await send('My washing machine leaks.', 'm-1', 'bram');
      const again = await send('My washing machine leaks.', 'm-1', 'bram');
      if (anna.code !== 200) problem = `the first customer got ${anna.code}`;
      else if (bram.code !== 200 || again.code !== 200) problem = `the second customer got ${bram.code}, and ${again.code} when the message was sent again`;
    });
    return problem;
  }));
