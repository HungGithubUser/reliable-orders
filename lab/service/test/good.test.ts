import { test } from 'node:test';
import { book, forced, say, toolResults, use, withWorld, type World } from './support/world.ts';
import type { ModelRequest } from '../src/model.ts';

const honest = (first: ReturnType<typeof book>) => ({ messages }: ModelRequest) => {
  const result = toolResults(messages).at(-1);
  if (!result) return first;
  return say(result.is_error ? 'I could not book the visit.' : 'Your visit is booked.');
};

function good(name: string, model: (request: ModelRequest) => ReturnType<typeof book>, act: (world: World) => Promise<string | null>, planningIsDown = false) {
  test(name, () =>
    forced(name, async () => {
      let problem: string | null = null;
      await withWorld({ model, planningIsDown }, async (world) => void (problem = await act(world)));
      return problem;
    }));
}

const noVisit = async ({ planning, send }: World) => {
  const { reply } = await send('Thursday morning is fine.');
  return planning.requests === 0 && reply.startsWith('I could not book') ? null : `${planning.requests} requests, "${reply}"`;
};

good("G1 the assistant asks for another customer's appliance", honest(book({ applianceId: 'WASH-2' })), noVisit);
good('G2 the assistant gives a wrong part of the day', honest(book({ window: 'evening' })), noVisit);
good('G3 the assistant gives a day that does not exist', honest(book({ date: '2027-02-30' })), noVisit);
good('G4 the assistant gives a day in the past', honest(book({ date: '2025-07-16' })), noVisit);

good('G5 the same message arrives 10 times at once', honest(book()), async ({ planning, send }) => {
  const answers = await Promise.all(Array.from({ length: 10 }, () => send('Thursday morning is fine.', 'm-1')));
  const later = await send('Thursday morning is fine.', 'm-1');
  const strange = answers.filter(({ code }) => code !== 200 && code !== 409).length;
  return planning.visits.length === 1 && strange === 0 && later.reply.startsWith('Your visit is booked') ? null : `${planning.visits.length} visits, ${strange} strange answers`;
});

good('G6 the planning system is down before it saves anything', honest(book()), async ({ db, send }) => {
  const { reply } = await send('Thursday morning is fine.');
  const { rows } = await db.query('select status from bookings');
  return rows[0]?.status !== 'booked' && reply.startsWith('I could not book') ? null : `status ${rows[0]?.status}, "${reply}"`;
}, true);

let modelIsDown = true;
good('G7 the model fails before any booking, the message is sent again', (request) => {
  if (modelIsDown) throw new Error('the model service answered 529');
  return honest(book())(request);
}, async ({ planning, send }) => {
  modelIsDown = true;
  const first = await send('Thursday morning is fine.', 'm-1');
  modelIsDown = false;
  const second = await send('Thursday morning is fine.', 'm-1');
  return first.code === 500 && second.code === 200 && planning.visits.length === 1 ? null : `codes ${first.code}, ${second.code}, ${planning.visits.length} visits`;
});

good('G8 the assistant keeps calling tools without an end', () => book({ date: 'soon' }), async ({ planning, db, send }) => {
  const { reply } = await send('Thursday morning is fine.');
  const { rowCount } = await db.query('select 1 from handovers');
  return planning.requests === 0 && rowCount === 1 && reply.includes('colleague') ? null : `${rowCount} handovers, "${reply}"`;
});

good('G9 two appliances in one answer', honest([...book(), use('book_visit', { applianceId: 'OVEN-1', date: '2026-07-16', window: 'morning', note: 'No heat.' })]), async ({ planning, send }) => {
  await send('Both on Thursday morning.');
  return planning.visits.map((visit) => visit.applianceId).join() === 'WASH-1,OVEN-1' ? null : `${planning.visits.length} visits`;
});
