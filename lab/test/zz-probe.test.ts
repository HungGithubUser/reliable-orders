import { after, before, test } from 'node:test';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

async function probe(label: string, id: number, total: number, a: string, b: string) {
  await createOrder(id, total);
  const r = await Promise.allSettled([recordPayment(id, 100, a), recordPayment(id, 100, b)]);
  console.log('PROBE', label, r.map((x) => x.status === 'fulfilled' ? 'ok' : 'ERR ' + x.reason.message).join(' | '), JSON.stringify(await paymentsOf(id)));
}

test('probe', async () => {
  await probe('cold same id', 20, 300, 'a', 'a');
  await probe('cold other ids, owes 100', 21, 100, 'b', 'c');
  const c = await Promise.all([pool.connect(), pool.connect()]); c.forEach((x) => x.release());
  await probe('warm same id', 22, 300, 'd', 'd');
  await probe('warm other ids, owes 100', 23, 100, 'e', 'f');
});
