import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

test('zero, negative and fractional amounts: an error, nothing saved', async () => {
  await createOrder(1, 300);

  for (const amount of [0, -50, 0.5, NaN]) {
    await assert.rejects(recordPayment(1, amount), /more than 0/);
  }

  assert.deepEqual(await paymentsOf(1), []);
});

test('the customer can pay exactly what is still owed', async () => {
  await createOrder(2, 300);

  await recordPayment(2, 200);
  await recordPayment(2, 100);

  assert.deepEqual(await paymentsOf(2), [200, 100]);
});

test('an unknown order: an error', async () => {
  await assert.rejects(recordPayment(999, 100), /does not exist/);
});

test('simultaneous payments never exceed the order total', async () => {
  await createOrder(3, 300);

  const results = await Promise.allSettled(Array.from({ length: 8 }, () => recordPayment(3, 100)));

  assert.equal(results.filter((r) => r.status === 'fulfilled').length, 3);
  assert.deepEqual(await paymentsOf(3), [100, 100, 100]);
});
