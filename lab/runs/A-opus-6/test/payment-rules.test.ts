import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

test('the customer can pay exactly what is owed, and then nothing more', async () => {
  await createOrder(1, 300);
  await recordPayment(1, 200);
  await recordPayment(1, 100);

  await assert.rejects(recordPayment(1, 1), /more than the customer still owes/);

  assert.deepEqual(await paymentsOf(1), [200, 100]);
});

test('zero, negative, fractional and NaN amounts: an error, nothing saved', async () => {
  await createOrder(2, 300);

  for (const amount of [0, -50, 10.5, NaN]) {
    await assert.rejects(recordPayment(2, amount), /The amount must be/);
  }

  assert.deepEqual(await paymentsOf(2), []);
});

test('an unknown order: an error', async () => {
  await assert.rejects(recordPayment(999, 100), /does not exist/);
});

test('simultaneous payments never take more than the customer owes', async () => {
  await createOrder(3, 300);

  const results = await Promise.allSettled(Array.from({ length: 5 }, () => recordPayment(3, 200)));

  assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1);
  assert.deepEqual(await paymentsOf(3), [200]);
});
