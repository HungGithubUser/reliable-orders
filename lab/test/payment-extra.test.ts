import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

test('an amount of 0: an error, nothing saved', async () => {
  await createOrder(10, 300);
  await assert.rejects(recordPayment(10, 0));
  assert.deepEqual(await paymentsOf(10), []);
});

test('an unknown order: an error', async () => {
  await assert.rejects(recordPayment(999, 100));
});
