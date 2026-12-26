import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

test('the customer pays 100: one payment of 100', async () => {
  await createOrder(1, 300);

  await recordPayment(1, 100, 'pay-1');

  assert.deepEqual(await paymentsOf(1), [100]);
});

test('more than the customer owes: an error, nothing saved', async () => {
  await createOrder(2, 300);
  await recordPayment(2, 200, 'pay-2');

  await assert.rejects(recordPayment(2, 150, 'pay-3'));

  assert.deepEqual(await paymentsOf(2), [200]);
});
