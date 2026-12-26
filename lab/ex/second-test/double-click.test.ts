import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';
import { atTheSameMoment } from './same-moment.ts';

before(resetDatabase);
after(() => pool.end());

test('the cashier double-clicks: one payment', async () => {
  await createOrder(10, 300);

  await atTheSameMoment(() => recordPayment(10, 100), () => recordPayment(10, 100));

  assert.deepEqual(await paymentsOf(10), [100]);
});

test('the customer really pays 100 twice: two payments', async () => {
  await createOrder(11, 300);

  await recordPayment(11, 100);
  await recordPayment(11, 100);

  assert.deepEqual(await paymentsOf(11), [100, 100]);
});
