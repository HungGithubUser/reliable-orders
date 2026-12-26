import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

// The payment screen makes a new requestId for each payment.
// Clicking again for the same payment sends the same requestId.

test('double click, same requestId: one payment', async () => {
  await createOrder(10, 300);

  await Promise.allSettled([recordPayment(10, 100, 'screen-1'), recordPayment(10, 100, 'screen-1')]);

  assert.deepEqual(await paymentsOf(10), [100]);
});

test('saved, but the connection was lost, click again: no error, still one payment', async () => {
  await createOrder(11, 300);

  await recordPayment(11, 300, 'screen-2'); // saved, but the cashier sees a timeout
  await recordPayment(11, 300, 'screen-2'); // clicks again

  assert.deepEqual(await paymentsOf(11), [300]);
});

test('the customer really pays 100 twice, two requestIds: two payments', async () => {
  await createOrder(12, 300);

  await recordPayment(12, 100, 'screen-3');
  await recordPayment(12, 100, 'screen-4');

  assert.deepEqual(await paymentsOf(12), [100, 100]);
});
