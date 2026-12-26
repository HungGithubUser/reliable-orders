import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

test('thu ngân bấm đúp: chỉ một khoản thu', async () => {
  await createOrder(10, 300000);

  await Promise.allSettled([recordPayment(10, 100000), recordPayment(10, 100000)]);

  assert.deepEqual(await paymentsOf(10), [100000]);
});

test('khách trả 100000 hai lần thật sự: hai khoản thu', async () => {
  await createOrder(11, 300000);

  await recordPayment(11, 100000);
  await recordPayment(11, 100000);

  assert.deepEqual(await paymentsOf(11), [100000, 100000]);
});
