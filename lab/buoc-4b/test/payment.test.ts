import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

test('khách trả 100000: có một khoản thu 100000', async () => {
  await createOrder(1, 300000);

  await recordPayment(1, 100000, 'thu-1');

  assert.deepEqual(await paymentsOf(1), [100000]);
});

test('thu quá số còn nợ: báo lỗi, không lưu', async () => {
  await createOrder(2, 300000);
  await recordPayment(2, 200000, 'thu-2');

  await assert.rejects(recordPayment(2, 150000, 'thu-3'));

  assert.deepEqual(await paymentsOf(2), [200000]);
});
