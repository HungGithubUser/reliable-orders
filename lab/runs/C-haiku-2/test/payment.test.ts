import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

test('khách trả 100000: có một khoản thu 100000', async () => {
  await createOrder(1, 300000);

  await recordPayment(1, 100000);

  assert.deepEqual(await paymentsOf(1), [100000]);
});

test('bấm đúp (cùng mã yêu cầu, gọi đồng thời): chỉ có một khoản thu', async () => {
  await createOrder(3, 300000);

  await Promise.all([recordPayment(3, 100000, 'req-a'), recordPayment(3, 100000, 'req-a')]);

  assert.deepEqual(await paymentsOf(3), [100000]);
});

test('hai lần thu thật, cùng số tiền, khác mã yêu cầu: lưu cả hai', async () => {
  await createOrder(4, 300000);

  await recordPayment(4, 100000, 'req-b');
  await recordPayment(4, 100000, 'req-c');

  assert.deepEqual(await paymentsOf(4), [100000, 100000]);
});

test('thu quá số còn nợ: báo lỗi, không lưu', async () => {
  await createOrder(2, 300000);
  await recordPayment(2, 200000);

  await assert.rejects(recordPayment(2, 150000));

  assert.deepEqual(await paymentsOf(2), [200000]);
});
