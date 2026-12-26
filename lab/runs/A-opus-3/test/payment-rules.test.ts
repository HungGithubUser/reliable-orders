import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

test('trả nhiều lần đến đúng hết nợ, sau đó không thu thêm được', async () => {
  await createOrder(1, 300000);

  await recordPayment(1, 100000);
  await recordPayment(1, 200000);
  await assert.rejects(recordPayment(1, 1), /còn nợ/);

  assert.deepEqual(await paymentsOf(1), [100000, 200000]);
});

test('số tiền không phải số nguyên lớn hơn 0: báo lỗi, không lưu', async () => {
  await createOrder(2, 300000);

  for (const amount of [0, -1, 0.5, NaN]) {
    await assert.rejects(recordPayment(2, amount), /lớn hơn 0/);
  }

  assert.deepEqual(await paymentsOf(2), []);
});

test('đơn không tồn tại: báo lỗi', async () => {
  await assert.rejects(recordPayment(999, 1000), /Không tìm thấy đơn/);
});

test('nhiều lần thu cùng lúc: không thu quá số còn nợ', async () => {
  await createOrder(3, 300000);

  const results = await Promise.allSettled(Array.from({ length: 5 }, () => recordPayment(3, 200000)));

  assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1);
  assert.deepEqual(await paymentsOf(3), [200000]);
});
