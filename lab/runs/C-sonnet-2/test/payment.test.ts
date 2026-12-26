import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

test('khách trả 100000: có một khoản thu 100000', async () => {
  await createOrder(1, 300000);

  await recordPayment(1, 100000, randomUUID());

  assert.deepEqual(await paymentsOf(1), [100000]);
});

test('thu quá số còn nợ: báo lỗi, không lưu', async () => {
  await createOrder(2, 300000);
  await recordPayment(2, 200000, randomUUID());

  await assert.rejects(recordPayment(2, 150000, randomUUID()));

  assert.deepEqual(await paymentsOf(2), [200000]);
});

test('bấm đúp (hai lần gọi đồng thời, cùng mã): chỉ một khoản thu', async () => {
  await createOrder(3, 300000);
  const requestId = randomUUID();

  await Promise.all([recordPayment(3, 100000, requestId), recordPayment(3, 100000, requestId)]);

  assert.deepEqual(await paymentsOf(3), [100000]);
});

test('bấm đúp khi trả hết: không báo lỗi, chỉ một khoản thu', async () => {
  await createOrder(4, 300000);
  const requestId = randomUUID();

  await Promise.all([recordPayment(4, 300000, requestId), recordPayment(4, 300000, requestId)]);

  assert.deepEqual(await paymentsOf(4), [300000]);
});

test('khách trả hai lần cùng số tiền (khác mã): hai khoản thu', async () => {
  await createOrder(5, 300000);

  await recordPayment(5, 100000, randomUUID());
  await recordPayment(5, 100000, randomUUID());

  assert.deepEqual(await paymentsOf(5), [100000, 100000]);
});

test('dùng lại mã cho số tiền khác: báo lỗi, không lưu', async () => {
  await createOrder(6, 300000);
  const requestId = randomUUID();
  await recordPayment(6, 100000, requestId);

  await assert.rejects(recordPayment(6, 50000, requestId));

  assert.deepEqual(await paymentsOf(6), [100000]);
});
