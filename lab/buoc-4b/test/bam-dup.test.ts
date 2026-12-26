import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { pool } from '../src/db.ts';
import { recordPayment } from '../src/payment.ts';
import { createOrder, paymentsOf, resetDatabase } from './helpers.ts';

before(resetDatabase);
after(() => pool.end());

// Mỗi lần mở màn hình thu tiền, giao diện tạo một requestId mới.
// Bấm lại trên cùng màn hình thì requestId không đổi.

test('bấm đúp, cùng requestId: chỉ một khoản thu', async () => {
  await createOrder(10, 300000);

  await Promise.allSettled([
    recordPayment(10, 100000, 'man-hinh-1'),
    recordPayment(10, 100000, 'man-hinh-1'),
  ]);

  assert.deepEqual(await paymentsOf(10), [100000]);
});

test('đã lưu nhưng mất mạng, bấm lại: không báo lỗi, vẫn một khoản thu', async () => {
  await createOrder(11, 300000);

  await recordPayment(11, 300000, 'man-hinh-2'); // đã lưu, nhưng thu ngân thấy "timeout"
  await recordPayment(11, 300000, 'man-hinh-2'); // bấm lại

  assert.deepEqual(await paymentsOf(11), [300000]);
});

test('khách trả 100000 hai lần thật sự, khác requestId: hai khoản thu', async () => {
  await createOrder(12, 300000);

  await recordPayment(12, 100000, 'man-hinh-3');
  await recordPayment(12, 100000, 'man-hinh-4');

  assert.deepEqual(await paymentsOf(12), [100000, 100000]);
});
