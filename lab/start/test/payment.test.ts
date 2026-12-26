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

// Bước 2: viết test cho "thu quá số còn nợ" ở đây. Dùng đơn số 2.
// Chờ hàm báo lỗi:  await assert.rejects(recordPayment(...));
// Nhớ xem lại bảng payments sau đó: paymentsOf(2)
