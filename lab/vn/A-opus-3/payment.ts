import { pool } from './db.ts';

/** Lưu một khoản thu (VND) cho đơn. Báo lỗi nếu số tiền không hợp lệ hoặc vượt quá số còn nợ. */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('Số tiền phải là số nguyên lớn hơn 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Khoá đơn để hai lần thu cùng lúc không cùng đọc một số còn nợ rồi thu quá.
    // Phải tính tổng đã thu ở câu lệnh riêng, sau khi đã có khoá, mới thấy khoản thu vừa commit.
    const { rows: orders } = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (orders.length === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }

    const { rows: sums } = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    // SUM trả về bigint, pg đưa ra dạng chuỗi.
    const owed = orders[0].total - Number(sums[0].paid);
    if (amount > owed) {
      throw new Error(`Số tiền thu (${amount}) vượt quá số còn nợ (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}
