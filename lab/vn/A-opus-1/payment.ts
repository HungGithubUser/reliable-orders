import { pool } from './db.ts';

/** Lưu một khoản thu cho đơn. Báo lỗi nếu số tiền không hợp lệ hoặc vượt quá số còn nợ. */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('Số tiền phải là số nguyên lớn hơn 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Khoá đơn để hai lần thu cùng lúc không cùng đọc một số nợ cũ.
    // Phải khoá xong mới tính tổng đã thu, nên đây là hai câu lệnh riêng.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }

    // SUM trả về bigint, pg đưa ra dạng chuỗi.
    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = order.rows[0].total - Number(paid.rows[0].paid);
    if (amount > owed) {
      throw new Error(`Số tiền thu (${amount}) vượt quá số còn nợ (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (err) {
    // Không để lỗi của ROLLBACK (ví dụ mất kết nối) che lỗi gốc.
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}
