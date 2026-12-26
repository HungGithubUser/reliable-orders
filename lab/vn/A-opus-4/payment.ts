import { pool } from './db.ts';

/** Xem TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('Số tiền phải là số nguyên lớn hơn 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Khoá đơn để hai lần thu cùng lúc không cùng đọc một số nợ cũ.
    // Phải khoá trước, rồi mới tính tổng đã thu bằng một câu lệnh riêng.
    const orders = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (orders.rows.length === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }

    // SUM trả về bigint, pg đưa ra dạng chuỗi nên cần Number().
    const payments = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = orders.rows[0].total - Number(payments.rows[0].paid);
    if (amount > owed) {
      throw new Error(`Số tiền thu (${amount}) lớn hơn số còn nợ (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {}); // giữ lại lỗi gốc
    throw error;
  } finally {
    client.release();
  }
}
