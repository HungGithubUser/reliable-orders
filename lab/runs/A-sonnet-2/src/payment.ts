import { pool } from './db.ts';

/** Xem TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error('Số tiền phải là số nguyên lớn hơn 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Khoá đơn đến khi COMMIT: hai lần thu cùng lúc (bấm đúp, hai thu ngân)
    // phải chờ nhau, nên không thể cùng đọc một số nợ cũ rồi thu quá.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }

    // Phải là câu lệnh riêng sau khi đã khoá, để thấy khoản thu vừa được commit.
    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const remaining = order.rows[0].total - Number(paid.rows[0].paid);
    if (amount > remaining) {
      throw new Error(`Thu quá số còn nợ (còn ${remaining})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}
