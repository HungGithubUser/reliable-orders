import { pool } from './db.ts';

/**
 * Ghi một khoản thu cho đơn. Xem TICKET.md.
 * - amount phải > 0.
 * - Không thu quá số còn nợ (total - tổng các khoản đã thu).
 * Khoá dòng đơn (FOR UPDATE) để hai lần thu đồng thời không vượt quá số nợ.
 */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!(amount > 0)) {
    throw new Error('Số tiền phải lớn hơn 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rowCount === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }
    const total: number = order.rows[0].total;

    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const outstanding = total - Number(paid.rows[0].paid);

    if (amount > outstanding) {
      throw new Error(`Thu quá số còn nợ (còn nợ ${outstanding})`);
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
