import { pool } from './db.ts';

/** Xem TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error('Số tiền phải là số nguyên lớn hơn 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Khoá dòng đơn để hai lần thu đồng thời không cùng vượt số nợ.
    const { rows: orderRows } = await client.query(
      'SELECT total FROM orders WHERE id = $1 FOR UPDATE',
      [orderId],
    );
    if (orderRows.length === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }

    const { rows: paidRows } = await client.query(
      'SELECT COALESCE(SUM(amount), 0)::int AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = orderRows[0].total - paidRows[0].paid;
    if (amount > owed) {
      throw new Error(`Thu ${amount} vượt số còn nợ ${owed}`);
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
