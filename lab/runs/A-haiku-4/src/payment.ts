import { pool } from './db.ts';

/** See TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!(amount > 0)) {
    throw new Error('Payment amount must be more than 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Lock the order row so concurrent payments for the same order are serialized.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rowCount === 0) {
      throw new Error(`Order ${orderId} not found`);
    }
    const total = Number(order.rows[0].total);

    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = total - Number(paid.rows[0].paid);

    if (amount > owed) {
      throw new Error(`Payment ${amount} is more than the amount still owed (${owed})`);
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
