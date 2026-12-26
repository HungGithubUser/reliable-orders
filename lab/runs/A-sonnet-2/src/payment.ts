import { pool } from './db.ts';

/** See TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error(`Amount must be a whole number of dollars above 0, got ${amount}`);
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');

    // Lock the order, so two payments for it (a double click, a second till) run one after the other.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }

    // A separate query after the lock, so it sees payments committed while we waited.
    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = order.rows[0].total - Number(paid.rows[0].paid);
    if (amount > owed) {
      throw new Error(`Amount ${amount} is more than the ${owed} still owed on order ${orderId}`);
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
