import { pool } from './db.ts';

/** See TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error('The amount must be a whole number of dollars, more than 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Lock the order until COMMIT, so two payments for it at the same time
    // cannot both be checked against the same remaining amount.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }

    // A separate query after the lock, so it sees payments committed while we waited.
    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0)::int AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = order.rows[0].total - paid.rows[0].paid;
    if (amount > owed) {
      throw new Error(`The customer only owes ${owed}`);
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
