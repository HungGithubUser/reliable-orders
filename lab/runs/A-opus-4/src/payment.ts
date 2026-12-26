import { pool } from './db.ts';

/**
 * Saves one payment for an order. Amounts are whole dollars.
 * Throws, and saves nothing, if the amount is not a positive whole number,
 * the order does not exist, or the amount is more than the customer still owes.
 */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('The amount must be a whole number of dollars, more than 0');
  }

  const client = await pool.connect();
  let broken = false;
  try {
    await client.query('BEGIN');

    // Lock the order so simultaneous payments for it run one after the other.
    // The sum must be a separate, later query, so it sees payments committed while we waited.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }
    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    // pg returns SUM (bigint) as a string.
    const owed = order.rows[0].total - Number(paid.rows[0].paid);
    if (amount > owed) {
      throw new Error(`The amount ${amount} is more than the customer still owes (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (error) {
    // If the rollback fails, do not return the connection to the pool.
    await client.query('ROLLBACK').catch(() => { broken = true; });
    throw error;
  } finally {
    client.release(broken);
  }
}
