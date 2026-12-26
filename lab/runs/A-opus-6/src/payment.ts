import { pool } from './db.ts';

/**
 * Saves one payment for an order. Amounts are whole dollars.
 * Rejects, saving nothing, if the amount is not a positive whole number,
 * the order does not exist, or the amount is more than the customer still owes.
 */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('The amount must be a whole number of dollars, more than 0');
  }

  const client = await pool.connect();
  let brokenConnection: Error | undefined;
  try {
    await client.query('BEGIN');

    // Lock the order so that simultaneous payments for it wait for each other.
    // The sum must be a separate, later query: only then does it see the
    // payments committed while we were waiting for the lock.
    const orders = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (orders.rows.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }
    const payments = await client.query(
      'SELECT coalesce(sum(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );

    // pg returns sum() (a bigint) as a string.
    const owed = orders.rows[0].total - Number(payments.rows[0].paid);
    if (amount > owed) {
      throw new Error(`The amount ${amount} is more than the customer still owes (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (error) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackError) {
      brokenConnection = rollbackError as Error;
    }
    throw error;
  } finally {
    // Passing an error discards the connection instead of reusing it.
    client.release(brokenConnection);
  }
}
