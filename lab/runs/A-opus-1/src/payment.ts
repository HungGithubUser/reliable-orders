import { pool } from './db.ts';

/**
 * Saves one payment, in whole dollars, for an order.
 * Throws, and saves nothing, if the amount is invalid or more than the customer still owes.
 */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('The amount must be a whole number of dollars, more than 0');
  }

  const client = await pool.connect();
  let connectionError: Error | undefined;
  try {
    await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');

    // Lock the order, so that simultaneous payments for it are checked one after the other.
    const { rows: orders } = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (orders.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }

    // Must be a separate query after the lock, to see payments committed while we waited for it.
    const { rows: sums } = await client.query(
      'SELECT coalesce(sum(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = orders[0].total - Number(sums[0].paid); // pg returns sum() as a string
    if (amount > owed) {
      throw new Error(`The amount (${amount}) is more than the customer still owes (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch((e: Error) => {
      connectionError = e;
    });
    throw error;
  } finally {
    // Passing an error discards the connection instead of returning it to the pool.
    client.release(connectionError);
  }
}
