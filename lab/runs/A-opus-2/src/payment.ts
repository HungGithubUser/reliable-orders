import { pool } from './db.ts';

/**
 * Saves one payment for an order. Throws, and saves nothing, if the amount is not a
 * positive whole number of dollars, the order does not exist, or the customer owes less.
 * See TICKET.md
 */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('The amount must be a whole number of dollars, more than 0');
  }

  const client = await pool.connect();
  let connectionError: Error | undefined;
  try {
    await client.query('BEGIN');

    // The lock makes simultaneous payments for one order wait for each other. The sum must be
    // a separate, later query, so that it sees what the previous lock holder committed.
    const orders = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (orders.rows.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }
    const payments = await client.query(
      'SELECT coalesce(sum(amount), 0)::integer AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );

    const owed = orders.rows[0].total - payments.rows[0].paid;
    if (amount > owed) {
      throw new Error(`The amount ${amount} is more than the customer still owes (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (error) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackError) {
      connectionError = rollbackError as Error;
    }
    throw error;
  } finally {
    // Passing an error discards the connection instead of returning it to the pool.
    client.release(connectionError);
  }
}
