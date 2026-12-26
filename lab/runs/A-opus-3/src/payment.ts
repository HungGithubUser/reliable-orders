import { pool } from './db.ts';

/** Saves one payment in whole dollars. Throws, and saves nothing, if the amount is not allowed. See TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error('The amount must be a whole number of dollars, more than 0');
  }

  const client = await pool.connect();
  let connectionError: Error | undefined;
  try {
    await client.query('BEGIN');

    // Lock the order, so that two payments at the same moment cannot both use the same open balance.
    // The sum must be a separate query after the lock: only then does it see payments saved while we waited.
    const orders = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (orders.rows.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }
    const payments = await client.query(
      'SELECT coalesce(sum(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );

    // pg returns a sum as a string
    const owed = orders.rows[0].total - Number(payments.rows[0].paid);
    if (amount > owed) {
      throw new Error(`The amount ${amount} is more than the customer still owes (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (error) {
    // If the rollback fails, the connection is broken: do not put it back in the pool.
    await client.query('ROLLBACK').catch((e: Error) => {
      connectionError = e;
    });
    throw error;
  } finally {
    client.release(connectionError);
  }
}
