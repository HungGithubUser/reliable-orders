import { pool } from './db.ts';

/**
 * Saves one payment for an order. Throws, and saves nothing, if the amount is not a
 * positive whole number of dollars, the order does not exist, or the customer owes less.
 * The payment screen makes one requestId for each payment. Calling again with the same requestId
 * saves nothing new; it throws if the order or the amount is different.
 * See TICKET.md
 */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('The amount must be a whole number of dollars, more than 0');
  }
  if (!requestId) {
    throw new Error('The requestId is missing');
  }

  const client = await pool.connect();
  let connectionError: Error | undefined;
  try {
    await client.query('BEGIN');

    // The lock makes simultaneous payments for one order wait for each other. The queries on
    // payments must be separate and later, so that they see what the previous lock holder committed.
    const orders = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (orders.rows.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }

    // Before the check on what is owed: a repeat of the last payment finds nothing owed anymore.
    const saved = await client.query('SELECT order_id, amount FROM payments WHERE request_id = $1', [requestId]);
    if (saved.rows.length > 0) {
      if (saved.rows[0].order_id !== orderId || saved.rows[0].amount !== amount) {
        throw new Error(`The requestId ${requestId} was already used for another payment`);
      }
      await client.query('COMMIT');
      return;
    }

    const payments = await client.query(
      'SELECT coalesce(sum(amount), 0)::integer AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );

    const owed = orders.rows[0].total - payments.rows[0].paid;
    if (amount > owed) {
      throw new Error(`The amount ${amount} is more than the customer still owes (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount, request_id) VALUES ($1, $2, $3)', [
      orderId,
      amount,
      requestId,
    ]);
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
