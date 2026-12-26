import { pool } from './db.ts';

/**
 * Saves one payment, in whole dollars, for an order.
 * Throws, and saves nothing, if the amount is invalid or more than the customer still owes.
 *
 * The payment screen makes one requestId for each payment. Calling again with the same requestId
 * saves nothing new; it throws if the order or the amount differs from the saved payment.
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
    await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');

    // Lock the order, so that simultaneous payments for it are checked one after the other.
    const { rows: orders } = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (orders.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }

    // The queries below must come after the lock, to see payments committed while we waited for it.

    // Check for a repeat before the amount owed: the first call may have paid off the order.
    const { rows: saved } = await client.query('SELECT order_id, amount FROM payments WHERE request_id = $1', [
      requestId,
    ]);
    if (saved.length > 0) {
      if (saved[0].order_id !== orderId || saved[0].amount !== amount) {
        throw new Error(`Request ${requestId} was already used for another payment`);
      }
      await client.query('COMMIT');
      return;
    }

    const { rows: sums } = await client.query(
      'SELECT coalesce(sum(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = orders[0].total - Number(sums[0].paid); // pg returns sum() as a string
    if (amount > owed) {
      throw new Error(`The amount (${amount}) is more than the customer still owes (${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount, request_id) VALUES ($1, $2, $3)', [
      orderId,
      amount,
      requestId,
    ]);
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
