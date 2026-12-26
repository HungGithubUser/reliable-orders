import { pool } from './db.ts';

/** See TICKET.md */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error(`Amount must be a whole number of dollars above 0, got ${amount}`);
  }
  if (!requestId) {
    throw new Error('requestId is missing');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');

    // Lock the order, so two payments for it (a double click, a second till) run one after the other.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }

    // Already saved? Check this before the amount owed: a repeat of the last payment must not fail.
    const earlier = await client.query('SELECT order_id, amount FROM payments WHERE request_id = $1', [requestId]);
    if (earlier.rows.length > 0) {
      if (earlier.rows[0].order_id !== orderId || earlier.rows[0].amount !== amount) {
        throw new Error(`requestId ${requestId} was already used for another payment`);
      }
      await client.query('COMMIT');
      return;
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

    await client.query('INSERT INTO payments (order_id, amount, request_id) VALUES ($1, $2, $3)', [
      orderId,
      amount,
      requestId,
    ]);
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}
