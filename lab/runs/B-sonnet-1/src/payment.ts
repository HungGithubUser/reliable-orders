import { pool } from './db.ts';

/** See TICKET.md */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error('The amount must be a whole number of dollars above 0');
  }

  const client = await pool.connect();
  try {
    // READ COMMITTED: the sum below must see payments committed while we waited for the lock.
    await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');

    // Lock the order, so two payments for it cannot both use the same amount still owed.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rowCount === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }

    // A repeated call for a saved payment. Check this before the amount owed:
    // after the first call, the customer may owe less than this amount.
    const saved = await client.query('SELECT order_id, amount FROM payments WHERE request_id = $1', [requestId]);
    if (saved.rowCount !== 0) {
      if (saved.rows[0].order_id !== orderId || saved.rows[0].amount !== amount) {
        throw new Error(`requestId ${requestId} was already used for another payment`);
      }
      await client.query('COMMIT');
      return;
    }

    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = order.rows[0].total - Number(paid.rows[0].paid);
    if (amount > owed) {
      throw new Error(`The customer only owes ${owed}`);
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
