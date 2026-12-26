import { pool } from './db.ts';

/** See TICKET.md */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!(amount > 0)) {
    throw new Error('Payment amount must be more than 0');
  }
  if (!requestId) {
    throw new Error('A requestId is required');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Lock the order row so concurrent payments for the same order are serialized.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rowCount === 0) {
      throw new Error(`Order ${orderId} not found`);
    }
    const total: number = order.rows[0].total;

    // The same requestId was already saved: a repeat (double click or retry) saves nothing new.
    // The same requestId with another amount is an error.
    const existing = await client.query(
      'SELECT amount FROM payments WHERE order_id = $1 AND request_id = $2',
      [orderId, requestId],
    );
    if (existing.rowCount! > 0) {
      if (existing.rows[0].amount !== amount) {
        throw new Error(`requestId ${requestId} was already used for a payment of ${existing.rows[0].amount}`);
      }
      await client.query('COMMIT');
      return;
    }

    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0)::integer AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = total - paid.rows[0].paid;
    if (amount > owed) {
      throw new Error(`Payment of ${amount} exceeds the amount still owed (${owed})`);
    }

    await client.query(
      'INSERT INTO payments (order_id, request_id, amount) VALUES ($1, $2, $3)',
      [orderId, requestId, amount],
    );
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}
