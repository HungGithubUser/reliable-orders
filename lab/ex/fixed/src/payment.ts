import { pool } from './db.ts';

/** See TICKET.md. A second call with the same requestId saves nothing new and gives no error. */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) throw new Error('The amount must be a whole number above 0');
  if (!requestId) throw new Error('requestId is missing');

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Lock the order: two payments at the same moment must wait for each other.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) throw new Error(`No order ${orderId}`);

    // Look for a repeat BEFORE checking the debt: a second click on a fully paid order is not an error.
    const same = await client.query('SELECT order_id, amount FROM payments WHERE request_id = $1', [requestId]);
    if (same.rows.length > 0) {
      const { order_id, amount: saved } = same.rows[0];
      if (order_id !== orderId || saved !== amount) throw new Error('This requestId belongs to another payment');
      await client.query('COMMIT');
      return;
    }

    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0)::int AS sum FROM payments WHERE order_id = $1',
      [orderId],
    );
    if (amount > order.rows[0].total - paid.rows[0].sum) throw new Error('More than the customer owes');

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
