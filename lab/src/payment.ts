import { pool } from './db.ts';

/** See TICKET.md */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) throw new Error('The amount must be a whole number above 0');

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rowCount === 0) throw new Error('Order not found');
    const same = await client.query('SELECT 1 FROM payments WHERE request_id = $1', [requestId]);
    if (same.rowCount) {
      await client.query('COMMIT');
      return;
    }
    const paid = await client.query('SELECT COALESCE(SUM(amount), 0)::int AS paid FROM payments WHERE order_id = $1', [orderId]);
    if (amount > order.rows[0].total - paid.rows[0].paid) throw new Error('More than the customer owes');
    await client.query('INSERT INTO payments (order_id, amount, request_id) VALUES ($1, $2, $3)', [orderId, amount, requestId]);
    await client.query('COMMIT');
  } catch (e) {
    await client.query('ROLLBACK');
    throw e;
  } finally {
    client.release();
  }
}
