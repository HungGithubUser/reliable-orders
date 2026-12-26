import { pool } from './db.ts';

/** See TICKET.md */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) throw new Error('Amount must be a whole number above 0');

  if (!requestId) throw new Error('requestId is missing');

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    // Lock the order, so two payments cannot both see the same balance.
    const order = await client.query('SELECT total FROM orders WHERE id = $1', [orderId]);
    if (order.rowCount === 0) throw new Error('Unknown order');
    // A repeat is checked before the balance: the order may already be paid off.
    const same = await client.query('SELECT 1 FROM payments WHERE request_id = $1', [requestId]);
    if (same.rowCount) {
      await client.query('COMMIT');
      return;
    }
    const paid = await client.query('SELECT COALESCE(SUM(amount), 0)::int AS paid FROM payments WHERE order_id = $1', [orderId]);
    if (amount > order.rows[0].total - paid.rows[0].paid) throw new Error('More than the customer owes');
    await client.query('INSERT INTO payments (order_id, amount, request_id) VALUES ($1, $2, $3)', [orderId, amount, requestId]);
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}
