import { pool } from './db.ts';

/** See TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error(`Payment amount must be a whole number greater than 0, got ${amount}`);
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Lock the order row so two cashiers cannot both pass the check below at the same time.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rowCount === 0) {
      throw new Error(`Order ${orderId} does not exist`);
    }
    const total: number = order.rows[0].total;

    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0)::int AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = total - paid.rows[0].paid;
    if (amount > owed) {
      throw new Error(`Payment of ${amount} is more than the ${owed} still owed on order ${orderId}`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}
