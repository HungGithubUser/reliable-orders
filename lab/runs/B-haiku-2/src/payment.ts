import { pool } from './db.ts';

/**
 * See TICKET.md. The payment screen makes one requestId per payment. Calling again with the same
 * requestId and amount saves nothing new; the same requestId with another amount is an error.
 */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error(`Payment amount must be a whole number greater than 0, got ${amount}`);
  }
  if (typeof requestId !== 'string' || requestId.trim() === '') {
    throw new Error('Payment requestId must be a non-empty text');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Lock the order row so two cashiers cannot both pass the checks below at once.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rowCount === 0) {
      throw new Error(`Order ${orderId} not found`);
    }
    const total: number = order.rows[0].total;

    // A repeat of a payment that is already saved: nothing new to save, unless the amount differs.
    const earlier = await client.query(
      'SELECT amount FROM payments WHERE order_id = $1 AND request_id = $2',
      [orderId, requestId],
    );
    if (earlier.rowCount !== 0) {
      if (earlier.rows[0].amount !== amount) {
        throw new Error(
          `requestId ${requestId} was already used for a payment of ${earlier.rows[0].amount}, not ${amount}`,
        );
      }
      await client.query('COMMIT');
      return;
    }

    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0)::int AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = total - paid.rows[0].paid;
    if (amount > owed) {
      throw new Error(`Payment of ${amount} is more than the ${owed} still owed on order ${orderId}`);
    }

    await client.query('INSERT INTO payments (order_id, request_id, amount) VALUES ($1, $2, $3)', [
      orderId,
      requestId,
      amount,
    ]);
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}
