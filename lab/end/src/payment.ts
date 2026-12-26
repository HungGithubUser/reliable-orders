import { pool } from './db.ts';

/** Xem TICKET.md. Gọi lại với cùng requestId thì không lưu thêm và không báo lỗi. */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) throw new Error('Số tiền phải là số nguyên lớn hơn 0');
  if (!requestId) throw new Error('Thiếu requestId');

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Khoá đơn: hai lần thu cùng lúc phải xếp hàng.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) throw new Error(`Không tìm thấy đơn ${orderId}`);

    // Xét trùng TRƯỚC khi xét nợ: đơn vừa trả đủ mà bấm lại thì không phải là lỗi.
    const same = await client.query('SELECT order_id, amount FROM payments WHERE request_id = $1', [requestId]);
    if (same.rows.length > 0) {
      const { order_id, amount: saved } = same.rows[0];
      if (order_id !== orderId || saved !== amount) throw new Error('requestId đã dùng cho khoản thu khác');
      await client.query('COMMIT');
      return;
    }

    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0)::int AS sum FROM payments WHERE order_id = $1',
      [orderId],
    );
    if (amount > order.rows[0].total - paid.rows[0].sum) throw new Error('Thu quá số còn nợ');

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
