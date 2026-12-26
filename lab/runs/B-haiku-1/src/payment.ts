import { pool } from './db.ts';

/**
 * Xem TICKET.md.
 * requestId là mã của một lần mở màn hình thu tiền. Gọi lại với cùng requestId
 * (bấm đúp, bấm lại sau timeout) thì không lưu thêm và không báo lỗi.
 */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!(amount > 0)) {
    throw new Error('Số tiền phải lớn hơn 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Khoá dòng đơn để hai lần thu đồng thời không cùng vượt số còn nợ.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }

    // Đã lưu với requestId này rồi: đây là lần gọi lại, không làm gì thêm.
    // Phải kiểm tra trước bước số còn nợ, vì khi đơn đã trả đủ thì lần gọi lại sẽ bị coi là thu quá.
    const existing = await client.query(
      'SELECT 1 FROM payments WHERE order_id = $1 AND request_id = $2',
      [orderId, requestId],
    );
    if (existing.rows.length > 0) {
      await client.query('COMMIT');
      return;
    }

    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0)::int AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = order.rows[0].total - paid.rows[0].paid;
    if (amount > owed) {
      throw new Error(`Thu quá số còn nợ: còn nợ ${owed}, thu ${amount}`);
    }

    await client.query(
      'INSERT INTO payments (order_id, amount, request_id) VALUES ($1, $2, $3)',
      [orderId, amount, requestId],
    );
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}
