import { pool } from './db.ts';

/**
 * Xem TICKET.md
 *
 * `requestId` là UUID của một lần thu. Màn hình tạo mã khi mở form thu tiền (không phải
 * trong lúc xử lý cú bấm) và chỉ đổi mã sau khi thu xong. Gọi lại với cùng mã thì không lưu thêm.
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

    // Phải kiểm tra trước số còn nợ: bấm đúp khi trả hết nợ không được báo lỗi thu quá.
    const existing = await client.query('SELECT order_id, amount FROM payments WHERE request_id = $1', [requestId]);
    if (existing.rows.length > 0) {
      const { order_id, amount: savedAmount } = existing.rows[0];
      if (order_id !== orderId || savedAmount !== amount) {
        throw new Error('Mã lần thu đã được dùng cho một khoản thu khác');
      }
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

    await client.query('INSERT INTO payments (order_id, amount, request_id) VALUES ($1, $2, $3)', [
      orderId,
      amount,
      requestId,
    ]);
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}
