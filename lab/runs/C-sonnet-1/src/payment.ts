import { pool } from './db.ts';

/**
 * Xem TICKET.md
 *
 * requestId: UUID do nơi gọi tạo, mỗi lần thu tiền một mã. Gửi lại cùng mã
 * (bấm đúp, gửi lại khi mất mạng) thì không lưu thêm khoản thu.
 */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!requestId) {
    throw new Error('Thiếu mã yêu cầu');
  }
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

    // Kiểm tra sau khi khoá đơn, và trước khi tính nợ: lần bấm thứ hai không được báo "thu quá".
    const previous = await client.query('SELECT order_id, amount FROM payments WHERE request_id = $1', [requestId]);
    if (previous.rows.length > 0) {
      if (previous.rows[0].order_id !== orderId || previous.rows[0].amount !== amount) {
        throw new Error('Mã yêu cầu đã dùng cho một khoản thu khác');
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
