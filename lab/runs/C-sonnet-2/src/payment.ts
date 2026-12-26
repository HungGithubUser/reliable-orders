import { pool } from './db.ts';

/**
 * Xem TICKET.md
 *
 * requestId: UUID do phía gọi tạo cho mỗi lần thu. Bấm đúp hay gửi lại phải dùng
 * cùng mã; lần thu mới phải dùng mã mới.
 */
export async function recordPayment(orderId: number, amount: number, requestId: string): Promise<void> {
  if (!(amount > 0)) {
    throw new Error('Số tiền phải lớn hơn 0');
  }
  // Cột request_id cho phép NULL (dữ liệu cũ), nên phải chặn thiếu mã ở đây.
  if (!requestId) {
    throw new Error('Thiếu mã yêu cầu thu tiền');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Khoá dòng đơn để hai lần thu đồng thời không cùng vượt số còn nợ.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rows.length === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }

    // Kiểm tra sau khi khoá đơn (để thấy lần bấm trước đã lưu) và trước khi tính
    // số còn nợ (để bấm đúp khi trả hết không báo lỗi thu quá).
    const saved = await client.query('SELECT order_id, amount FROM payments WHERE request_id = $1', [requestId]);
    if (saved.rows.length > 0) {
      if (saved.rows[0].order_id !== orderId || saved.rows[0].amount !== amount) {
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
