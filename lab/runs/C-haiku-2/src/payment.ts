import { pool } from './db.ts';

/**
 * Xem TICKET.md.
 * requestId: giao diện sinh một mã mới cho mỗi lần thu và giữ nguyên khi bấm lại.
 * Nếu khoản thu với mã này đã được lưu, hàm không lưu thêm (bấm đúp không tạo khoản thứ hai).
 */
export async function recordPayment(orderId: number, amount: number, requestId?: string): Promise<void> {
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

    // Đã lưu rồi thì coi như thành công, không thu thêm.
    if (requestId !== undefined) {
      const dup = await client.query('SELECT 1 FROM payments WHERE request_id = $1', [requestId]);
      if (dup.rows.length > 0) {
        await client.query('COMMIT');
        return;
      }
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
      requestId ?? null,
    ]);
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}
