import { pool } from './db.ts';

/** Xem TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error('Số tiền phải là số nguyên (VND) lớn hơn 0');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Khoá đơn đến khi COMMIT: hai lần thu cùng lúc trên một đơn phải xếp hàng,
    // nếu không cả hai đều thấy số nợ cũ và thu quá.
    const order = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (order.rowCount === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }

    // Phải là câu lệnh riêng, chạy sau khi đã khoá, để thấy khoản thu vừa commit.
    const paid = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = order.rows[0].total - Number(paid.rows[0].paid); // SUM trả về chuỗi
    if (amount > owed) {
      throw new Error(`Thu quá số còn nợ (còn ${owed})`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}
