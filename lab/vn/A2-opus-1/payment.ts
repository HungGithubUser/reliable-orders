import { pool } from './db.ts';

/** Xem TICKET.md */
export async function recordPayment(orderId: number, amount: number): Promise<void> {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('Số tiền phải là số nguyên lớn hơn 0');
  }

  const client = await pool.connect();
  let broken: Error | undefined;
  try {
    await client.query('BEGIN');

    // Khoá đơn để hai lần thu cùng lúc không cùng đọc một số nợ cũ rồi thu quá.
    // Phải khoá ở câu lệnh riêng, trước khi tính tổng đã thu.
    const { rows: orders } = await client.query('SELECT total FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (orders.length === 0) {
      throw new Error(`Không tìm thấy đơn ${orderId}`);
    }

    // SUM trả về bigint, pg đưa ra dạng chuỗi.
    const { rows: sums } = await client.query(
      'SELECT COALESCE(SUM(amount), 0) AS paid FROM payments WHERE order_id = $1',
      [orderId],
    );
    const owed = orders[0].total - Number(sums[0].paid);
    if (amount > owed) {
      throw new Error(`Số tiền ${amount} vượt quá số còn nợ ${owed}`);
    }

    await client.query('INSERT INTO payments (order_id, amount) VALUES ($1, $2)', [orderId, amount]);
    await client.query('COMMIT');
  } catch (err) {
    // Rollback hỏng thì bỏ kết nối này, không trả lại pool.
    await client.query('ROLLBACK').catch((e: Error) => {
      broken = e;
    });
    throw err;
  } finally {
    client.release(broken);
  }
}
