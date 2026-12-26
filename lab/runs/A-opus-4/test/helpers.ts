import { readFile } from 'node:fs/promises';
import { pool } from '../src/db.ts';

/** Empties the database and builds it again from db/schema.sql, so a change there is enough. */
export async function resetDatabase() {
  const schema = await readFile(new URL('../db/schema.sql', import.meta.url), 'utf8');
  await pool.query('DROP SCHEMA public CASCADE; CREATE SCHEMA public;' + schema);
}

export async function createOrder(id: number, total: number) {
  await pool.query('INSERT INTO orders (id, total) VALUES ($1, $2)', [id, total]);
}

/** The saved payments of one order, for example [100, 50]. */
export async function paymentsOf(id: number): Promise<number[]> {
  const { rows } = await pool.query('SELECT amount FROM payments WHERE order_id = $1 ORDER BY id', [id]);
  return rows.map((r) => r.amount);
}
