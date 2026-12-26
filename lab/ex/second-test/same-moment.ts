import { pool } from '../src/db.ts';

/**
 * Starts two calls that really overlap. It lets both read, but holds back every write to payments
 * until both are waiting. So a missing lock shows every time, not only when you are unlucky.
 */
export async function atTheSameMoment(first: () => Promise<void>, second: () => Promise<void>) {
  const gate = await pool.connect();
  try {
    await gate.query('BEGIN');
    await gate.query('LOCK TABLE payments IN SHARE ROW EXCLUSIVE MODE');
    const calls = Promise.allSettled([first(), second()]);
    for (let i = 0; i < 100; i++) {
      const { rows } = await pool.query(
        "SELECT count(*)::int AS waiting FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
      );
      if (rows[0].waiting >= 2) break;
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    await gate.query('COMMIT');
    return await calls;
  } finally {
    gate.release();
  }
}
