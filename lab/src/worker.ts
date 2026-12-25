import { db } from "./db.ts";
import { printerReference } from "./order.ts";
import { findOrCreatePrintJob, Refused, TurnedAway, Unclear } from "./print-api.ts";
import { settings } from "./settings.ts";
import { refusedNotice } from "./webhook.ts";

/** Sends one waiting order to the printer. Returns false when there is none. */
export async function sendNextOrder(): Promise<boolean> {
  // Reserve the order by moving its next try forward. No other server takes it
  // meanwhile, and if this server dies, the order comes up again by itself.
  const { rows } = await db.query(
    `UPDATE print_orders
     SET tries = tries + 1, next_try_at = now() + $1 * interval '1 millisecond'
     WHERE order_id = (
       SELECT order_id FROM print_orders
       WHERE status = 'waiting'
         -- We never wait longer than 15 minutes, so a later time means that the clock was changed.
         AND (next_try_at <= now() OR next_try_at > now() + interval '1 hour')
       ORDER BY next_try_at LIMIT 1
       FOR UPDATE SKIP LOCKED)
     RETURNING order_id, order_name, print_request, tries,
       sent_at < now() - $2 * interval '1 millisecond' AS sent_long_ago`,
    [settings.tryMs * 2, settings.unclearMs],
  );
  const order = rows[0];
  if (!order) return false;

  // "tries" makes sure that a server that was too slow changes nothing.
  const update = (set: string, ...values: unknown[]) =>
    db.query(`UPDATE print_orders SET ${set} WHERE order_id = $1 AND tries = $2 AND status = 'waiting'`,
      [order.order_id, order.tries, ...values]);

  // Only one try, on one server, ever gets a yes.
  const maySend = async () => {
    const { rowCount } = await db.query(
      `UPDATE print_orders SET sent_at = now()
       WHERE order_id = $1 AND tries = $2 AND status = 'waiting' AND sent_at IS NULL`,
      [order.order_id, order.tries]);
    return rowCount === 1;
  };

  let jobId: string;
  try {
    jobId = await findOrCreatePrintJob(printerReference(order.order_id), order.print_request, maySend);
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    // A refusal can repeat the customer's address, so it does not go to the log.
    console.error(`Order ${order.order_name}, try ${order.tries}: ${error instanceof Refused ? "refused, see last_error" : reason}`);

    if (error instanceof Refused) {
      await update(`status = 'needs_owner', last_error = $3, notice = $4, notice_sent_at = NULL`,
        reason, refusedNotice(order.order_name, `the printer refused it (${reason})`));
      return true;
    }
    if (error instanceof Unclear && order.sent_long_ago) {
      await update(`status = 'needs_owner', last_error = $3, notice = $4, notice_sent_at = NULL`, reason,
        `Order ${order.order_name} is paid, but it is not clear if the printer has it. We sent it once and got no clear answer. ` +
        `We did not send it again, because then it could be printed twice. Please look in your printer account for ` +
        `"${printerReference(order.order_id)}". If it is not there, order this one by hand.`);
      return true;
    }
    if (error instanceof TurnedAway) await update(`sent_at = NULL`);
    const wait = Math.min(settings.retryMs * 2 ** (order.tries - 1), 15 * 60_000);
    await update(`last_error = $3, next_try_at = now() + $4 * interval '1 millisecond'`, reason, wait);
    if (order.tries >= settings.warnAtTry) {
      await update(`notice = coalesce(notice, $3)`, // one message, not one for each try
        `Order ${order.order_name} is paid but the printer cannot be reached properly (${reason}). ` +
        `We keep trying. Please do not order it by hand, or it may be printed twice.`);
    }
    return true;
  }

  await update(`status = 'at_printer', print_job_id = $3, last_error = NULL, checked_at = now(), seen_at = now()`, jobId);
  console.log(`Order ${order.order_name}: print job ${jobId}`);
  return true;
}

/** Sends one notice to the owner. If that fails, it is tried again; at worst it arrives twice. */
export async function sendNextNotice(): Promise<boolean> {
  const client = await db.connect();
  try {
    await client.query("BEGIN");
    // One server at a time, or two could send the same notice. The lock ends with the transaction.
    // If this machine vanishes, PostgreSQL would wait for it for hours and keep the lock. So it gives up after 30 seconds;
    // that must be longer than the 10 seconds that the notice address gets below.
    const lock = await client.query(
      "SELECT pg_try_advisory_xact_lock(4712) AS mine, set_config('idle_in_transaction_session_timeout', '30s', true)");
    if (!lock.rows[0].mine) return false;
    const { rows } = await client.query(
      `SELECT order_id, notice FROM print_orders
       WHERE notice IS NOT NULL AND notice_sent_at IS NULL
         AND (notice_try_at <= now() OR notice_try_at > now() + interval '1 hour') -- as in sendNextOrder
       ORDER BY notice_try_at LIMIT 1`);
    if (!rows[0]) return false;
    const { order_id, notice } = rows[0];

    try {
      const response = await fetch(settings.noticeUrl, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ text: notice }),
        signal: AbortSignal.timeout(10_000),
      });
      if (!response.ok) throw new Error(`the notice address answered ${response.status}`);
    } catch (error) {
      await client.query(`UPDATE print_orders SET notice_try_at = now() + $2 * interval '1 millisecond' WHERE order_id = $1`,
        [order_id, settings.retryMs]);
      throw error;
    }
    await client.query(`UPDATE print_orders SET notice_sent_at = now() WHERE order_id = $1 AND notice = $2`, [order_id, notice]);
    return true;
  } finally {
    // Also after an error: what was sent stays saved as sent. A broken connection is thrown away.
    await client.query("COMMIT").then(() => client.release(), (error) => client.release(error));
  }
}

/** Repeats a job for as long as the server lives. */
export async function repeat(job: () => Promise<boolean>) {
  for (;;) {
    let wait = settings.pollMs;
    try {
      if (await job()) wait = 0;
    } catch (error) {
      console.error(`${job.name}:`, error instanceof Error ? error.message : error);
    }
    await new Promise((resolve) => setTimeout(resolve, wait));
  }
}
