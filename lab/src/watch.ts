import { db } from "./db.ts";
import { getPrintJob, type PrintJob } from "./print-api.ts";
import { settings } from "./settings.ts";

/**
 * Asks the printer for the status of one job that it has. Returns false when no job is due.
 * Lulu can also call us when a status changes, but it stops doing that after 5 failed calls
 * (https://api.lulu.com/docs/, "Webhooks"). Asking also works after we were away.
 */
export async function checkNextJob(): Promise<boolean> {
  // Reserved in the same way as in worker.ts. A time in the future means a changed clock.
  const { rows } = await db.query(
    `UPDATE print_orders SET checked_at = now()
     WHERE order_id = (
       SELECT order_id FROM print_orders
       WHERE status = 'at_printer' AND checked_at NOT BETWEEN now() - $1 * interval '1 millisecond' AND now()
       ORDER BY checked_at LIMIT 1
       FOR UPDATE SKIP LOCKED)
     RETURNING order_id, order_name, print_job_id, seen_at < now() - $2 * interval '1 millisecond' AS blind`,
    [settings.watchMs, settings.stuckMs],
  );
  const order = rows[0];
  if (!order) return false;
  const about = `Order ${order.order_name} (print job ${order.print_job_id})`;

  // "told" is saved together with the message, so the owner hears of each problem once.
  const tell = (problem: string, text: string, status = "at_printer") =>
    db.query(
      `UPDATE print_orders SET status = $4, told = told || $2::text, notice = $3, notice_sent_at = NULL
       WHERE order_id = $1 AND status = 'at_printer' AND $2 <> ALL(told)`,
      [order.order_id, problem, text, status]);

  let job: PrintJob;
  try {
    job = await getPrintJob(order.print_job_id);
  } catch (error) {
    console.error(`Could not get the status of print job ${order.print_job_id}:`, error instanceof Error ? error.message : "unknown");
    if (order.blind) {
      await tell("blind", `${about}: we cannot see its status at the printer any more. We keep trying. ` +
        `Please look in your printer account if this job is going well.`);
    }
    return true;
  }

  const { rows: [seen] } = await db.query(
    `UPDATE print_orders SET seen_at = now(), printer_status = $2,
       printer_status_since = CASE WHEN printer_status = $2 THEN printer_status_since ELSE now() END
     WHERE order_id = $1
     RETURNING extract(epoch FROM now() - printer_status_since)::float8 * 1000 AS ms`,
    [order.order_id, job.status]);
  const reason = job.reason && ` The printer says: ${job.reason}.`;

  switch (job.status) {
    case "SHIPPED":
    case "DELIVERED":
      await db.query(`UPDATE print_orders SET status = 'shipped' WHERE order_id = $1 AND status = 'at_printer'`, [order.order_id]);
      break;
    case "REJECTED":
      await tell(job.status, `${about}: the printer rejected it, so it will not be printed.${reason} ` +
        `Please correct this (often it is the PDF file), then order this one by hand. We will not send it again.`, "needs_owner");
      break;
    case "CANCELED":
      await tell(job.status, `${about}: it was cancelled, so it will not be printed.${reason} ` +
        `If you did not do this, ask the printer why. Then order it by hand or pay your customer back.`, "needs_owner");
      break;
    case "ERROR":
      await tell(job.status, `${about}: there is a problem with one or more books.${reason} ` +
        `Ask the printer what will happen. Do not order again before you know, or it may be printed twice.`, "needs_owner");
      break;
    case "PRODUCTION_DELAYED": // paid; Lulu waits a while before it prints
    case "PRODUCTION_READY":
    case "IN_PRODUCTION":
      return true; // going well, and it may take days
    case "UNPAID":
      if (seen.ms > settings.unpaidMs) {
        await tell(job.status, `${about}: it is waiting for your payment and will not be printed before that. ` +
          `Please pay it in your printer account. If you saved a card there, check that card.`);
      }
      break;
    default:
      if (seen.ms > settings.stuckMs) {
        await tell("stuck", `${about}: it makes no progress. Its status is still ${job.status}. ` +
          `Please look in your printer account or ask the printer. Do not order it again before that.`);
      }
  }
  console.log(`${about}: ${job.status}`); // not the reason: it can repeat the address
  return true;
}
