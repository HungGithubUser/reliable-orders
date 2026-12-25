import { createHmac, timingSafeEqual } from "node:crypto";
import type { IncomingMessage } from "node:http";
import { db } from "./db.ts";
import { idFrom, toPrintRequest, type ShopifyOrder } from "./order.ts";
import { settings } from "./settings.ts";

const MAX_BYTES = 5_000_000; // our own limit; an order is far smaller

/** Shopify signs the exact bytes it sends, so check them before reading the JSON. */
function isFromShopify(rawBody: Buffer, signature: string | undefined): boolean {
  const expected = createHmac("sha256", settings.shopifySecret).update(rawBody).digest();
  const given = Buffer.from(signature ?? "", "base64");
  return given.length === expected.length && timingSafeEqual(given, expected);
}

/**
 * Saves a paid order and returns the HTTP status for Shopify. It does not call
 * the printer: Shopify waits only 5 seconds. worker.ts does that afterwards.
 */
export async function receivePaidOrder(req: IncomingMessage): Promise<number> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size <= MAX_BYTES) chunks.push(chunk);
  }
  if (size > MAX_BYTES) return 413;
  const rawBody = Buffer.concat(chunks);

  if (!isFromShopify(rawBody, req.headers["x-shopify-hmac-sha256"] as string | undefined)) {
    console.error("Turned away a report: the signature is wrong. If this repeats, check SHOPIFY_CLIENT_SECRET.");
    return 401;
  }
  if (req.headers["x-shopify-topic"] !== "orders/paid") { // never print an unpaid order
    console.error("Turned away a report: its topic is not orders/paid. Check the webhook in Shopify.");
    return 400;
  }

  const order: ShopifyOrder = JSON.parse(rawBody.toString("utf8"));
  const orderId = idFrom(order.admin_graphql_api_id);
  const result = toPrintRequest(order);
  const problem = "problem" in result ? result.problem : null;

  // Shopify can send the same order again, even twice at the same moment.
  // order_id is the primary key, so the database keeps only the first one.
  const saved = await db.query(
    `INSERT INTO print_orders (order_id, order_name, status, print_request, last_error, notice)
     VALUES ($1, $2, $3, $4, $5, $6)
     ON CONFLICT (order_id) DO NOTHING`,
    [
      orderId,
      order.name,
      problem ? "needs_owner" : "waiting",
      "request" in result ? result.request : null,
      problem,
      problem && refusedNotice(order.name, problem),
    ],
  );
  console.log(`Order ${order.name}: ${saved.rowCount ? "saved" : "already known, nothing to do"}`);
  return 200;
}

export const refusedNotice = (orderName: string, reason: string) =>
  `Order ${orderName} is paid but was NOT sent to the printer: ${reason}. ` +
  `It will not be tried again, so please order this one by hand.`;
