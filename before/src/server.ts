import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { createTable } from "./db.ts";
import { settings } from "./settings.ts";
import { receivePaidOrder } from "./webhook.ts";
import { checkNextJob } from "./watch.ts";
import { repeat, sendNextNotice, sendNextOrder } from "./worker.ts";

await createTable();

const server = createServer(async (req, res) => {
  if (req.method !== "POST" || req.url !== "/webhooks/orders-paid") {
    res.writeHead(404).end();
    return;
  }
  try {
    res.writeHead(await receivePaidOrder(req)).end();
  } catch (error) {
    // Not saved. An answer outside 200-299 makes Shopify send it again later.
    // The whole error can contain the customer's address, so it is not logged.
    const reason = error instanceof SyntaxError ? "it is not JSON" : error instanceof Error ? error.message : "unknown";
    console.error("Could not save an order:", reason);
    res.writeHead(500).end();
  }
});
server.listen(settings.port, () => console.log(`Listening on port ${(server.address() as AddressInfo).port}`));

repeat(sendNextOrder);
repeat(checkNextJob);
repeat(sendNextNotice);
