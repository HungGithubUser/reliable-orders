// docker compose exec app node demo/send-order.ts
import { paidOrder, sendWebhook } from "./shopify.ts";

const printer = process.env.PRINT_API_URL!;
const get = async (path: string) =>
  (await fetch(printer + path, { headers: { authorization: "Bearer stand-in" } })).json() as Promise<any>;
const send = (order: object) => sendWebhook("http://127.0.0.1:3000", process.env.SHOPIFY_CLIENT_SECRET!, order);

const id = String(Date.now());
const order = paidOrder(id);
console.log(`Order ${order.name} is paid. The shop reports it 3 times ...`);
await Promise.all([send(order), send(order), send(order)]);

const noPhone = paidOrder(String(Number(id) + 1));
noPhone.shipping_address.phone = "";
console.log(`Order ${noPhone.name} is paid, but has no phone number for the courier ...`);
await send(noPhone);

const badPdf = paidOrder(String(Number(id) + 2));
badPdf.line_items[0]!.sku = "BOOK-BROKEN";
console.log(`Order ${badPdf.name} is paid. The printer takes it, but later finds a fault in the PDF ...`);
await send(badPdf);

let notices: string[] = [];
let jobs = 0;
for (let i = 0; i < 40 && !(notices.length === 2 && jobs); i++) {
  await new Promise((resolve) => setTimeout(resolve, 500));
  jobs = (await get(`/print-jobs/?search=shopify-${id}`)).count;
  notices = (await get("/notices")).filter((text: string) => text.includes(noPhone.name) || text.includes(badPdf.name));
}
console.log(`\nPrint jobs for ${order.name}: ${jobs}`);
for (const notice of notices) console.log(`Message to the owner: ${notice}`);
if (jobs !== 1 || notices.length !== 2) {
  console.error("Expected 1 print job and 2 messages");
  process.exitCode = 1;
}
