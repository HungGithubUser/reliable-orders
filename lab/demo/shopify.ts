// Plays Shopify: builds a small paid order and signs it the way Shopify does.
import { createHmac, randomUUID } from "node:crypto";

export function paidOrder(id: string, changes: object = {}) {
  return {
    id: Number(id), // rounded when it is too big, just as JSON.parse does
    admin_graphql_api_id: `gid://shopify/Order/${id}`,
    name: `#${id.slice(-4)}`,
    line_items: [{
      admin_graphql_api_id: `gid://shopify/LineItem/${id}1`,
      sku: "BOOK-DINO", name: "Dinosaur colouring book", quantity: 1, current_quantity: 1,
    }],
    shipping_address: {
      name: "Zoë Example", address1: "123 Example Street", address2: null, city: "Louisville", zip: "40202",
      province_code: "KY", country_code: "US", phone: "555-555-0100",
    },
    ...changes,
  };
}

export function sendWebhook(shopUrl: string, secret: string, order: object | string, headers: Record<string, string> = {}) {
  const body = typeof order === "string" ? order : JSON.stringify(order);
  return fetch(`${shopUrl}/webhooks/orders-paid`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-shopify-topic": "orders/paid",
      "x-shopify-webhook-id": randomUUID(),
      "x-shopify-hmac-sha256": createHmac("sha256", secret).update(body).digest("base64"),
      ...headers,
    },
    body,
  });
}
