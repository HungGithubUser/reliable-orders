import { readFileSync } from "node:fs";
import { settings } from "./settings.ts";

type Book = { title: string; pod_package_id: string; cover: string; interior: string };
const books = new Map<string, Book>(
  Object.entries(JSON.parse(readFileSync(new URL("../books.json", import.meta.url), "utf8"))),
);

/** The parts of a Shopify order that we use. */
export type ShopifyOrder = {
  admin_graphql_api_id: string;
  name: string;
  line_items: { admin_graphql_api_id: string; sku: string | null; name: string; quantity: number; current_quantity?: number }[];
  shipping_address?: {
    name: string; address1: string; address2: string | null; city: string; zip: string;
    province_code: string | null; country_code: string; phone: string | null; company?: string | null;
  } | null;
};

/**
 * "gid://shopify/Order/820982911946154508" -> "820982911946154508".
 * The plain "id" field can be too big for a JavaScript number, which would
 * round it, and two orders could then look like one.
 */
export const idFrom = (gid: string) => gid.split("/").pop()!;

/** Turns a shop order into what the printer needs, or says why that is impossible. */
export function toPrintRequest(order: ShopifyOrder): { request: object } | { problem: string } {
  const to = order.shipping_address;
  if (!to) return { problem: "it has no delivery address" };

  const lines = [];
  for (const item of order.line_items) {
    const quantity = item.current_quantity ?? item.quantity;
    if (quantity === 0) continue; // removed from the order
    const book = books.get(item.sku ?? "");
    if (!book) return { problem: `"${item.name}" is not in books.json` };
    lines.push({
      external_id: idFrom(item.admin_graphql_api_id),
      title: book.title,
      quantity,
      printable_normalization: {
        pod_package_id: book.pod_package_id,
        cover: { source_url: book.cover },
        interior: { source_url: book.interior },
      },
    });
  }
  if (lines.length === 0) return { problem: "there is nothing in it to print" };

  return {
    request: {
      external_id: printerReference(idFrom(order.admin_graphql_api_id)),
      contact_email: settings.contactEmail,
      shipping_level: "MAIL",
      shipping_address: {
        name: to.name, organization: to.company || undefined,
        street1: to.address1, street2: to.address2 ?? "", city: to.city,
        state_code: to.province_code ?? "", postcode: to.zip, country_code: to.country_code,
        phone_number: to.phone || undefined, // left out: Lulu then uses the number in your account
      },
      line_items: lines,
    },
  };
}

/** Our reference on the print job. We search for it before we send. */
export const printerReference = (orderId: string) => `shopify-${orderId}`;
