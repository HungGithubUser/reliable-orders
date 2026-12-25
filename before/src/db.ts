import pg from "pg";
import { settings } from "./settings.ts";

export const db = new pg.Pool({
  connectionString: settings.databaseUrl,
  connectionTimeoutMillis: 3_000, // Shopify waits 5 seconds for an answer
  query_timeout: 10_000, // a dead connection must not stop the worker
});
db.on("error", (error) => console.error("Lost a database connection:", error.message));
// The line above covers only idle connections. One that is lost while we hold it would stop Node.
// The next query on it fails, and that error is handled where it happens.
db.on("connect", (client) => client.on("error", () => {}));

// waiting      we still have to send it to the printer
// at_printer   the printer has it; print_job_id is their number, and we watch it
// shipped      the printer sent the books; nothing left to do
// needs_owner  it will not be printed without a person; the notice says why
const schema = `
  CREATE TABLE IF NOT EXISTS print_orders (
    order_id       text PRIMARY KEY,
    order_name     text NOT NULL,
    status         text NOT NULL CHECK (status IN ('waiting', 'at_printer', 'shipped', 'needs_owner')),
    print_request  jsonb,
    print_job_id   text,
    sent_at        timestamptz, -- set just before we send it; then it is never sent again
    tries          int NOT NULL DEFAULT 0,
    next_try_at    timestamptz NOT NULL DEFAULT now(),
    last_error     text,
    notice         text,
    notice_sent_at timestamptz,
    notice_try_at  timestamptz NOT NULL DEFAULT now(), -- later after a failure, so the other notices go first
    checked_at     timestamptz, -- last time we asked for the status of the job
    seen_at        timestamptz, -- last time we got an answer
    printer_status text,
    printer_status_since timestamptz,
    told           text[] NOT NULL DEFAULT '{}', -- problems with the job that the owner knows
    created_at     timestamptz NOT NULL DEFAULT now()
  )`;

// The first version made the table without this column. We look first, because ALTER TABLE has to wait for everybody
// who uses the table, also when there is nothing to add.
const addMissingColumn = `
  DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'print_orders'::regclass AND attname = 'notice_try_at') THEN
      ALTER TABLE print_orders ADD COLUMN notice_try_at timestamptz NOT NULL DEFAULT now();
    END IF;
  END $$`;

export async function createTable() {
  const client = await db.connect();
  try {
    await client.query("BEGIN");
    await client.query("SELECT pg_advisory_xact_lock(4711)"); // two servers may start together
    await client.query(schema);
    await client.query(addMissingColumn);
    await client.query("COMMIT");
  } finally {
    client.release();
  }
}
