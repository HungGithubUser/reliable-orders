import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { after, afterEach, beforeEach, test } from "node:test";
import pg from "pg";
import { paidOrder, sendWebhook } from "../demo/shopify.ts";
import { rejectPdf, startStandIn } from "../stand-in/printer.ts";

// The tests start the real server as its own process, so they can also kill it.
const SECRET = "test-secret";
const db = new pg.Pool({ connectionString: process.env.DATABASE_URL });
let printer: Awaited<ReturnType<typeof startStandIn>>;
let servers: ChildProcess[] = [];

beforeEach(async () => {
  await db.query("DROP TABLE IF EXISTS print_orders");
  printer = await startStandIn();
});
afterEach(async () => {
  await Promise.all(servers.map(kill));
  servers = [];
  printer.stop();
});
after(() => db.end());

async function startServer(changes: Record<string, string> = {}) {
  const child = spawn(process.execPath, ["src/server.ts"], {
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      ...process.env, PORT: "0", SHOPIFY_CLIENT_SECRET: SECRET, CONTACT_EMAIL: "owner@example.com",
      PRINT_API_URL: printer.url, PRINT_API_KEY: "k", PRINT_API_SECRET: "s", NOTICE_URL: `${printer.url}/notices`,
      POLL_MS: "50", TRY_MS: "1500", RETRY_MS: "100", WATCH_MS: "100", ...changes,
    },
  });
  servers.push(child);
  child.stderr!.on("data", (text) => process.env.SHOW_LOGS && process.stderr.write(text));
  const url = await new Promise<string>((resolve, reject) => {
    child.once("exit", (code) => reject(new Error(`the server stopped (${code})`)));
    child.stdout!.on("data", (text) => {
      const port = /Listening on port (\d+)/.exec(String(text))?.[1];
      if (port) resolve(`http://127.0.0.1:${port}`);
    });
  });
  const send = async (order: object | string, headers?: Record<string, string>) =>
    (await sendWebhook(url, SECRET, order, headers)).status;
  return { child, send };
}

async function kill(child: ChildProcess) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  child.kill("SIGKILL");
  await once(child, "exit");
}

async function until(what: string, done: () => boolean | Promise<boolean>, seconds = 10) {
  const end = Date.now() + seconds * 1_000;
  while (!(await done())) {
    if (Date.now() > end) assert.fail(`waited ${seconds} seconds for: ${what}`);
    await pause(20);
  }
}
const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const orders = async () => (await db.query("SELECT * FROM print_orders ORDER BY order_id")).rows;
const allHave = (status: string) => async () => (await orders()).every((order) => order.status === status);

/** Waits until every order is at the printer, and a little longer in case a second job follows. */
async function settled() {
  await until("all orders at the printer", allHave("at_printer"));
  await pause(500);
}

test("the same webhook twice gives one print job", async () => {
  const { send } = await startServer();
  const order = paidOrder("5001");
  const delivery = { "x-shopify-webhook-id": "delivery-1" };

  assert.equal(await send(order, delivery), 200);
  await settled();
  assert.equal(await send(order, delivery), 200, "Shopify stops only when it gets 200");
  assert.equal(await send(order, { "x-shopify-webhook-id": "delivery-2" }), 200);
  assert.equal((await orders()).length, 1, "saved orders");
  await settled();
  assert.equal(printer.state.jobs.length, 1, "print jobs");
});

test("two webhooks at the same moment, on two servers, give one print job", async () => {
  const [one, two] = await Promise.all([startServer(), startServer()]);
  printer.state.searchDelayMs = 500; // time enough for a second server to do the same work

  // Hold back all writes until both requests are ready to write.
  const lock = await db.connect();
  await lock.query("BEGIN; LOCK TABLE print_orders IN SHARE ROW EXCLUSIVE MODE");
  const answers = Promise.all([one.send(paidOrder("5001")), two.send(paidOrder("5001"))]);
  await until("both requests at the lock", async () => {
    const { rows } = await db.query(
      "SELECT count(*)::int AS n FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%INSERT INTO print_orders%'");
    return rows[0].n === 2;
  });
  await lock.query("COMMIT");
  lock.release();

  assert.deepEqual(await answers, [200, 200]);
  assert.equal((await orders()).length, 1, "saved orders");
  await until("the print job", () => printer.state.jobs.length > 0);
  await pause(1_000);
  assert.equal(printer.state.jobs.length, 1, "print jobs");
  await settled();
});

test("the server dies after it saved the order: the next one sends it", async () => {
  const first = await startServer({ POLL_MS: "600000" }); // it will not get to the printer
  await pause(200);
  assert.equal(await first.send(paidOrder("5001")), 200);
  await kill(first.child);
  assert.equal(printer.state.posts, 0);

  await startServer();
  await until("the print job", () => printer.state.jobs.length === 1);
  await settled();
  assert.equal(printer.state.jobs.length, 1, "print jobs");
});

test("the server dies when it has started on the order but not sent it: the next one sends it", async () => {
  printer.state.hangOn = "search";
  const first = await startServer();
  await first.send(paidOrder("5001"));
  await until("the server at work", () => printer.state.searches === 1);
  await kill(first.child);
  assert.equal(printer.state.posts, 0);

  printer.state.hangOn = null;
  await startServer();
  await until("the print job", () => printer.state.jobs.length === 1);
  await settled();
  assert.equal(printer.state.jobs.length, 1, "print jobs");
});

test("the printer takes the job but its answer is lost: no second job", async () => {
  printer.state.loseAnswers = 1;
  const { send } = await startServer();
  await send(paidOrder("5001"));
  await settled();

  assert.equal(printer.state.jobs.length, 1, "print jobs");
  assert.equal((await orders())[0].print_job_id, "1", "we know the job number after all");
});

test("the answer is lost and the printer shows the job late: no second job", async () => {
  printer.state.loseAnswers = 1;
  printer.state.showAfterMs = 3_000; // many tries later
  const { send } = await startServer();
  await send(paidOrder("5001"));
  await settled();

  assert.equal(printer.state.jobs.length, 1, "print jobs");
  assert.equal((await orders())[0].print_job_id, "1");
  assert.ok((await orders())[0].tries >= 3, "it looked several times");
  assert.equal(printer.state.notices.length, 0);
});

test("the answer is lost and the job never shows up: not sent again, the owner is asked to look", async () => {
  printer.state.loseAnswers = 1;
  printer.state.showAfterMs = 3_600_000;
  const { send } = await startServer({ UNCLEAR_MS: "1000" });
  await send(paidOrder("5001"));
  await until("a message to the owner", () => printer.state.notices.length > 0);
  await pause(1_000);

  assert.equal(printer.state.posts, 1, "times sent to the printer");
  assert.equal((await orders())[0].status, "needs_owner");
  assert.equal(printer.state.notices.length, 1);
  assert.match(printer.state.notices[0], /#5001 .*did not send it again.*shopify-5001/);
});

test("the printer is too busy and says so: the order is sent again", async () => {
  printer.state.turnAway = 429;
  const { send } = await startServer();
  await send(paidOrder("5001"));
  await settled();
  assert.equal(printer.state.posts, 2, "times sent to the printer");
  assert.equal(printer.state.jobs.length, 1, "print jobs");
});

test("the server dies while the printer takes the job: no second job", async () => {
  printer.state.hangOn = "create";
  const first = await startServer();
  await first.send(paidOrder("5001"));
  await until("the job at the printer", () => printer.state.jobs.length === 1);
  await kill(first.child);

  printer.state.hangOn = null;
  await startServer();
  await settled();
  assert.equal(printer.state.jobs.length, 1, "print jobs");
});

test("the printer is down for a while: the order waits, the owner hears about it, then it is sent once", async () => {
  printer.state.down = true;
  const { send } = await startServer({ WARN_AT_TRY: "3" });
  assert.equal(await send(paidOrder("5001")), 200, "the shop does not notice");
  await until("a message to the owner", () => printer.state.notices.length > 0);
  await until("more tries", async () => (await orders())[0].tries >= 5);

  printer.state.down = false;
  await settled();
  assert.equal(printer.state.jobs.length, 1, "print jobs");
  assert.equal(printer.state.notices.length, 1, "one message, not one for each try");
  assert.match(printer.state.notices[0], /#5001 .*keep trying/);
});

test("the database clock was a day ahead: the order does not wait a day", async () => {
  const first = await startServer({ POLL_MS: "600000" });
  await pause(200);
  await first.send(paidOrder("5001"));
  await kill(first.child);
  await db.query("UPDATE print_orders SET next_try_at = now() + interval '1 day'");

  await startServer();
  await settled();
  assert.equal(printer.state.jobs.length, 1, "print jobs");
});

test("the printer refuses the order: no more tries, and the owner gets a message", async () => {
  printer.state.failNotices = 1; // the first message does not get through either
  const { send } = await startServer();
  const order = paidOrder("5001");
  order.shipping_address.phone = "";
  await send(order);
  await until("a message to the owner", () => printer.state.notices.length > 0);
  // The owner may have ordered it by hand by now, so a late second report must not start it again.
  assert.equal(await send(order), 200);
  await pause(1_000);

  assert.equal(printer.state.posts, 1, "tries at the printer");
  assert.equal((await orders())[0].status, "needs_owner");
  assert.equal(printer.state.notices.length, 1);
  assert.match(printer.state.notices[0], /#5001 .*NOT sent.*phone_number/);
});

test("an order that we cannot turn into a print job also reaches the owner", async () => {
  const { send } = await startServer();
  assert.equal(await send(paidOrder("5001", { shipping_address: null })), 200);
  const unknown = paidOrder("5002");
  unknown.line_items[0].sku = "MUG";
  assert.equal(await send(unknown), 200);
  await until("two messages", () => printer.state.notices.length === 2);

  assert.match(printer.state.notices[0], /#5001 .*no delivery address/);
  assert.match(printer.state.notices[1], /#5002 .*not in books\.json/);
  assert.equal(printer.state.posts, 0);
});

test("a message that is refused every time does not hold back the others", async () => {
  printer.state.refuseNotice = "#5001";
  const { send } = await startServer();
  await send(paidOrder("5001", { shipping_address: null }));
  await send(paidOrder("5002", { shipping_address: null }));
  await until("the second message", () => printer.state.notices.some((text) => /#5002/.test(text)));
  assert.equal(printer.state.notices.length, 1, "only the second message arrived");

  printer.state.refuseNotice = null; // the first one was not given up
  await until("the first message", () => printer.state.notices.some((text) => /#5001/.test(text)));
});

test("a database made by the first version: the owner still gets the messages, old and new", async () => {
  printer.state.failNotices = 1_000;
  const first = await startServer();
  await first.send(paidOrder("5001", { shipping_address: null }));
  await kill(first.child);
  await db.query("ALTER TABLE print_orders DROP COLUMN notice_try_at"); // the first version did not have it
  printer.state.failNotices = 0;

  const { send } = await startServer();
  await until("the message that was waiting", () => printer.state.notices.some((text) => /#5001/.test(text)));
  await send(paidOrder("5002", { shipping_address: null }));
  await until("a new message", () => printer.state.notices.some((text) => /#5002/.test(text)));
});

test("different orders with almost the same number are all printed", async () => {
  const { send } = await startServer();
  // The first two are the same number to JavaScript; the third is the start of the first.
  const ids = ["820982911946154508", "820982911946154509", "82098291194615450"];
  for (const id of ids) {
    await send(paidOrder(id));
    await settled();
  }
  assert.deepEqual(printer.state.jobs.map((job) => job.external_id), ids.map((id) => `shopify-${id}`));
});

test("only a paid order that Shopify signed is accepted", async () => {
  const { send } = await startServer();
  const order = paidOrder("5001");
  assert.equal(await send(order, { "x-shopify-hmac-sha256": "" }), 401);
  assert.equal(await send(order, { "x-shopify-hmac-sha256": Buffer.alloc(32).toString("base64") }), 401);
  assert.equal(await send(order, { "x-shopify-topic": "orders/create" }), 400);
  assert.equal((await orders()).length, 0);

  // The signature is over the bytes as sent, here with spaces and line breaks.
  assert.equal(await send(JSON.stringify(order, null, 2)), 200);
  assert.equal((await orders()).length, 1);
});

test("a report that is turned away leaves a line in the log, without order data", async () => {
  const { child, send } = await startServer();
  let log = "";
  child.stdout!.on("data", (text) => (log += text));
  child.stderr!.on("data", (text) => (log += text));

  assert.equal(await send(paidOrder("5001"), { "x-shopify-hmac-sha256": Buffer.alloc(32).toString("base64") }), 401);
  await until("a line about the signature", () => /signature is wrong.*\n/.test(log));
  assert.equal(await send(paidOrder("5001"), { "x-shopify-topic": "orders/create" }), 400);
  await until("a line about the topic", () => /not orders\/paid.*\n/.test(log));
  assert.doesNotMatch(log, /5001|Zo|Example|40202|555|test-secret/);
});

test("the company goes to the printer, and a missing phone number is left out", async () => {
  const { send } = await startServer();
  const address = paidOrder("5001").shipping_address;
  await send(paidOrder("5001", { shipping_address: { ...address, company: "Acme Ltd" } }));
  await settled();
  assert.equal((printer.state.jobs[0]!.shipping_address as any).organization, "Acme Ltd");

  await send(paidOrder("5002", { shipping_address: { ...address, phone: "" } }));
  await send(paidOrder("5003", { shipping_address: { ...address, phone: null, company: "" } }));
  for (const { print_request } of (await orders()).slice(1)) {
    assert.equal("phone_number" in print_request.shipping_address, false, "an empty phone number in the request");
    assert.equal("organization" in print_request.shipping_address, false, "an empty company in the request");
  }
});

test("a huge request is turned away and nothing personal goes to the log", async () => {
  const { child, send } = await startServer();
  let log = "";
  child.stdout!.on("data", (text) => (log += text));
  child.stderr!.on("data", (text) => (log += text));

  assert.equal(await send("x".repeat(6_000_000)), 413);
  assert.equal(await send('Zoë Example, 123 Example Street'), 500, "signed, but not an order");
  const order = paidOrder("5001");
  order.shipping_address.phone = "";
  await send(order);
  await until("a message to the owner", () => printer.state.notices.length > 0);
  assert.match(log, /#5001/);
  assert.doesNotMatch(log, /Zo|Example|40202|test-secret/);
});

/** One order that the printer has taken. Its status is ours to change. */
async function orderAtPrinter(changes: Record<string, string> = {}, order: object = paidOrder("5001")) {
  const server = await startServer(changes);
  await server.send(order);
  await settled();
  return { ...server, job: printer.state.jobs[0]! };
}

/** Waits until the service has asked for the status a few more times. */
async function moreChecks() {
  const enough = printer.state.checks + 4;
  await until("more status checks", () => printer.state.checks >= enough);
}

test("the printer rejects the PDF afterwards: one message, also after a restart", async () => {
  const { child, job } = await orderAtPrinter();
  printer.state.failNotices = 1;
  rejectPdf(job);
  await until("the message sent and saved as sent", async () => (await orders())[0].notice_sent_at !== null);
  await kill(child);
  await startServer();
  await pause(1_000);

  assert.equal(printer.state.notices.length, 1, "messages");
  assert.match(printer.state.notices[0], /#5001 .*print job 1\b.*rejected.*Dinosaur.*inside: Fonts are not embedded.*order .* by hand/);
  assert.equal((await orders())[0].status, "needs_owner");
  assert.equal(printer.state.posts, 1, "times sent to the printer");
});

test("the server dies between a rejection and the message: the next one sends it", async () => {
  const { child, job } = await orderAtPrinter();
  printer.state.failNotices = 1_000;
  rejectPdf(job);
  await until("the rejection saved", allHave("needs_owner"));
  await kill(child);
  assert.equal(printer.state.notices.length, 0);

  printer.state.failNotices = 0;
  await startServer();
  await until("a message to the owner", () => printer.state.notices.length > 0);
  await pause(500);
  assert.equal(printer.state.notices.length, 1, "messages");
});

test("the database connection breaks while a message is on its way: the service goes on", async () => {
  const { child, send } = await startServer();
  printer.state.noticeDelayMs = 1_000;
  await send(paidOrder("5001", { shipping_address: null }));
  await until("the message on its way", () => printer.state.notices.length > 0);
  const { rowCount } = await db.query(
    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'");
  assert.equal(rowCount, 1, "connections cut");
  await pause(500);
  assert.equal(child.exitCode, null, "the server still runs");
  assert.equal(await send(paidOrder("5002")), 200);
  // Saving "sent" failed on the broken connection, so the message comes once more on a new one.
  await until("the message saved as sent", async () => (await orders())[0].notice_sent_at !== null);
  assert.equal(printer.state.notices.length, 2, "messages");
});

test("the server's machine vanishes while a message is on its way: the next one sends it", async () => {
  // The server reaches the database through this. When the server is gone, the database is not told, as after a power cut.
  const kept: Socket[] = [];
  const { hostname, port } = new URL(process.env.DATABASE_URL!);
  const between = createServer((server) => {
    const database = connect(Number(port || 5432), hostname);
    kept.push(database);
    for (const socket of [server, database]) socket.on("error", () => {});
    server.pipe(database, { end: false });
    database.pipe(server);
  });
  await new Promise<void>((resolve) => between.listen(0, resolve));
  try {
    const url = new URL(process.env.DATABASE_URL!);
    url.hostname = "127.0.0.1";
    url.port = String((between.address() as AddressInfo).port);
    const first = await startServer({ DATABASE_URL: url.href });
    printer.state.noticeDelayMs = 1_000;
    await first.send(paidOrder("5001", { shipping_address: null }));
    await until("the message on its way", () => printer.state.notices.length > 0);
    await kill(first.child);

    await startServer();
    await until("the message from the next server", () => printer.state.notices.length === 2, 45);
  } finally {
    kept.forEach((socket) => socket.destroy());
    between.close();
  }
});

test("the job stays unpaid: one message, also after a restart, and a later problem is still told", async () => {
  const { child, job } = await orderAtPrinter({ UNPAID_MS: "500" });
  job.status.name = "UNPAID";
  await until("a message to the owner", () => printer.state.notices.length > 0);
  await moreChecks();
  await kill(child);
  await startServer({ UNPAID_MS: "500" });
  await moreChecks();
  // A payment that fails brings the same problem back. The owner knows it already.
  job.status.name = "PAYMENT_IN_PROGRESS";
  await moreChecks();
  job.status.name = "UNPAID";
  await pause(700);
  await moreChecks();
  assert.equal(printer.state.notices.length, 1, "messages");
  assert.match(printer.state.notices[0], /#5001 .*print job 1\b.*payment.*pay/i);

  job.status.name = "CANCELED";
  await until("a second message", () => printer.state.notices.length === 2);
  assert.match(printer.state.notices[1], /#5001 .*print job 1\b.*cancelled/);
});

test("the job is paid in time and shipped: no message, and we stop watching", async () => {
  const { send, job } = await orderAtPrinter({ UNPAID_MS: "1500", STUCK_MS: "1500" });
  job.status.name = "UNPAID";
  await moreChecks();
  assert.equal(printer.state.notices.length, 0, "a job may be unpaid for a moment");
  for (const status of ["PRODUCTION_DELAYED", "IN_PRODUCTION"]) { // each may take days
    job.status.name = status;
    await pause(2_000);
  }
  job.status.name = "SHIPPED";
  await until("the end", allHave("shipped"));
  const { checks } = printer.state;
  await pause(500);
  assert.equal(printer.state.checks, checks, "status checks after shipping");

  await send(paidOrder("5002"));
  await until("the second job", () => printer.state.jobs.length === 2);
  printer.state.jobs[1]!.status.name = "DELIVERED"; // we were away while it was "shipped"
  await until("the end of the second", allHave("shipped"));
  assert.equal(printer.state.notices.length, 0, "messages");
});

test("a problem during production, or with only one of the books, reaches the owner", async () => {
  const { send, job } = await orderAtPrinter();
  await send(paidOrder("5002"));
  await settled();
  job.status.name = "ERROR";
  printer.state.jobs[1]!.status.name = "IN_PRODUCTION";
  printer.state.jobs[1]!.line_items[0]!.status = { name: "ERROR", messages: { error: "Paper is out of stock" } };
  await until("two messages", () => printer.state.notices.length === 2);
  await send(paidOrder("5003"));
  await until("the third job", () => printer.state.jobs.length === 3);
  const text = { printable_normalization: { interior: "Not a list" } }; // not as documented
  printer.state.jobs[2]!.line_items[0]!.status = { name: "REJECTED", messages: text };
  printer.state.jobs[2]!.status.name = "REJECTED";
  await until("three messages", () => printer.state.notices.length === 3);

  const notices = [...printer.state.notices].sort();
  assert.match(notices[0], /#5001 .*print job 1\b.*Ask the printer/);
  assert.match(notices[1], /#5002 .*print job 2\b.*Paper is out of stock.*Ask the printer/);
  assert.match(notices[2], /#5003 .*print job 3\b.*rejected.*inside: Not a list/);
});

test("the job makes no progress, or we cannot see its status: one message", async () => {
  const { send } = await orderAtPrinter({ STUCK_MS: "1500" });
  await until("a message about the first order", () => printer.state.notices.length > 0);
  assert.match(printer.state.notices[0], /#5001 .*print job 1\b.*CREATED/);

  await send(paidOrder("5002"));
  await until("the second job", async () => (await orders())[1]?.status === "at_printer");
  printer.state.jobs[1]!.status.name = "IN_PRODUCTION";
  await moreChecks();
  printer.state.down = true;
  await until("messages that we see nothing", () => printer.state.notices.length === 3);
  await pause(700);
  assert.equal(printer.state.notices.length, 3, "messages");
  assert.ok(printer.state.notices.slice(1).every((text) => /cannot see/.test(text)));
  assert.ok(printer.state.notices.some((text) => /#5002 .*cannot see/.test(text)));
});

test("the database clock was a day ahead: we do not stop watching for a day", async () => {
  const { child, job } = await orderAtPrinter();
  await kill(child);
  await db.query("UPDATE print_orders SET checked_at = now() + interval '1 day'");
  rejectPdf(job);
  await startServer();
  await until("a message to the owner", () => printer.state.notices.length > 0);
});

test("two servers watch the same job: one message", async () => {
  const { job } = await orderAtPrinter({ UNPAID_MS: "300" });
  printer.state.noticeDelayMs = 500; // time enough for the other server to send it too
  await startServer({ UNPAID_MS: "300" });
  job.status.name = "UNPAID";
  await until("a message to the owner", () => printer.state.notices.length > 0);
  await pause(1_500); // longer than a notice takes
  assert.equal(printer.state.notices.length, 1, "messages");
});

test("nothing personal from the printer's answers goes to the log", async () => {
  const { child, send, job } = await orderAtPrinter();
  let log = "";
  child.stdout!.on("data", (text) => (log += text));
  child.stderr!.on("data", (text) => (log += text));

  printer.state.garbled = true;
  await send(paidOrder("5002")); // the search gets the bad answer too
  await until("two failed kinds of request", () => /status of print job 1/.test(log) && /#5002, try/.test(log));
  printer.state.garbled = false;
  job.line_items[0]!.status = { name: "REJECTED", messages: { error: "Cannot send to 123 Example Street" } };
  job.status.name = "REJECTED";
  await until("a message to the owner", () => printer.state.notices.length > 0);
  assert.match(log, /#5001.*REJECTED/);
  assert.doesNotMatch(log, /Zo|Example|40202/);
});
