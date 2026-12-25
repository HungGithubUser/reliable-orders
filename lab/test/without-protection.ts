// Takes out one protection at a time and checks that the test for it fails.
import { spawnSync } from "node:child_process";
import { cpSync, mkdtempSync, readFileSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

type Change = [file: string, from: string, to: string];
const noKey: Change = ["src/db.ts", "text PRIMARY KEY", "text"];
const noConflictRule = "\n     ON CONFLICT (order_id) DO NOTHING";

const cases: { without: string; changes: Change[]; fails: string }[] = [
  {
    without: "the rule that an order is saved once",
    changes: [noKey, ["src/webhook.ts", noConflictRule, ""]],
    fails: "the same webhook twice",
  },
  {
    without: "the order number as key (the delivery number instead)",
    changes: [["src/webhook.ts", "      orderId,\n", `      req.headers["x-shopify-webhook-id"],\n`]],
    fails: "the same webhook twice",
  },
  {
    without: "a rule in the database (the code looks first, then saves)",
    changes: [
      noKey,
      ["src/webhook.ts", noConflictRule, ""],
      ["src/webhook.ts", "  const saved =", `  if ((await db.query("SELECT 1 FROM print_orders WHERE order_id = $1", [orderId])).rowCount) return 200;\n  const saved =`],
    ],
    fails: "two webhooks at the same moment",
  },
  {
    without: "reserving an order for one server, and sending only once",
    changes: [["src/worker.ts", "AND tries = $2 AND status = 'waiting' AND sent_at IS NULL", "AND $2::int > 0"], ["src/worker.ts", "next_try_at = now() + $1 * interval '1 millisecond'\n     WHERE", "next_try_at = now() + $1 * interval '0 millisecond'\n     WHERE"]],
    fails: "two webhooks at the same moment",
  },
  {
    without: "saving before the answer to Shopify",
    changes: [["src/server.ts", "res.writeHead(await receivePaidOrder(req)).end();", "res.writeHead(200).end(); setTimeout(() => receivePaidOrder(req), 300);"]],
    fails: "the server dies after it saved",
  },
  {
    without: "keeping an order open until it is really sent",
    changes: [["src/worker.ts", "SET tries = tries + 1,", "SET status = 'at_printer', tries = tries + 1,"]],
    fails: "the server dies when it has started",
  },
  {
    without: "looking before sending (answer lost)",
    changes: [["src/print-api.ts", "if (existing) return existing;", ""]],
    fails: "the printer takes the job but its answer is lost",
  },
  {
    without: "looking before sending (server died)",
    changes: [["src/print-api.ts", "if (existing) return existing;", ""]],
    fails: "the server dies while the printer takes the job",
  },
  {
    without: "sending only once (printer shows the job late)",
    changes: [["src/worker.ts", " AND sent_at IS NULL", ""]],
    fails: "the answer is lost and the printer shows the job late",
  },
  {
    without: "asking the owner when it stays unclear",
    changes: [["src/worker.ts", "error instanceof Unclear && order.sent_long_ago", "false"]],
    fails: "the answer is lost and the job never shows up",
  },
  {
    without: "sending again after the printer was too busy",
    changes: [["src/worker.ts", "if (error instanceof TurnedAway) await update(`sent_at = NULL`);", ""]],
    fails: "the printer is too busy",
  },
  {
    without: "care for a changed clock",
    changes: [["src/worker.ts", " OR next_try_at > now() + interval '1 hour'", ""]],
    fails: "the database clock was a day ahead: the order",
  },
  {
    without: "a limit on the size of a request",
    changes: [["src/webhook.ts", "return 413", "chunks.length = 0"]],
    fails: "a huge request",
  },
  {
    without: "keeping an unreadable order out of the log",
    changes: [["src/server.ts", 'error instanceof SyntaxError ? "it is not JSON" : ', ""]],
    fails: "a huge request",
  },
  {
    without: "trying again when the printer is down",
    changes: [["src/worker.ts", "if (error instanceof Refused)", "if (error instanceof Error)"]],
    fails: "the printer is down for a while",
  },
  {
    without: "the message about a delay",
    changes: [["src/worker.ts", "order.tries >= settings.warnAtTry", "false"]],
    fails: "the printer is down for a while",
  },
  {
    without: "stopping when the printer refuses",
    changes: [["src/worker.ts", "if (error instanceof Refused)", "if (false)"]],
    fails: "the printer refuses the order",
  },
  {
    without: "leaving an order alone that the owner has taken over",
    changes: [["src/webhook.ts", "DO NOTHING", "DO UPDATE SET status = 'waiting', sent_at = NULL, next_try_at = now()"]],
    fails: "the printer refuses the order",
  },
  {
    without: "sending a failed message again",
    changes: [["src/worker.ts", "if (!response.ok) throw new Error(`the notice", "if (false) throw new Error(`the notice"]],
    fails: "the printer refuses the order",
  },
  {
    without: "letting other messages go first after a refused one",
    changes: [["src/worker.ts", "SET notice_try_at = now() + $2 * interval '1 millisecond'", "SET notice_try_at = notice_try_at + $2 * interval '0 millisecond'"]],
    fails: "a message that is refused every time",
  },
  {
    without: "the new column in an existing table",
    changes: [["src/db.ts", "    await client.query(addMissingColumn);\n", ""]],
    fails: "a database made by the first version",
  },
  {
    without: "care for a connection that breaks while we use it",
    changes: [["src/db.ts", 'db.on("connect", (client) => client.on("error", () => {}));', ""]],
    fails: "the database connection breaks",
  },
  {
    without: "going on after a failed try to send a message",
    changes: [["src/worker.ts", "      console.error(`${job.name}:`, error instanceof Error ? error.message : error);\n", "      return;\n"]],
    fails: "the database connection breaks",
  },
  {
    without: "a time limit for a server that vanished",
    changes: [["src/worker.ts", ", set_config('idle_in_transaction_session_timeout', '30s', true)", ""]],
    fails: "the server's machine vanishes",
  },
  {
    without: "a message for an order without address",
    changes: [["src/webhook.ts", "problem && refusedNotice(order.name, problem)", "null"]],
    fails: "an order that we cannot turn into a print job",
  },
  {
    without: "reading the order number as text",
    changes: [["src/webhook.ts", "idFrom(order.admin_graphql_api_id)", "String((order as any).id)"]],
    fails: "different orders with almost the same number",
  },
  {
    without: "comparing the found reference exactly",
    changes: [["src/print-api.ts", "job.external_id === reference", "true"]],
    fails: "different orders with almost the same number",
  },
  {
    without: "the signature check",
    changes: [["src/webhook.ts", "return given.length === expected.length && timingSafeEqual(given, expected);", "return true;"]],
    fails: "only a paid order that Shopify signed",
  },
  {
    without: "checking the raw bytes",
    changes: [["src/webhook.ts", ".update(rawBody)", ".update(JSON.stringify(JSON.parse(String(rawBody))))"]],
    fails: "only a paid order that Shopify signed",
  },
  {
    without: "a line in the log about a wrong signature",
    changes: [["src/webhook.ts", `    console.error("Turned away a report: the signature is wrong. If this repeats, check SHOPIFY_CLIENT_SECRET.");\n`, ""]],
    fails: "a report that is turned away",
  },
  {
    without: "a line in the log about a wrong topic",
    changes: [["src/webhook.ts", `    console.error("Turned away a report: its topic is not orders/paid. Check the webhook in Shopify.");\n`, ""]],
    fails: "a report that is turned away",
  },
  {
    without: "keeping a report that is turned away out of the log",
    changes: [["src/webhook.ts", "check SHOPIFY_CLIENT_SECRET.\"", "check SHOPIFY_CLIENT_SECRET.\", String(rawBody)"]],
    fails: "a report that is turned away",
  },
  {
    without: "the company in the address",
    changes: [["src/order.ts", " organization: to.company || undefined,", ""]],
    fails: "the company goes to the printer",
  },
  {
    without: "leaving out a missing phone number",
    changes: [["src/order.ts", "to.phone || undefined", 'to.phone ?? ""']],
    fails: "the company goes to the printer",
  },
  {
    without: "watching the job after the printer took it",
    changes: [["src/server.ts", "repeat(checkNextJob);\n", ""]],
    fails: "the printer rejects the PDF afterwards",
  },
  {
    without: "the reason in the message about a rejected PDF",
    changes: [["src/print-api.ts", "[files?.interior ?? []].flat()", "([] as string[])"]],
    fails: "the printer rejects the PDF afterwards",
  },
  {
    without: "stopping after a rejection",
    changes: [["src/watch.ts", "We will not send it again.`, \"needs_owner\")", "We will not send it again.`)"]],
    fails: "the server dies between a rejection and the message",
  },
  {
    without: "saving the message before sending it",
    changes: [["src/watch.ts", "notice = $3, notice_sent_at = NULL", "notice = $3, notice_sent_at = now()"]],
    fails: "the server dies between a rejection and the message",
  },
  {
    without: "remembering what the owner already knows",
    changes: [["src/watch.ts", " AND $2 <> ALL(told)", " AND $2 <> ''"]],
    fails: "the job stays unpaid",
  },
  {
    without: "the message about an unpaid job",
    changes: [["src/watch.ts", "seen.ms > settings.unpaidMs", "false"]],
    fails: "the job stays unpaid",
  },
  {
    without: "the message about a cancelled job",
    changes: [["src/watch.ts", "    case \"CANCELED\":\n", "    case \"CANCELED\": break;\n    case \"never\":\n"]],
    fails: "the job stays unpaid",
  },
  {
    without: "time to pay before the message",
    changes: [["src/watch.ts", "seen.ms > settings.unpaidMs", "true"]],
    fails: "the job is paid in time",
  },
  {
    without: "patience with a book in production",
    changes: [["src/watch.ts", "    case \"IN_PRODUCTION\":\n", ""]],
    fails: "the job is paid in time",
  },
  {
    without: "patience before production (Lulu waits up to 48 hours if you ask for it)",
    changes: [["src/watch.ts", "    case \"PRODUCTION_DELAYED\": // paid; Lulu waits a while before it prints\n", ""]],
    fails: "the job is paid in time",
  },
  {
    without: "an end to watching after delivery",
    changes: [["src/watch.ts", "    case \"DELIVERED\":\n", ""]],
    fails: "the job is paid in time",
  },
  {
    without: "reading a reason that is one text instead of a list",
    changes: [["src/print-api.ts", "[files?.interior ?? []].flat()", "((files?.interior ?? []) as string[])"]],
    fails: "a problem during production",
  },
  {
    without: "an end to watching after shipping",
    changes: [["src/watch.ts", "SET status = 'shipped'", "SET status = 'at_printer'"]],
    fails: "the job is paid in time",
  },
  {
    without: "looking at each book in the job",
    changes: [["src/print-api.ts", "bad.length && !", "false && !"]],
    fails: "a problem during production",
  },
  {
    without: "the message about a problem in production",
    changes: [["src/watch.ts", "    case \"ERROR\":\n", "    case \"ERROR\": break;\n    case \"never\":\n"]],
    fails: "a problem during production",
  },
  {
    without: "the message about no progress",
    changes: [["src/watch.ts", "seen.ms > settings.stuckMs", "false"]],
    fails: "the job makes no progress",
  },
  {
    without: "the message that we cannot see the status",
    changes: [["src/watch.ts", "if (order.blind)", "if (false)"]],
    fails: "the job makes no progress",
  },
  {
    without: "care for a changed clock while watching",
    changes: [["src/watch.ts", "checked_at NOT BETWEEN now() - $1 * interval '1 millisecond' AND now()", "checked_at < now() - $1 * interval '1 millisecond'"]],
    fails: "the database clock was a day ahead: we",
  },
  {
    without: "keeping the printer's bad answer out of the log",
    changes: [["src/print-api.ts", "throw new Error(\"the printer's answer is not JSON\")", "return JSON.parse(text)"]],
    fails: "nothing personal",
  },
  {
    without: "keeping the printer's reason out of the log",
    changes: [["src/watch.ts", "${about}: ${job.status}`); //", "${about}: ${job.status} ${job.reason}`); //"]],
    fails: "nothing personal",
  },
  {
    without: "one server at a time for the messages",
    changes: [["src/worker.ts", "if (!lock.rows[0].mine) return false;", ""]],
    fails: "two servers watch the same job",
  },
  {
    without: "remembering what the owner knows (two servers)",
    changes: [["src/watch.ts", " AND $2 <> ALL(told)", " AND $2 <> ''"]],
    fails: "two servers watch the same job",
  },
];

let surprises = 0;
for (const { without, changes, fails } of cases) {
  const copy = mkdtempSync(join(tmpdir(), "broken-"));
  for (const part of ["src", "test", "demo", "stand-in", "books.json", "package.json"]) {
    cpSync(part, join(copy, part), { recursive: true });
  }
  symlinkSync(join(process.cwd(), "node_modules"), join(copy, "node_modules"));
  for (const [file, from, to] of changes) {
    const code = readFileSync(join(copy, file), "utf8");
    if (code.split(from).length !== 2) throw new Error(`"${from}" must occur once in ${file}`);
    writeFileSync(join(copy, file), code.replace(from, () => to));
  }
  const run = spawnSync(process.execPath,
    ["--test", "--test-reporter=tap", `--test-name-pattern=^${fails}`, "test/orders.test.ts"],
    { cwd: copy, encoding: "utf8" });
  // The one test must have run, and failed on an assertion rather than on broken code.
  const failed = /^not ok \d+ - (.*)$/m.exec(run.stdout)?.[1];
  const reason = /^\s+error: (?:'(.*)'|\|-\n\s+(.*))$/m.exec(run.stdout);
  const good = run.status !== 0 && !!failed?.startsWith(fails) && run.stdout.includes("ERR_ASSERTION");
  if (!good) { surprises++; console.log(run.stdout); }
  console.log(`${good ? "fails, as it should" : "UNEXPECTED"}: without ${without}\n    ${failed}: ${reason?.[1] ?? reason?.[2]}`);
}
console.log(`\n${cases.length - surprises} of ${cases.length} protections are proven by a failing test`);
process.exit(surprises ? 1 : 0);
