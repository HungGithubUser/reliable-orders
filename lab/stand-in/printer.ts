// A stand-in for a printing company, for tests and the demo. It is NOT Lulu.
// Paths and field names follow Lulu's public API description
// (https://api.lulu.com/docs/, read on 25 December 2026). How it behaves when
// something goes wrong, and the text of its errors, are our own assumptions.
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

type LineItem = { id: number; title: string; status: { name: string; messages: object } };
export type Job = {
  id: number; external_id: string; shipping_address: object;
  status: { name: string; message: string }; line_items: LineItem[];
};

/** What Lulu's description says about a bad file: status REJECTED, with the reason at the book. */
export function rejectPdf(job: Job) {
  job.status = { name: "REJECTED", message: "There was a problem with the files" };
  job.line_items[0]!.status = {
    name: "REJECTED",
    messages: { printable_normalization: { interior: ["Fonts are not embedded"] } },
  };
}

export async function startStandIn(port = 0) {
  const state = {
    jobs: [] as Job[],
    visibleFrom: new Map<Job, number>(),
    notices: [] as string[],
    /** Number of times that somebody tried to create a job. */
    posts: 0,
    searches: 0,
    /** Number of times that somebody asked for the status of a job. */
    checks: 0,
    /** The printer answers 503 to everything. */
    down: false,
    /** This many times: create the job, then cut the connection without an answer. */
    loseAnswers: 0,
    /** A new job appears in the search only after this long. */
    showAfterMs: 0,
    /** The next request to create a job gets this status and creates nothing. */
    turnAway: 0,
    /** Answer with a page that is not JSON and shows the customer's name. */
    garbled: false,
    /** This many notices are answered with 500. */
    failNotices: 0,
    /** A notice with this text is always answered with 400. */
    refuseNotice: null as string | null,
    /** Wait this long before a notice is answered. */
    noticeDelayMs: 0,
    /** Wait this long before a search answer goes out. */
    searchDelayMs: 0,
    /** Never answer these. */
    hangOn: null as "search" | "create" | null,
  };

  async function handle(req: IncomingMessage, res: ServerResponse) {
    const url = new URL(req.url!, "http://stand-in");
    let body = "";
    for await (const chunk of req) body += chunk;
    const answer = (status: number, json: unknown) =>
      res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(json));

    if (url.pathname === "/notices") {
      if (req.method === "GET") return answer(200, state.notices);
      if (state.failNotices > 0) { state.failNotices--; return answer(500, {}); }
      if (state.refuseNotice && body.includes(state.refuseNotice)) return answer(400, {});
      state.notices.push(JSON.parse(body).text);
      await new Promise((resolve) => setTimeout(resolve, state.noticeDelayMs));
      return answer(200, {});
    }
    if (state.down) return answer(503, {});
    if (url.pathname.endsWith("/openid-connect/token")) return answer(200, { access_token: "stand-in", expires_in: 3600 });
    if (req.headers.authorization !== "Bearer stand-in") return answer(401, {});
    if (state.garbled) return res.writeHead(200).end("Zoë Example, 123 Example Street");

    const id = /^\/print-jobs\/(\d+)\/$/.exec(url.pathname)?.[1];
    if (id && req.method === "GET") {
      state.checks++;
      const job = state.jobs.find((job) => job.id === Number(id));
      return answer(job ? 200 : 404, job ?? {});
    }
    if (url.pathname !== "/print-jobs/") return answer(404, {});

    if (req.method === "GET") {
      state.searches++;
      if (state.hangOn === "search") return;
      const search = url.searchParams.get("search") ?? "";
      const results = state.jobs.filter((job) => job.external_id.includes(search) && Date.now() >= state.visibleFrom.get(job)!);
      const page = Number(url.searchParams.get("page") ?? 1);
      await new Promise((resolve) => setTimeout(resolve, state.searchDelayMs));
      // One result per page, so that the caller has to turn the pages.
      return answer(200, {
        count: results.length,
        next: page < results.length ? `?page=${page + 1}` : null,
        previous: null,
        results: results.slice(page - 1, page),
      });
    }

    state.posts++;
    if (state.turnAway) { const status = state.turnAway; state.turnAway = 0; return answer(status, {}); }
    const request = JSON.parse(body);
    // Lulu's description: no phone number (and none in the account) = no print job.
    if (!request.shipping_address?.phone_number) {
      return answer(400, { shipping_address: { phone_number: ["This field is required."] } });
    }
    // Like Lulu's description, this does not promise to refuse a reference it has seen before.
    const job: Job = {
      id: state.jobs.length + 1, external_id: request.external_id, shipping_address: request.shipping_address,
      status: { name: "CREATED", message: "Print-job is currently being validated" },
      line_items: request.line_items.map((item: any, i: number) => (
        { id: i + 1, title: item.title, status: { name: "CREATED", messages: {} } })),
    };
    // For the demo: this file has a fault, and the printer finds it only after it took the job.
    if (request.line_items.some((item: any) => item.printable_normalization.interior.source_url.includes("broken"))) rejectPdf(job);
    state.jobs.push(job);
    state.visibleFrom.set(job, Date.now() + state.showAfterMs);
    if (state.hangOn === "create") return;
    if (state.loseAnswers > 0) { state.loseAnswers--; return res.destroy(); }
    return answer(201, job);
  }

  const server = createServer((req, res) => void handle(req, res));
  await new Promise<void>((resolve) => server.listen(port, resolve));
  return {
    state,
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    stop() { server.close(); server.closeAllConnections(); },
  };
}
