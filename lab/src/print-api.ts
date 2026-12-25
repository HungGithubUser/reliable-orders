import { settings } from "./settings.ts";

/** The printer read the order and said no. Sending the same order again will not help. */
export class Refused extends Error {}

/** The printer did not take the order: it was too busy or did not accept our login. */
export class TurnedAway extends Error {}

/** The order was sent before, without a clear answer, and the printer does not show it (yet). */
export class Unclear extends Error {}

/**
 * One conversation with the printer: log in, look for the job, send it if it is not there.
 * maySend is asked just before sending. It says yes only once, because Lulu's
 * description does not promise to refuse an order that it already has.
 */
export async function findOrCreatePrintJob(
  reference: string, request: object, maySend: () => Promise<boolean>,
): Promise<string> {
  const signal = AbortSignal.timeout(settings.tryMs); // for all calls together
  const token = await logIn(signal);

  // An earlier try may have arrived although we never got the answer.
  const existing = await findJob(reference, token, signal);
  if (existing) return existing;

  if (!(await maySend())) throw new Unclear("sent once without a clear answer, and the printer does not show it");

  const response = await fetch(`${settings.printApiUrl}/print-jobs/`, {
    method: "POST",
    headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
    body: JSON.stringify(request),
    signal,
  });
  if (response.status === 400) throw new Refused((await response.text()).slice(0, 500));
  if ([401, 403, 429].includes(response.status)) throw new TurnedAway(`the printer answered ${response.status}`);
  // After any other answer, or none, the printer may have the job. From now on we only look.
  if (!response.ok) throw new Error(`the printer answered ${response.status}`);
  return jobId(await readJson(response));
}

export type PrintJob = { status: string; reason: string };

/** The status of a job that the printer has, and what is wrong with it. */
export async function getPrintJob(id: string): Promise<PrintJob> {
  const signal = AbortSignal.timeout(settings.tryMs);
  const token = await logIn(signal);
  const response = await fetch(`${settings.printApiUrl}/print-jobs/${id}/`, {
    headers: { authorization: `Bearer ${token}` },
    signal,
  });
  if (!response.ok) throw new Error(`the printer answered ${response.status}`);

  type Files = { cover?: string[] | string; interior?: string[] | string };
  type Messages = { error?: string; printable_normalization?: Files };
  type Line = { title?: string; status?: { name: string; messages?: Messages } };
  const job = (await readJson(response)) as { status?: { name: string; message?: string }; line_items?: Line[] };
  if (!job.status?.name) throw new Error("the printer's answer has no status");

  const bad = (job.line_items ?? []).filter((line) => ["REJECTED", "ERROR"].includes(line.status?.name ?? ""));
  const reasons = bad.map(({ title, status }) => {
    const files = status?.messages?.printable_normalization;
    // Documented as lists. One plain text must not hide a rejection from the owner, so take both.
    const parts = [status?.messages?.error, ...[files?.cover ?? []].flat().map((text) => `cover: ${text}`),
      ...[files?.interior ?? []].flat().map((text) => `inside: ${text}`)];
    return `"${title}" ${parts.filter(Boolean).join("; ") || status!.name}`;
  });
  return {
    // One bad book can stand in a job that goes on with the others.
    status: bad.length && !["REJECTED", "CANCELED"].includes(job.status.name) ? "ERROR" : job.status.name,
    reason: (reasons.join(". ") || (job.status.message ?? "")).slice(0, 500),
  };
}

async function findJob(reference: string, token: string, signal: AbortSignal): Promise<string | null> {
  for (let page = 1; ; page++) {
    const query = new URLSearchParams({ search: reference, page: String(page) });
    const response = await fetch(`${settings.printApiUrl}/print-jobs/?${query}`, {
      headers: { authorization: `Bearer ${token}` },
      signal,
    });
    if (!response.ok) throw new Error(`the printer answered ${response.status} to a search`);
    const list = (await readJson(response)) as { next: string | null; results: { id: number; external_id: string }[] };
    // The search looks in many fields, so compare the reference exactly.
    const job = list.results.find((job) => job.external_id === reference);
    if (job) return jobId(job);
    if (!list.next) return null;
  }
}

async function logIn(signal: AbortSignal): Promise<string> {
  const login = Buffer.from(`${settings.printApiKey}:${settings.printApiSecret}`).toString("base64");
  const response = await fetch(`${settings.printApiUrl}/auth/realms/glasstree/protocol/openid-connect/token`, {
    method: "POST",
    headers: { authorization: `Basic ${login}` },
    body: new URLSearchParams({ grant_type: "client_credentials" }),
    signal,
  });
  if (!response.ok) throw new Error(`the printer answered ${response.status} to the login`);
  return ((await readJson(response)) as { access_token: string }).access_token;
}

/** The normal error for a bad answer quotes it, with the customer's address, and errors go to the log. */
async function readJson(response: Response): Promise<unknown> {
  const text = await response.text();
  try {
    return JSON.parse(text);
  } catch {
    throw new Error("the printer's answer is not JSON");
  }
}

function jobId(job: unknown): string {
  const id = (job as { id?: number } | null)?.id;
  if (!id) throw new Error("the printer's answer has no job number");
  return String(id);
}
