function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Setting ${name} is missing`);
  return value;
}
const ms = (name: string, normal: number) => Number(process.env[name] ?? normal);

export const settings = {
  port: Number(process.env.PORT ?? 3000),
  databaseUrl: required("DATABASE_URL"),
  shopifySecret: required("SHOPIFY_CLIENT_SECRET"),
  printApiUrl: required("PRINT_API_URL"),
  printApiKey: required("PRINT_API_KEY"),
  printApiSecret: required("PRINT_API_SECRET"),
  contactEmail: required("CONTACT_EMAIL"),
  noticeUrl: required("NOTICE_URL"),

  /** How often to look for new work. */
  pollMs: ms("POLL_MS", 1_000),
  /** The longest that one try at the printer may take. */
  tryMs: ms("TRY_MS", 60_000),
  /** Wait after the first failed try; doubles each time, up to 15 minutes. */
  retryMs: ms("RETRY_MS", 60_000),
  /** Sent without a clear answer: how long we look for the job before we ask the owner. */
  unclearMs: ms("UNCLEAR_MS", 60 * 60_000),
  /** Tell the owner about a delay at this try. With the waits above: after about an hour. */
  warnAtTry: Number(process.env.WARN_AT_TRY ?? 8),
  /** How often we ask the printer about each job that it has. */
  watchMs: ms("WATCH_MS", 10 * 60_000),
  /** Tell the owner when a job is unpaid for this long. With a saved card it is paid sooner. */
  unpaidMs: ms("UNPAID_MS", 60 * 60_000),
  /** Tell the owner when a job makes no progress, or we cannot see its status, for this long. */
  stuckMs: ms("STUCK_MS", 24 * 60 * 60_000),
};
