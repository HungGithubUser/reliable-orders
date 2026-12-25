import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';

export type SavedVisit = { visitNumber: string; reference: string; applianceId: string; date: string; window: string; note: string };
export type Behaviour =
  | 'answer'          // saves and answers
  | 'saveThenSilent'  // saves, never answers the POST; look-ups work
  | 'allSilent'       // saves, then answers nothing at all, look-ups included
  | 'saveThenHalf'    // saves, sends 200 and the headers, never the body; look-ups work
  | 'saveThenHtml'    // saves, answers 200 with a page that is not JSON; look-ups work
  | 'hold'            // saves, answers after release()
  | 'refuse';         // saves nothing, answers 200 with an error inside

// Stands in for an older planning system. It keeps 40 characters of a note and says nothing about the rest.
export class PlanningStandIn {
  readonly visits: SavedVisit[] = [];
  behaviour: Behaviour = 'answer';
  requests = 0;
  lookUpForm: 'visitNumber' | 'number' = 'visitNumber'; // 'number': the look-up calls the visit number "number"
  readonly lookUpRefusedFor = new Set<string>();        // references for which the look-up answers 200 with an error inside
  #server: Server;
  #held: (() => void)[] = [];

  constructor() {
    this.#server = createServer((request, response) => void this.#handle(request, response));
  }

  async start(): Promise<string> {
    await new Promise<void>((done) => this.#server.listen(0, '127.0.0.1', done));
    return `http://127.0.0.1:${(this.#server.address() as AddressInfo).port}`;
  }

  async stop(): Promise<void> {
    this.#server.closeAllConnections();
    await new Promise((done) => this.#server.close(done));
  }

  release(): void {
    this.behaviour = 'answer';
    for (const answer of this.#held.splice(0)) answer();
  }

  async #handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    this.requests++;
    const send = (body: unknown) => response.setHeader('content-type', 'application/json').end(JSON.stringify(body));
    const url = new URL(request.url ?? '/', 'http://planning');

    if (request.method === 'GET') {
      if (this.behaviour === 'allSilent') return;
      const reference = url.searchParams.get('reference') ?? '';
      if (this.lookUpRefusedFor.has(reference)) return void send({ status: 'ERROR', code: 'E42', message: 'RECORD LOCKED' });
      const found = this.visits.filter((visit) => visit.reference === reference);
      if (this.lookUpForm === 'number') return void send({ status: 'OK', visits: found.map(({ visitNumber, ...rest }) => ({ ...rest, number: visitNumber })) });
      return void send({ status: 'OK', visits: found });
    }

    const behaviour = this.behaviour;
    let text = '';
    for await (const chunk of request) text += chunk;
    if (behaviour === 'refuse') return void send({ status: 'ERROR', code: 'E17', message: 'NO TECHNICIAN AVAILABLE' });

    const body = JSON.parse(text) as Omit<SavedVisit, 'visitNumber'>;
    const visit = { ...body, note: body.note.slice(0, 40), visitNumber: `V-${1001 + this.visits.length}` };
    this.visits.push(visit);
    if (behaviour === 'saveThenSilent' || behaviour === 'allSilent') return;
    if (behaviour === 'saveThenHalf') return void response.writeHead(200, { 'content-type': 'application/json' }).flushHeaders();
    if (behaviour === 'saveThenHtml') return void response.setHeader('content-type', 'text/html').end('<html><body>Bad gateway</body></html>');
    if (behaviour === 'hold') await new Promise<void>((release) => this.#held.push(release));
    send({ status: 'OK', visitNumber: visit.visitNumber });
  }
}
