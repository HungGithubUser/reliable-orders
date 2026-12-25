export type VisitRequest = {
  reference: string;
  applianceId: string;
  date: string;
  window: 'morning' | 'afternoon';
  note: string;
};

export type PlannedVisit = { visitNumber: string };

export class PlanningError extends Error {}

export class PlanningClient {
  readonly #baseUrl: string;
  readonly #timeoutMs: number;

  constructor(baseUrl: string, timeoutMs = 10_000) {
    this.#baseUrl = baseUrl;
    this.#timeoutMs = timeoutMs;
  }

  // Not retried here: the planning system does not recognise a repeated request.
  async createVisit(visit: VisitRequest): Promise<PlannedVisit> {
    const response = await this.#send('/visits', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(visit),
    });
    return (await response.json()) as PlannedVisit;
  }

  async #send(path: string, init: RequestInit = {}): Promise<Response> {
    let response: Response;
    try {
      response = await fetch(this.#baseUrl + path, { ...init, signal: AbortSignal.timeout(this.#timeoutMs) });
    } catch (error) {
      throw new PlanningError('The planning system did not answer', { cause: error });
    }
    if (!response.ok) throw new PlanningError(`The planning system answered ${response.status}`);
    return response;
  }
}
