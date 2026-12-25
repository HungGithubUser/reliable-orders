import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import type { Deps } from './deps.ts';
import { today } from './clock.ts';
import { PlanningError } from './planningClient.ts';

export const bookVisitInput = z.object({
  applianceId: z.string().min(1),
  date: z.iso.date().describe('Day of the visit, YYYY-MM-DD'),
  window: z.enum(['morning', 'afternoon']),
  note: z.string().max(500).describe('What the technician must know: the fault, how to get in'),
});

export type ToolContext = { conversationId: string; customerId: string };
export type ToolResult = { content: string; isError: boolean };

const failed = (content: string): ToolResult => ({ content, isError: true });

export async function bookVisit(deps: Deps, context: ToolContext, rawInput: unknown): Promise<ToolResult> {
  const parsed = bookVisitInput.safeParse(rawInput);
  if (!parsed.success) return failed(`Invalid input: ${z.prettifyError(parsed.error)}`);
  const input = parsed.data;

  if (input.date < today(deps.now())) return failed('The date is in the past.');

  // The customer comes from the signed-in session, never from the model.
  const appliance = await deps.db.query('select 1 from appliances where id = $1 and customer_id = $2', [
    input.applianceId,
    context.customerId,
  ]);
  if (appliance.rowCount === 0) return failed('This customer has no appliance with that id.');

  const id = randomUUID();
  await deps.db.query(
    `insert into bookings (id, conversation_id, customer_id, appliance_id, visit_date, time_window, note, status)
     values ($1, $2, $3, $4, $5, $6, $7, 'requested')`,
    [id, context.conversationId, context.customerId, input.applianceId, input.date, input.window, input.note],
  );

  try {
    const visit = await deps.planning.createVisit({ reference: id, ...input });
    await deps.db.query(`update bookings set status = 'booked', planning_number = $2 where id = $1`, [
      id,
      visit.visitNumber,
    ]);
    return { content: `Booked: ${input.date}, ${input.window}. Visit number ${visit.visitNumber}.`, isError: false };
  } catch (error) {
    if (!(error instanceof PlanningError)) throw error;
    await deps.db.query(`update bookings set status = 'failed' where id = $1`, [id]);
    return failed(`The visit could not be booked: ${error.message}.`);
  }
}
