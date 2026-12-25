import { z } from 'zod';
import { bookVisit, bookVisitInput, type ToolContext, type ToolResult } from './bookVisit.ts';
import { today } from './clock.ts';
import type { Deps } from './deps.ts';
import type { ChatMessage, ToolDefinition, ToolUseBlock } from './model.ts';

const MAX_STEPS = 6;

const handOverInput = z.object({ reason: z.string().min(1).max(500) });

const tools: ToolDefinition[] = [
  {
    name: 'book_visit',
    description: 'Books a technician visit for one appliance of the customer. Use it only after the customer chose a day and a part of the day.',
    inputSchema: z.toJSONSchema(bookVisitInput),
  },
  {
    name: 'hand_over',
    description: 'Gives the conversation to a colleague.',
    inputSchema: z.toJSONSchema(handOverInput),
  },
];

export type IncomingMessage = ToolContext & { messageId: string; text: string };
export type Outcome = { status: 'answered'; reply: string } | { status: 'in_progress' };

export async function handleMessage(deps: Deps, message: IncomingMessage): Promise<Outcome> {
  // The chat widget sends a message again when it gets no answer. The first one to insert the id does the work.
  const claimed = await deps.db.query(
    `insert into messages (id, conversation_id, customer_id, text) values ($1, $2, $3, $4) on conflict do nothing`,
    [message.messageId, message.conversationId, message.customerId, message.text],
  );
  if (claimed.rowCount === 0) return earlierOutcome(deps, message);

  try {
    const reply = await converse(deps, message);
    await deps.db.query('update messages set reply = $2 where id = $1', [message.messageId, reply]);
    return { status: 'answered', reply };
  } catch (error) {
    // Release the message, so that sending it again works.
    await deps.db.query('delete from messages where id = $1', [message.messageId]);
    throw error;
  }
}

async function earlierOutcome(deps: Deps, message: IncomingMessage): Promise<Outcome> {
  const { rows } = await deps.db.query<{ reply: string | null }>(
    'select reply from messages where id = $1 and customer_id = $2',
    [message.messageId, message.customerId],
  );
  const reply = rows[0]?.reply;
  return reply ? { status: 'answered', reply } : { status: 'in_progress' };
}

async function converse(deps: Deps, message: IncomingMessage): Promise<string> {
  const messages = await history(deps, message);
  messages.push({ role: 'user', content: [{ type: 'text', text: message.text }] });
  const system = await systemPrompt(deps, message.customerId);

  for (let step = 0; step < MAX_STEPS; step++) {
    const answer = await deps.model.answer({ system, messages, tools });
    messages.push({ role: 'assistant', content: answer });

    const calls = answer.filter((block) => block.type === 'tool_use');
    if (calls.length === 0) {
      return answer.map((block) => (block.type === 'text' ? block.text : '')).join('\n').trim();
    }

    const results: ChatMessage = { role: 'user', content: [] };
    for (const call of calls) {
      const result = await runTool(deps, message, call);
      results.content.push({ type: 'tool_result', tool_use_id: call.id, content: result.content, is_error: result.isError });
    }
    messages.push(results);
  }

  await handOver(deps, message.conversationId, 'The assistant did not finish');
  return 'I am passing this on to a colleague, who will contact you.';
}

async function runTool(deps: Deps, context: ToolContext, call: ToolUseBlock): Promise<ToolResult> {
  switch (call.name) {
    case 'book_visit':
      return bookVisit(deps, context, call.input);
    case 'hand_over': {
      const input = handOverInput.safeParse(call.input);
      if (!input.success) return { content: 'Invalid input: a reason is needed.', isError: true };
      await handOver(deps, context.conversationId, input.data.reason);
      return { content: 'A colleague will contact the customer.', isError: false };
    }
    default:
      return { content: `Unknown tool ${call.name}`, isError: true };
  }
}

async function handOver(deps: Deps, conversationId: string, reason: string): Promise<void> {
  await deps.db.query('insert into handovers (conversation_id, reason) values ($1, $2)', [conversationId, reason]);
}

async function history(deps: Deps, message: IncomingMessage): Promise<ChatMessage[]> {
  const { rows } = await deps.db.query<{ text: string; reply: string }>(
    `select text, reply from messages
     where conversation_id = $1 and customer_id = $2 and reply is not null order by received_at`,
    [message.conversationId, message.customerId],
  );
  return rows.flatMap((row): ChatMessage[] => [
    { role: 'user', content: [{ type: 'text', text: row.text }] },
    { role: 'assistant', content: [{ type: 'text', text: row.reply }] },
  ]);
}

async function systemPrompt(deps: Deps, customerId: string): Promise<string> {
  const { rows } = await deps.db.query<{ id: string; kind: string }>(
    'select id, kind from appliances where customer_id = $1 order by id',
    [customerId],
  );
  return [
    'You help customers of a repair company to book a technician visit.',
    `Today is ${today(deps.now())}.`,
    `Appliances of this customer: ${rows.map((row) => `${row.id} (${row.kind})`).join(', ') || 'none'}.`,
    'Say that a visit is booked only when book_visit confirmed it. If it fails, say so or hand over.',
  ].join('\n');
}
