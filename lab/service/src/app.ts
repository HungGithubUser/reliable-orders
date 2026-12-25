import Fastify, { type FastifyInstance } from 'fastify';
import { z } from 'zod';
import { handleMessage } from './assistant.ts';
import type { Deps } from './deps.ts';

const messageBody = z.object({ messageId: z.string().min(1).max(100), text: z.string().min(1).max(4000) });

export function buildApp(deps: Deps): FastifyInstance {
  const app = Fastify({ logger: { level: process.env.LOG_LEVEL ?? 'info' } });

  // The gateway in front of this service signs the customer in and sets x-customer-id.
  app.post<{ Params: { conversationId: string } }>('/conversations/:conversationId/messages', async (request, reply) => {
    const customerId = request.headers['x-customer-id'];
    if (typeof customerId !== 'string') return reply.code(401).send({ error: 'not signed in' });
    const body = messageBody.safeParse(request.body);
    if (!body.success) return reply.code(400).send({ error: z.prettifyError(body.error) });

    const outcome = await handleMessage(deps, {
      ...body.data,
      customerId,
      conversationId: request.params.conversationId,
    });
    return reply.code(outcome.status === 'answered' ? 200 : 409).send(outcome);
  });

  return app;
}
