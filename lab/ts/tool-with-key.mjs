import { tool } from 'ai';
import { z } from 'zod';

export const saveOrderTool = operationKey => tool({
  description: 'Saves an order.',
  inputSchema: z.object({ ref: z.string() }),
  execute: async ({ ref }) => {
    const res = await fetch('http://127.0.0.1:5100/orders', {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': operationKey },
      body: JSON.stringify({ ref }),
    });
    return (await res.json()).result;
  },
});
