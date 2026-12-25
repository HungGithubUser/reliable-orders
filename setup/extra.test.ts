// Measurements around the fix. Prints counts; asserts nothing about them.
import { AddressInfo } from 'net';
const N = 40;
const ORDERS = Number(process.env.ORDERS ?? 3);
describe('measurements', () => {
  let prisma: any, stripe: any, secret: string, server: any, url: string, cat: number, area: number, n = 0, refunds = 0;
  const say = (s: string) => process.stdout.write(`MEASURED ${s}\n`);
  beforeAll(async () => {
    process.env.DATABASE_URL = process.env.TEST_DATABASE_URL;
    prisma = require('@/config/prisma').prisma;
    ({ stripe, STRIPE_WEBHOOK_SECRET: secret } = require('@/config/stripe'));
    stripe.refunds.create = async () => { refunds += 1; return { id: 're_fake' }; };
    const express = require('express');
    const app = express();
    app.use('/stripe', require('@/lib/stripe').stripeRouter);
    app.use(require('@/middlewares/error').customErrorHandler);
    server = await new Promise((r) => { const s = app.listen(0, () => r(s)); });
    url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/stripe`;
    const t = `x${Date.now()}`;
    cat = (await prisma.category.create({ data: { name: t, slug: t } })).id;
    const c = await prisma.country.create({ data: { name: t, code: t } });
    const ci = await prisma.city.create({ data: { name: 'c', countryId: c.id } });
    const d = await prisma.district.create({ data: { name: 'd', cityId: ci.id } });
    area = (await prisma.neighbourhood.create({ data: { name: 'a', districtId: d.id } })).id;
  });
  afterAll(async () => { server.close(); });
  const product = async () => (await prisma.product.create({ data: { name: 'Mug', description: 'm', amountCents: 100, stock: 0, slug: `p${Date.now()}-${++n}`, categoryId: cat } })).id;
  const order = async (products: number[], status = 'PENDING', pay = 'PENDING') => {
    const pi = `pi_${Date.now()}_${++n}`;
    const a = await prisma.orderAddress.create({ data: { name: 'b', addressLine1: 's', postalCode: '1', neighbourhoodId: area } });
    const o = await prisma.order.create({ data: { userId: 'x', amountCents: 100, status, addressId: a.id } });
    for (const p of products) await prisma.orderItem.create({ data: { orderId: o.id, productId: p, quantity: 1, amountCents: 100 } });
    await prisma.payment.create({ data: { orderId: o.id, amountCents: 100, currency: 'usd', provider: 'STRIPE', status: pay, providerPaymentId: pi } });
    return { id: o.id, pi };
  };
  const send = async (type: string, pi: string) => {
    const payload = JSON.stringify({ id: `evt_${pi}`, object: 'event', type: `payment_intent.${type}`, data: { object: { id: pi, object: 'payment_intent', last_payment_error: { code: 'card_declined', message: 'x' } } } });
    const r = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json', 'stripe-signature': stripe.webhooks.generateTestHeaderString({ payload, secret }) }, body: payload, signal: AbortSignal.timeout(20000) }).catch(() => null);
    return r ? r.status : 'no answer in 20 s';
  };
  const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

  it('load', async () => {
    for (const opposite of [false, true]) {
      const [a, b, c, d] = [await product(), await product(), await product(), await product()];
      const codes: Record<string, number> = {};
      const orders: any[] = [];
      for (let i = 0; i < ORDERS; i += 1) orders.push(await order(opposite && i % 2 ? [d, c, b, a] : [a, b, c, d]));
      await Promise.all(orders.flatMap((o) => [0, 1, 2].map(async () => {
        await wait(Math.random() * 20);
        const s = await send('payment_failed', o.pi);
        codes[s] = (codes[s] ?? 0) + 1;
      })));
      const stock = (await prisma.product.findMany({ where: { id: { in: [a, b, c, d] } }, orderBy: { id: 'asc' } })).map((p: any) => p.stock);
      say(`load, ${ORDERS} orders x 3 messages, products in ${opposite ? 'opposite' : 'the same'} order: stock ${stock.join(',')} (right: ${ORDERS} each), answers ${JSON.stringify(codes)}`);
    }
  }, 120000);

  it('failed and succeeded together', async () => {
    const seen: Record<string, number> = {};
    refunds = 0;
    for (let i = 0; i < N; i += 1) {
      const p = await product(); const o = await order([p]);
      const before = refunds;
      await Promise.all(i % 2 ? [send('payment_failed', o.pi), send('succeeded', o.pi)] : [send('succeeded', o.pi), send('payment_failed', o.pi)]);
      const row = await prisma.order.findUnique({ where: { id: o.id }, include: { payments: true } });
      const s = (await prisma.product.findUnique({ where: { id: p } })).stock;
      const k = `order ${row.status}, payment ${row.payments[0].status}, stock back ${s}, refund asked ${refunds - before}`;
      seen[k] = (seen[k] ?? 0) + 1;
    }
    say(`failed + succeeded at the same moment, ${N} orders: ${JSON.stringify(seen)}`);
  }, 120000);

  it('succeeded twice, one after the other', async () => {
    refunds = 0;
    for (let i = 0; i < 10; i += 1) { const o = await order([await product()]); await send('succeeded', o.pi); await send('succeeded', o.pi); }
    say(`succeeded message repeated later, 10 paid orders: refunds asked ${refunds}`);
  }, 60000);
});
