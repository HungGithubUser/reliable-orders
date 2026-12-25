BEGIN;

WITH removed AS (
  DELETE FROM payment_events
  USING extra_credits
  WHERE payment_events.id = extra_credits.payment_event_id
  RETURNING extra_credits.order_id, extra_credits.amount_cents, extra_credits.take_off
),
per_order AS (
  SELECT order_id, sum(amount_cents) AS credited_too_much
  FROM removed
  WHERE take_off
  GROUP BY order_id
)
UPDATE orders
SET amount_paid_cents = amount_paid_cents - per_order.credited_too_much,
    updated_at = now() AT TIME ZONE 'UTC' -- Rails stores UTC
FROM per_order
WHERE orders.id = per_order.order_id
RETURNING orders.id, orders.total_cents, orders.amount_paid_cents;
