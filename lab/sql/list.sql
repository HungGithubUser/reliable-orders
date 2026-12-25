CREATE TABLE extra_credits AS
SELECT copy.id AS payment_event_id, copy.event_id, copy.order_id, copy.amount_cents,
       true AS take_off
FROM payment_events copy
WHERE EXISTS (
  SELECT 1 FROM payment_events first
  WHERE first.event_id = copy.event_id
    AND first.order_id = copy.order_id
    AND first.amount_cents = copy.amount_cents
    AND first.id < copy.id
);
