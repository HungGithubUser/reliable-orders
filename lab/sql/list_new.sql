CREATE TABLE extra_credits AS
SELECT copy.id AS payment_event_id, copy.event_id, copy.order_id, copy.amount_cents,
       true AS take_off
FROM payment_events copy
WHERE trim(copy.event_id) <> '' AND EXISTS (
  SELECT 1 FROM payment_events first
  WHERE first.event_id = copy.event_id
    AND first.order_id = copy.order_id
    AND first.amount_cents = copy.amount_cents
    AND first.id < copy.id
    -- all other columns must be equal too, except the ones named here:
    AND to_jsonb(first) - '{id,created_at,updated_at}'::text[]
      IS NOT DISTINCT FROM to_jsonb(copy) - '{id,created_at,updated_at}'::text[]
);
