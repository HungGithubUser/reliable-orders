-- Reads only, changes nothing. Payments that Stripe charged and the site saved,
-- but that no ticket belongs to: a second payment for the same tickets.
-- A charge whose answer was lost was never saved, so it is NOT in this list:
-- compare the charges in the Stripe Dashboard with payments.authorization_code.
SELECT p.id, p.created_at, u.username, u.email, c.short_title AS conference,
       p.amount AS amount_in_cents, p.authorization_code AS stripe_charge
FROM payments p
JOIN users u ON u.id = p.user_id
JOIN conferences c ON c.id = p.conference_id
WHERE p.status = 1
  AND NOT EXISTS (SELECT 1 FROM ticket_purchases tp WHERE tp.payment_id = p.id)
ORDER BY p.created_at;
