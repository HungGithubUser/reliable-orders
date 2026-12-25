SELECT event_id, count(*) AS copies
FROM payment_events
WHERE event_id IS NOT NULL
GROUP BY event_id
HAVING count(*) > 1
ORDER BY event_id;
