-- Orders that were canceled more than once, and the products whose stock went up too often. Reads only.
SELECT o.id AS order_id, min(u."createdAt") AS first_canceled, count(DISTINCT u.id) AS times_canceled,
       p.name AS product, i.quantity AS ordered, i.quantity * (count(DISTINCT u.id) - 1) AS added_too_often
FROM "Order" o
JOIN "OrderUpdate" u ON u."orderId" = o.id AND u.status = 'CANCELED'
JOIN "OrderItem" i ON i."orderId" = o.id
JOIN "Product" p ON p.id = i."productId"
GROUP BY o.id, i.id, p.name
HAVING count(DISTINCT u.id) > 1
ORDER BY first_canceled;
