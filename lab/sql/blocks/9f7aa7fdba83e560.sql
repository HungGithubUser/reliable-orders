CREATE UNIQUE INDEX CONCURRENTLY ux_coupon_uses ON coupon_uses (customer_id, code);
DROP INDEX ux_coupon_uses;
