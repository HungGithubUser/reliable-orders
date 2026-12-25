BEGIN;
SELECT 1 FROM "OutboxState" WHERE "OutboxId" = '<id>' FOR UPDATE;
INSERT INTO "HeldOutboxMessage" SELECT * FROM "OutboxMessage" WHERE "OutboxId" = '<id>';
DELETE FROM "OutboxMessage" WHERE "OutboxId" = '<id>';
INSERT INTO "HeldOutboxState" SELECT * FROM "OutboxState" WHERE "OutboxId" = '<id>';
DELETE FROM "OutboxState" WHERE "OutboxId" = '<id>';
COMMIT;
