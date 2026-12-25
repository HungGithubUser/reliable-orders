BEGIN;
INSERT INTO "OutboxState" SELECT * FROM "HeldOutboxState" WHERE "OutboxId" = '<id>';
INSERT INTO "OutboxMessage" SELECT * FROM "HeldOutboxMessage" WHERE "OutboxId" = '<id>';
DELETE FROM "HeldOutboxMessage" WHERE "OutboxId" = '<id>';
DELETE FROM "HeldOutboxState" WHERE "OutboxId" = '<id>';
COMMIT;
