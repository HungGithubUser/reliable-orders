-- Tables for the cases in "twice": the same work done twice, and a wide table for the query texts
CREATE TABLE loyalty_accounts(id bigint PRIMARY KEY, points int NOT NULL);
CREATE TABLE done_works(work_key varchar PRIMARY KEY);
CREATE TABLE "WideOrders"("Id" bigint PRIMARY KEY, "CustomerNumber" bigint, "FirstName" text, "LastName" text, "Street" text, "HouseNumber" bigint, "PostalCode" text,
 "City" text, "Country" text, "EmailAddress" text, "PhoneNumber" text, "TotalAmount" numeric, "CreatedAt" timestamptz, "Remarks" text);
INSERT INTO "WideOrders" SELECT g, g, 'First'||g, 'Last'||g, 'Street', g, '1000', 'City', 'NL', 'x', 'y', g, now(), '' FROM generate_series(1,20000) g;
