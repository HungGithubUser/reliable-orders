# How to put the fix in and check it

For the person who works on the shop's code. You need Node.js 24 (20.19 or newer 20.x, and 22.12 or newer 22.x, should
also work; 18 is too old for this Prisma version), Docker for a throw-away database, and `git`. On Windows, use Git Bash.

Put `shop-app.zip`, `fix.patch` and `affected-orders.sql` together in a new, empty folder **outside any other git
project**. Open a terminal there.

## 1. Put the fix in

```sh
unzip -q shop-app.zip -d shop-app
cd shop-app
git init -q
git apply --ignore-whitespace --stat --apply ../fix.patch
grep -c "Order is no longer pending" src/lib/order/order.repo.ts
```

The last line must print `1`. The patch changes one source file and one existing test file, and adds one test file.

## 2. Start an empty test database

Never use the address of the live shop's database here.

```sh
docker run -d --name shop-test-db -e POSTGRES_PASSWORD=test -e POSTGRES_DB=shop_test -p 127.0.0.1:5433:5432 postgres:16
until docker exec shop-test-db psql -h 127.0.0.1 -U postgres -d shop_test -c 'select 1' >/dev/null 2>&1; do sleep 1; done
export TEST_DATABASE_URL=postgresql://postgres:test@localhost:5433/shop_test
export DATABASE_URL=$TEST_DATABASE_URL
npm ci
npx prisma generate
npx prisma migrate deploy
```

## 3. Run the new test, then all tests

```sh
npx jest --silent stripe.webhook.duplicate
npx jest --silent
```

Expected: 9 passed, then 69 passed. If you see `9 skipped`, `TEST_DATABASE_URL` is not set and nothing was checked.
Without `--silent` the shop prints thousands of log lines.

## 4. See the test fail without the fix (optional)

```sh
git apply -R --ignore-whitespace --include='src/lib/*' ../fix.patch
npx jest --silent stripe.webhook.duplicate || echo "failed, as expected without the fix"
git apply --ignore-whitespace --include='src/lib/*' ../fix.patch
```

Expected: 5 failed, 4 passed.

## 5. List the orders where it already went wrong

This only reads. Run it on the shop's database with `psql`, or paste it into your database tool:

```sh
docker exec -i shop-test-db psql -U postgres -d shop_test < ../affected-orders.sql
```

On the empty test database it lists nothing.

## 6. Clean up

```sh
docker rm -f shop-test-db
```

Then put the changed code on the server the way you always do. There is no database change. Until that is done, the bug
is still in the live shop.
