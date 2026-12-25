# One paid order, one printed book

A customer buys a book in your Shopify shop and a printing company prints it.
On a bad day the customer gets two books and you pay for both, or gets none and
nobody notices.

This small service sits between the shop and the printer. It passes on each paid
order **once**. If it cannot, or cannot be sure, it does not guess: you get a
message that says which order and what to do.

> My own sample, not client work, made with AI tools. **Nothing was run against
> Shopify or Lulu.** The printer here is a small [stand-in](stand-in/printer.ts)
> with the paths and field names of [Lulu's public API description](https://api.lulu.com/docs/).
> When and how it fails is my assumption.

## What can go wrong, and what happens here

| On a bad day | What the service does |
|---|---|
| Shopify reports the same order twice ([it can](https://shopify.dev/docs/apps/build/webhooks/ignore-duplicates)), even at the same moment | The database keeps one line per order number. The second report changes nothing. |
| Our server stops just after it saved the order | The order is still in the database. After a restart it goes to the printer. |
| The printer takes the job, but its answer gets lost | The service does not send it again. It looks for the order in the printer's list, for about an hour. |
| The order is still not in that list | You get a message: look in your printer account, and order by hand only if it is not there. |
| The printer is down for a while | The order waits and is tried again. After about an hour you get a message. |
| The printer refuses the order, for example without a phone number | No more tries. You get a message with the order number and the reason. |
| The printer takes the job but later rejects the PDF, cancels the job or has a problem with it | You get one message: which order, what the printer says, what to do. |
| The job waits for your payment (Lulu does this [without a saved card](https://help.api.lulu.com/en/support/solutions/articles/64000293838-how-do-i-set-up-automatic-payment-fulfillment-for-my-api-orders-)) | After about an hour you get one message. |
| The job makes no progress, or its status cannot be read | After about a day you get one message. |

Each line has [a test](test/orders.test.ts), and [a second script](test/without-protection.ts)
takes out the protections in turn to show that the tests then fail.

## What it does not do

- It stops watching when the books are shipped, or after a rejection, cancellation or production problem.
  A job that stays in production too long gives no message.
- It sends no message when the service itself is off. If your message address does not work, that shows only in the log.
- A message can arrive twice, if the service stops, or loses the answer or its database connection, just after sending it.
- A message repeats the printer's reason, and that can contain a part of the customer's address. The log leaves it out.
- Changes after payment are not followed: edits, refunds, cancellations. Test orders are sent like real ones.
- Every order goes out with one fixed delivery method (`MAIL`), also when the customer paid for a faster one.
- It does not write back to Shopify. The order stays "unfulfilled" there, also when the books are shipped, and the
  customer gets no tracking number from it. Do not order such a book again by hand.
- An order with anything that is not in [books.json](books.json) is not sent, also when there is a book in it.
  You get a message for each one, so a shop that also sells other things needs a change here.
- Each product has one fixed PDF. Personal PDFs are not handled.
- It knows only the orders that Shopify reports. Shopify [does not promise that every report arrives](https://shopify.dev/docs/apps/build/webhooks/best-practices),
  and a report with a wrong signature is refused, with only a line in the log. You get no message about such an order.
  A real service also needs a regular comparison with the list of paid orders in Shopify; this sample has none.
- If the service is off for more than 4 hours, Shopify gives up on an order and
  [can stop reporting new ones](https://shopify.dev/docs/apps/build/webhooks/troubleshooting-webhooks).
  Switch the reports on again and compare the orders by hand.
- The table holds delivery addresses. Decide how long you keep them.

## Try it

You need only Docker.

```
docker compose run --rm --build test                  # the tests, 1-2 minutes
docker compose run --rm --build test npm run prove    # without the protections, 5-8 minutes
```

See it work: one order reported three times, one that the printer refuses, and one with a faulty PDF.

```
docker compose up -d --build --wait
docker compose exec app node demo/send-order.ts
```

`docker compose --profile test down -v` removes the containers and their data, also the saved orders.
Add `--rmi local` to remove the images built here too.

### Updating

```
git pull
docker compose up -d --build --wait
```

Saved orders stay, and messages that were waiting are sent. At its start the service adds the one column that a
database made by the first version does not have; there is nothing to do by hand. Do not run `docker compose down`
in between, not even without `-v`: the new database then starts empty.

## For your developer

- TypeScript on Node 24, PostgreSQL 18, one table, one dependency (`pg`).
- [webhook.ts](src/webhook.ts) checks Shopify's signature over the raw body, saves the order and answers.
  [worker.ts](src/worker.ts) sends it afterwards, because [Shopify waits only 5 seconds](https://shopify.dev/docs/apps/build/webhooks/subscribe/https).
- Lulu documents a search that covers `external_id`, but no idempotency key and no promise to refuse a repeated
  `external_id` (read on 25 December 2026). So `sent_at` is saved just before sending, and an order is sent a
  second time only if the printer clearly turned the first one away (401, 403, 429).
  The price: a crash in that instant means a message to the owner instead of a print job.
- [watch.ts](src/watch.ts) asks for the status of each job every 10 minutes, until it is shipped. It uses the
  [statuses that Lulu documents](https://api.lulu.com/docs/). Lulu also offers a webhook, but switches it off after
  5 failed calls in a row; asking still works after the service was away.
- To connect a test shop: let Shopify send the topic `orders/paid` as JSON to `https://<your address>/webhooks/orders-paid`,
  and fill in the required settings at the top of [settings.ts](src/settings.ts). `SHOPIFY_CLIENT_SECRET` must be the
  secret that signs that webhook, or every order is refused.
- Messages go to `NOTICE_URL` as `{"text": "..."}`, and are tried again until that address accepts them.
  One that is refused waits a minute, so the others go first.

## Author

Duong Quang Hung. [How I work](https://hunggithubuser.github.io/reliable-backend/en.html). MIT licence.
