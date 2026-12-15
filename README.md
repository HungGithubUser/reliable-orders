# reliable-orders

[![CI](https://github.com/HungGithubUser/reliable-orders/actions/workflows/ci.yml/badge.svg)](https://github.com/HungGithubUser/reliable-orders/actions/workflows/ci.yml)

A small .NET 10 order service that shows how to make an event-driven backend **reliable**: no lost messages, no double processing, no silent overwrites. Plain ASP.NET Core, Npgsql and Confluent.Kafka, no framework magic, so every guarantee is visible in under 700 lines of code.

## The problems it solves

| What goes wrong in many event-driven systems | How this repo prevents it | Where |
|---|---|---|
| State is saved but the message is never sent (crash between `SaveChanges` and `Publish`) | **Transactional outbox**: events and outgoing messages are written in one PostgreSQL transaction | [`EventStore.AppendAsync`](src/Orders.Api/Infrastructure/EventStore.cs) |
| Two requests update the same order at once and one change silently disappears | **Optimistic concurrency** on the event stream (`unique (stream_id, version)`), reload and retry | [`EventStore`](src/Orders.Api/Infrastructure/EventStore.cs), [`OrderCommands`](src/Orders.Api/Application/OrderCommands.cs) |
| Messages are delivered twice (retries, rebalances, relay restarts) and applied twice | **Idempotent consumer**: the message id is stored in the same transaction as the side effect | [`OrderSummaryProjector`](src/Orders.Api/ReadModel/OrderSummaryProjector.cs) |
| A client retries a timed-out request and creates a duplicate | **Client-chosen ids + idempotent decisions**: repeating a command that already succeeded is a no-op | [`OrderDecider`](src/Orders.Api/Domain/Order.cs) |
| Events for one entity arrive out of order | **Kafka key = order id**, idempotent producer, relay stops at the first failure | [`KafkaPublisher`](src/Orders.Api/Messaging/Kafka.cs), [`OutboxRelay`](src/Orders.Api/Messaging/OutboxRelay.cs) |
| One bad message blocks the whole partition forever | **Retry with backoff, then dead-letter** table | [`OrderEventsConsumer`](src/Orders.Api/Messaging/OrderEventsConsumer.cs) |
| A consumer crashes after processing but before committing its offset | **Commit the offset only after** the handler's transaction committed; redelivery is safe | [`OrderEventsConsumer`](src/Orders.Api/Messaging/OrderEventsConsumer.cs) |

## How it fits together

```mermaid
flowchart LR
    C[Client] -- "PUT /orders/{id}<br/>POST /orders/{id}/payment" --> API[Orders API]
    API -- "load, decide, append<br/>(expected version)" --> ES[(PostgreSQL<br/>events + outbox<br/>one transaction)]
    ES -- "FOR UPDATE SKIP LOCKED" --> R[Outbox relay]
    R -- "key = order id<br/>idempotent producer" --> K[[Kafka topic: orders]]
    K --> CON[Consumer<br/>commit after handling]
    CON -- "message id + change<br/>one transaction" --> RM[(PostgreSQL<br/>order_summaries<br/>processed_messages)]
    C -- "GET /orders/{id}" --> API
    API -. reads .-> RM
```

Writes are event-sourced: an order's state is a fold over its events, and decisions are pure functions (`state + command -> events`). Reads come from a projection that Kafka keeps up to date, so the read side is eventually consistent.

## Run it

```bash
docker compose up -d                      # PostgreSQL on 55432, Kafka on 59092
dotnet run --project src/Orders.Api

curl -X PUT  localhost:5000/orders/3f1c7a8e-0000-4000-8000-000000000001 -H "Content-Type: application/json" -d '{"customerId":"c-1","amount":49.90}'
curl -X POST localhost:5000/orders/3f1c7a8e-0000-4000-8000-000000000001/payment -H "Content-Type: application/json" -d '{"paymentId":"pay-1"}'
curl         localhost:5000/orders/3f1c7a8e-0000-4000-8000-000000000001
```

## Tests

```bash
dotnet test        # starts real PostgreSQL and Kafka with Testcontainers
```

The suite covers the pure decisions, concurrency conflicts, outbox atomicity, the relay under a broker outage, duplicate delivery, and a full end-to-end flow through Kafka. `FaultInjectionTests`, `DatabaseOutageTests` and `RelayConcurrencyTests` break real infrastructure on purpose: a frozen broker (`PauseAsync`), messages published twice, a payload that cannot be parsed, and a message without headers. See [Testing distributed failure with Testcontainers](https://hunggithubuser.github.io/reliable-backend/blog/testing-distributed-failure-testcontainers.html). To reuse the docker-compose services instead of Testcontainers, set `ORDERS_TEST_POSTGRES` and `ORDERS_TEST_KAFKA`.

## Trade-offs worth knowing

- **At-least-once, not exactly-once.** The outbox guarantees a message is sent at least once; idempotent consumers make the duplicates harmless. That is cheaper and more portable than distributed transactions.
- **Ordering with several relay instances.** `SKIP LOCKED` lets relays share the work, but two relays could publish events of the same order in parallel. Run one relay, or partition the outbox by stream, when strict per-entity order matters.
- **Outbox cleanup.** Published rows stay for auditing here; in production, delete or archive them on a schedule.
- **Read-your-writes.** The read model lags slightly behind commands. Clients that need their own write immediately can read the event stream or wait for the projection.

## About

Built by [Duong Quang Hung](https://hunggithubuser.github.io), a .NET backend engineer who makes event-driven systems reliable. Available part-time for EU teams.
