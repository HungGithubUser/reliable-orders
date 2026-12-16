# reliable-orders

[![CI](https://github.com/HungGithubUser/reliable-orders/actions/workflows/ci.yml/badge.svg)](https://github.com/HungGithubUser/reliable-orders/actions/workflows/ci.yml)

A small .NET 10 order service that shows how to make an event-driven backend **reliable**: no lost messages, no double processing, no silent overwrites. Plain ASP.NET Core, Npgsql and Confluent.Kafka, no framework magic, so every guarantee is visible in plain code (about 1,100 lines without comments and blank lines).

## The problems it solves

| What goes wrong in many event-driven systems | How this repo prevents it | Where |
|---|---|---|
| State is saved but the message is never sent (crash between `SaveChanges` and `Publish`) | **Transactional outbox**: events and outgoing messages are written in one PostgreSQL transaction | [`EventStore.AppendAsync`](src/Orders.Api/Infrastructure/EventStore.cs) |
| Two requests update the same order at once and one change silently disappears | **Optimistic concurrency** on the event stream (`unique (stream_id, version)`), reload and retry | [`EventStore`](src/Orders.Api/Infrastructure/EventStore.cs), [`OrderCommands`](src/Orders.Api/Application/OrderCommands.cs) |
| Messages are delivered twice (retries, rebalances, relay restarts) and applied twice | **Idempotent consumer**: the message id is stored in the same transaction as the side effect | [`OrderSummaryProjector`](src/Orders.Api/ReadModel/OrderSummaryProjector.cs) |
| A client retries a timed-out request and creates a duplicate | **Client-chosen ids + idempotent decisions**: repeating a command that already succeeded is a no-op | [`OrderDecider`](src/Orders.Api/Domain/Order.cs) |
| Events for one entity arrive out of order | **Kafka key = order id**, idempotent producer, relay stops at the first failure | [`KafkaPublisher`](src/Orders.Api/Messaging/Kafka.cs), [`OutboxRelay`](src/Orders.Api/Messaging/OutboxRelay.cs) |
| One bad message blocks the whole partition forever | **Retry with backoff, then dead-letter** table | [`OrderEventsConsumer`](src/Orders.Api/Messaging/OrderEventsConsumer.cs) |
| After a message is dead-lettered, the same order's next events are applied without it (OrderPaid before OrderPlaced) | **Per-entity parking**: later messages with the same key are parked behind it while other orders keep flowing; an admin endpoint replays them in order, or skips a message that should never apply | [`OrderEventsConsumer`](src/Orders.Api/Messaging/OrderEventsConsumer.cs), [`DeadLetterReplayer`](src/Orders.Api/Messaging/DeadLetterReplayer.cs) |
| A consumer crashes after processing but before committing its offset | **Commit the offset only after** the handler's transaction committed; redelivery is safe | [`OrderEventsConsumer`](src/Orders.Api/Messaging/OrderEventsConsumer.cs) |
| One slow handler caps a partition, however many orders it carries (5 ms per message = 200 msg/s) | **Per-key parallelism**: different keys run concurrently, the same key strictly in order; offsets committed only up to the lowest message still running; in-flight work drained before a rebalance hands partitions over | [`KeyedParallelConsumer`](src/Orders.Api/Messaging/KeyedParallelConsumer.cs) |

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

## Relay latency: polling vs LISTEN/NOTIFY, measured

A trigger on `outbox` sends `NOTIFY outbox` (delivered only on commit), and the relay `LISTEN`s while idle, with a 5 s fallback poll ([`OutboxRelay`](src/Orders.Api/Messaging/OutboxRelay.cs), [`RelayLatencyTests`](tests/Orders.Tests/RelayLatencyTests.cs), benchmark opt-in with `ORDERS_BENCH=1`). Same machine as above, three runs of 50 rows each:

| Relay waits by | Commit-to-publish latency |
|---|---|
| Polling every 200 ms (`Outbox:ListenForNotifications=false`) | median 99–114 ms, p95 192–201 ms |
| LISTEN/NOTIFY (default) | median 0.6–0.7 ms, p95 1.0–1.3 ms |

The cost is on the writers: PostgreSQL serializes the commits of all transactions that sent a notification (a lock held until after commit, see `PreCommit_Notify` in `async.c`). With 8,000 single-row transactions it made no difference for 1 writer, the 8-writer runs were too noisy to call, and with 32 concurrent writers throughput dropped from 36,000–43,000 to 16,800–18,500 commits a second. If your write path is that concurrent, drop the trigger and poll, or read the WAL.

## Sequence ids are not commit order

[`CommitOrderTests`](tests/Orders.Tests/CommitOrderTests.cs) show on real PostgreSQL why the relay asks for `published_at is null` instead of "id greater than the last one published": a transaction that took a lower id but commits later is skipped forever by a watermark reader. They also cover the safe watermark (`(xid8, id)` below `pg_snapshot_xmin`), the xmin filter alone failing, and why one order's events cannot commit out of order here (the unique `(stream_id, version)` makes the second writer wait and fail). Write-up: [The outbox relay that silently skips messages](https://hunggithubuser.github.io/reliable-backend/blog/outbox-commit-order-postgresql.html).

## Per-key parallel consumer, measured

[`KeyedParallelConsumer`](src/Orders.Api/Messaging/KeyedParallelConsumer.cs) is a building block, not wired into the API (the projector is fast enough serially). [`KeyedParallelConsumerTests`](tests/Orders.Tests/KeyedParallelConsumerTests.cs) run it on a real broker:

- 1,000 messages over 100 keys in **one** partition, 5 ms handler: 7.8 s with one message at a time, 0.31 s with 64 in flight (about 25x), every key still in order and never two messages of one key at once.
- A handler that hangs on offset 10 while 11..99 finish: the committed offset stays at 10; the next instance processes 10 and re-delivers 11..99 (duplicates, never loss).
- A second instance joins mid-work (the last 600 messages are produced only once it owns partitions; it handled 212 to 764 of 1,500 over three runs): no key ran on both at once, every key stayed in order, nothing was lost.

## Is it healthy? Health checks and metrics

[`ReliabilityMonitor`](src/Orders.Api/Messaging/ReliabilityMonitor.cs) reads three numbers every 10 s: unpublished outbox rows, the age of the oldest one, and dead letters not yet replayed or skipped. They are exported as metrics (meter `Orders.Reliability`: `orders.outbox.unpublished`, `orders.outbox.oldest_unpublished_age`, `orders.dead_letters.open`) and drive the readiness check:

```bash
curl http://localhost:<port>/health/live    # 200 while the process runs: restarting it does not fix a database or broker outage
curl http://localhost:<port>/health/ready   # Healthy; Degraded (200) if the oldest unpublished row is over 2 min old or dead letters wait;
                                   # Unhealthy (503) if it is over 10 min old, or the database cannot be read
```

Thresholds are in the `Monitoring` configuration section. [`ReliabilityMonitorTests`](tests/Orders.Tests/ReliabilityMonitorTests.cs) cover a row stuck for 15 minutes, an open dead letter (health and gauge), an unreadable database, and both endpoints over HTTP.

## Operating parked messages

```bash
curl      localhost:5000/admin/dead-letters/{orderId}                    # what is parked for this order, in arrival order
curl -X POST localhost:5000/admin/dead-letters/messages/{messageId}/skip  # a message that should never be applied
curl -X POST localhost:5000/admin/dead-letters/{orderId}/replay           # after the fix: apply them in order
```

Replay stops at the first message that still fails (HTTP 409) and applies nothing after it, and it is safe to repeat. Protect these endpoints with your admin authorization; the sample leaves them open.

## Tests

```bash
dotnet test        # starts real PostgreSQL and Kafka with Testcontainers
```

The suite covers the pure decisions, concurrency conflicts, outbox atomicity, the relay under a broker outage, duplicate delivery, and a full end-to-end flow through Kafka. `FaultInjectionTests`, `DatabaseOutageTests` and `RelayConcurrencyTests` break real infrastructure on purpose: a frozen broker (`PauseAsync`), messages published twice, a payload that cannot be parsed, and a message without headers. See [Testing distributed failure with Testcontainers](https://hunggithubuser.github.io/reliable-backend/blog/testing-distributed-failure-testcontainers.html). To reuse the docker-compose services instead of Testcontainers, set `ORDERS_TEST_POSTGRES` and `ORDERS_TEST_KAFKA`.

## Relay throughput, measured

`RelayThroughputBenchmark` drains a backlog of 10,000 outbox rows (2,000 orders x 5 events) into a real single-broker Kafka (`acks=all`, idempotent producer). Opt-in: `ORDERS_BENCH=1 dotnet test -c Release --filter RelayThroughputBenchmark`. Two runs each, on a 16-core Windows machine (WSL 2) with Kafka and PostgreSQL in local Docker containers, so the network round trip is well under a millisecond:

| Relay mode | linger.ms | Throughput |
|---|---|---|
| Sequential (await every message) | 5 (librdkafka default) | 169-176 msg/s |
| Sequential | 0 | 3,700-4,500 msg/s |
| Pipelined, batch 100 | 5 | 12,200-13,100 msg/s |
| Pipelined, batch 500 | 5 | 41,200-46,100 msg/s |

- An awaited `ProduceAsync` waits out `linger.ms` every time, so a sequential relay with the default pays 5 ms per message. The relay now uses `linger.ms=0` when it is sequential (the default): about 20x faster, with no change to ordering.
- Pipelining (`Kafka:PipelinedPublish=true`) queues the whole batch and then awaits every delivery report. It is 3-10x faster again, and `PipelinedRelayOrderingTests` checks that per-order order holds on a real broker. The cost: if the broker is unreachable for longer than `message.timeout.ms`, message N of an order can time out while N+1 still gets through, and N is then re-published after N+1. librdkafka's `enable.gapless.guarantee` (turned on in this mode) does not cover timeouts. Use it only when consumers tolerate that, for example by checking per-order versions.
- On a real network the sequential numbers drop with the round trip (1 ms RTT caps it near 1,000 msg/s); pipelining is far less sensitive to it.

## Trade-offs worth knowing

- **At-least-once, not exactly-once.** The outbox guarantees a message is sent at least once; idempotent consumers make the duplicates harmless. That is cheaper and more portable than distributed transactions.
- **One relay publishes at a time.** Every replica runs a relay, but a transaction-scoped advisory lock lets only one publish at a time, so two replicas cannot interleave one order's events (`RelayConcurrencyTests`). Throughput is therefore one relay's throughput; partition the outbox by stream if you outgrow it.
- **Outbox cleanup.** [`OutboxCleanup`](src/Orders.Api/Messaging/OutboxCleanup.cs) deletes rows published more than 7 days ago, 1,000 at a time, every 10 minutes. Unpublished rows are never deleted, however old: they are a reason to alert, not garbage. Processed-message ids are deleted after 14 days, longer than Kafka's default 7-day retention, so a redelivered message is still recognised.
- **Read-your-writes.** The read model lags slightly behind commands. Clients that need their own write immediately can read the event stream or wait for the projection.

## About

Built by [Duong Quang Hung](https://hunggithubuser.github.io/reliable-backend/en.html), a .NET backend engineer who makes event-driven systems reliable. Available part-time for EU teams.

Want the same checks run on your own system? The [message-processing reliability review](https://hunggithubuser.github.io/reliable-backend/review.html) goes through your consumers, outbox and retries, reproduces the worst findings with failing tests, and gives you a short written report. Here is a [sample report](https://hunggithubuser.github.io/reliable-backend/sample-review.html) on this repo; all seven of its findings have since been fixed here.
