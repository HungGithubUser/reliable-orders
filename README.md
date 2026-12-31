# reliable-orders

[![CI](https://github.com/HungGithubUser/reliable-orders/actions/workflows/ci.yml/badge.svg)](https://github.com/HungGithubUser/reliable-orders/actions/workflows/ci.yml)

A small .NET 10 order service that shows how to make an event-driven backend **reliable**: no message is lost, a message delivered twice is applied once, and two concurrent changes do not overwrite each other. Plain ASP.NET Core, Npgsql and Confluent.Kafka, no messaging framework, so every guarantee is visible in the code (about 1,350 lines without comments and blank lines).

- **Check it:** `dotnet test tests/Orders.Tests`. Needs Docker and the .NET 10 SDK. It starts PostgreSQL and Kafka in containers. In CI these tests run as two parallel jobs of 8 to 11 minutes, build included.
- **Tested with:** .NET 10, Npgsql 10.0.4, Confluent.Kafka 2.16.0, PostgreSQL 17. Kafka: `confluentinc/cp-kafka:7.7.1` in the tests, `apache/kafka:3.9.1` in `docker-compose.yml` and `NewKafkaStartTests`.
- **By:** [Duong Quang Hung](https://hunggithubuser.github.io/reliable-backend/en.html), .NET backend engineer.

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
docker compose up -d --wait
dotnet run --project src/Orders.Api
```

PostgreSQL listens on 55432 and Kafka on 59092. Is port 5000 in use (AirPlay on a Mac)? Start the service with `dotnet run --project src/Orders.Api -- --urls http://localhost:5080` and use 5080 below.

The service keeps this terminal. Open a second one and place and pay an order. Both commands print nothing when they work (HTTP 202). The curl lines are for bash; on Windows use Git Bash or WSL.

```bash
curl -X PUT localhost:5000/orders/3f1c7a8e-0000-4000-8000-000000000001 -H "Content-Type: application/json" -d '{"customerId":"c-1","amount":49.90}'
curl -X POST localhost:5000/orders/3f1c7a8e-0000-4000-8000-000000000001/payment -H "Content-Type: application/json" -d '{"paymentId":"pay-1"}'
```

Read the order. The read model lags a moment: if this prints nothing (HTTP 404) just after the writes, run it again.

```bash
curl localhost:5000/orders/3f1c7a8e-0000-4000-8000-000000000001
```

### Upgrading a database that is already large

The service creates missing tables, columns and indexes when it starts. On a large database, building the two cleanup indexes takes a while, and new orders wait until they are ready (about 10 s in a local test with 5 million processed ids and 1 million outbox rows). Create them before you deploy, without blocking writes:

```sql
create index concurrently if not exists outbox_published on outbox (published_at) where published_at is not null;
create index concurrently if not exists processed_messages_at on processed_messages (processed_at);
```

If one of them fails halfway, PostgreSQL leaves an invalid index behind: drop it and run the statement again.

The setting `Monitoring:OutboxAgeUnhealthy` is now called `Monitoring:OutboxAgeStuck`. The old name is ignored without a warning.

## Relay latency: polling vs LISTEN/NOTIFY, measured

A trigger on `outbox` sends `NOTIFY outbox` (delivered only on commit), and the relay `LISTEN`s while idle, with a 5 s fallback poll ([`OutboxRelay`](src/Orders.Api/Messaging/OutboxRelay.cs), [`RelayLatencyTests`](tests/Orders.Tests/RelayLatencyTests.cs), benchmark opt-in with `ORDERS_BENCH=1`). Three runs of 50 rows each on a 16-core Windows machine (WSL 2), PostgreSQL with `fsync`, `full_page_writes` and `synchronous_commit` on:

| Relay waits by | Commit-to-publish latency |
|---|---|
| Polling every 200 ms (`Outbox:ListenForNotifications=false`) | median 106–110 ms, p95 193–198 ms |
| LISTEN/NOTIFY (default) | median 1.1–1.3 ms, p95 1.5–1.9 ms |

The cost is on the writers: PostgreSQL serializes the commits of all transactions that sent a notification (a lock held until after commit, see `PreCommit_Notify` in `async.c`), so they cannot share a disk flush. Commits a second with 8,000 single-row transactions, from a separate check of four runs (the benchmark in this repo does three):

| Concurrent writers | Without the trigger | With the trigger |
|---|---|---|
| 1 | 658–765 | 570–688 |
| 8 | 2,148–3,245 | 912–1,282 |
| 32 | 4,561–8,886 | 562–1,167 |

With the trigger, about 1,000 commits a second was the ceiling on this disk (0.6 to 1.6 ms per flush on average). If your write path needs more than that, drop the trigger and poll, or read the WAL.

The listening connection sends a keepalive every 2 s. Without one, a connection that a firewall drops silently is never noticed, and every row waits for the fallback poll from then on.

## Sequence ids are not commit order

[`CommitOrderTests`](tests/Orders.Tests/CommitOrderTests.cs) show on real PostgreSQL why the relay asks for `published_at is null` instead of "id greater than the last one published": a transaction that took a lower id but commits later is skipped forever by a watermark reader. They also cover the safe watermark (`(xid8, id)` below `pg_snapshot_xmin`), the xmin filter alone failing, and why one order's events cannot commit out of order here (the unique `(stream_id, version)` makes the second writer wait and fail). Write-up: [The outbox relay that silently skips messages](https://hunggithubuser.github.io/reliable-backend/blog/outbox-commit-order-postgresql.html).

## Per-key parallel consumer, measured

[`KeyedParallelConsumer`](src/Orders.Api/Messaging/KeyedParallelConsumer.cs) is a building block, not wired into the API (the projector is fast enough serially). [`KeyedParallelConsumerTests`](tests/Orders.Tests/KeyedParallelConsumerTests.cs) run it on a real broker:

- 1,000 messages over 100 keys in **one** partition, 5 ms handler: 5.3 to 5.5 s with one message at a time, 0.25 s with 64 in flight (21 to 22 times faster, six runs on GitHub's machines with 4 virtual processors), every key still in order and never two messages of one key at once.
- A handler that hangs on offset 10 while 11..99 finish: the committed offset stays at 10; the next instance processes 10 and re-delivers 11..99 (duplicates, never loss).
- A second instance joins mid-work (the last 600 messages are produced only once it owns partitions; it handled 212 to 716 of 1,500 over six runs): no key ran on both at once, every key stayed in order, nothing was lost.
- After a drain timeout, lost partitions or a shutdown, no queued message starts. A handler that is still running at that moment can overlap with the next owner, so handlers must still be idempotent.
- A second instance joins while the first one is stopping, as in a rolling deploy: none of the 40 messages finished during the stop is handled again. For that, the consumer keeps polling, with its partitions paused, until its handlers are done. Without the polling, the broker refused the last commit and all 40 were repeated.
- When all slots have been busy for about 5 seconds, the consumer pauses its partitions and polls again. So it notices lost partitions even then, within about 5 seconds, and a handler slower than `max.poll.interval.ms` does not cost it the partitions (tested with a 12 s handler and a 6 s limit). A handler that never returns keeps its partition for good: give handlers a timeout and alert on consumer lag.
- A pause drops the messages that the client has fetched ahead, and they are fetched again. That is why it does not pause sooner: with a pause after 100 ms, 1,280 messages from a backlog took 20 s (200 ms handler, 64 in flight); now they take 4 s, the least possible. If your handlers often take longer than 5 seconds, set `QueuedMaxMessagesKbytes` to a few MB or less, so that less is fetched twice.
- Offsets are stored and the client commits them in the background. A synchronous `Commit` blocked the consumer thread while the broker was frozen, and queued messages kept starting after the partitions were lost.
- A failed periodic commit is logged and tried again. Shutdown waits for running handlers for one drain timeout (30 s by default); set it below your host's shutdown timeout. If the broker does not answer at that moment, `Close()` waits for it as well: more than 40 s in a test with a frozen broker, and in one run it had not returned after 3.5 minutes. `Close()` has no time limit, so let your host's shutdown timeout end the process.

## Is it healthy? Health checks and metrics

[`ReliabilityMonitor`](src/Orders.Api/Messaging/ReliabilityMonitor.cs) reads four numbers every 10 s: unpublished outbox rows, the age of the oldest one, outbox rows that Kafka refused as too large (parked), and dead letters not yet replayed or skipped. It also asks PostgreSQL whether it is read-only, as a standby is, and as some managed servers become when the disk is almost full. An order with a parked row does not count as unpublished: it waits for you, not for the broker. They are .NET metrics (meter `Orders.Reliability`: `orders.outbox.unpublished`, `orders.outbox.oldest_unpublished_age`, `orders.outbox.parked`, `orders.dead_letters.open`) and drive the readiness check. Nothing exports the metrics yet: the sample has no `/metrics` address and no OpenTelemetry package. Add the exporter your monitoring uses and register this meter with it; `dotnet-counters` shows the values locally. If the numbers are more than 35 s old because the database cannot be read, these metrics have no value, so alert when they are missing too. A read-only database shows only in the readiness check, not in these metrics.

[`ConsumerLagMonitor`](src/Orders.Api/Messaging/ConsumerLagMonitor.cs) asks Kafka every 10 s how far the consumer group is behind, per partition (`orders.consumer.lag`, tag `partition`, same meter). It compares committed offsets with the end of each partition, so it also sees a consumer that hangs, is paused or has stopped. It reads them through a consumer that never subscribes, and so never joins the group: the admin client's `ListConsumerGroupOffsetsAsync` in Confluent.Kafka 2.16.0 can crash the whole process, for example against a new Kafka. Every instance reports the whole group: take the maximum, not the sum, and alert when the metric is missing too, because no instance means no metric. The health check does not judge the size of the lag, only progress: messages wait in a partition and its committed offset has not moved for 5 minutes (`Monitoring:ConsumerStuckAfter`; a restart of the service starts the count again). A consumer that is far behind but moving stays healthy, so alert on the metric for that. This service writes its topic without transactions. On a topic with a transactional producer the check can give a false alarm: the marker at the end of a transaction takes an offset that no consumer receives, so the lag of a consumer that has read everything stays at 1 or more, and after 5 quiet minutes the check calls it stuck. If Kafka does not answer, the metric has no value and the check says that the lag is unknown.

```bash
curl localhost:5000/health/live
curl localhost:5000/health/ready
```

- `live` answers 200 while the process runs: restarting it does not fix a database or broker outage.
- `ready` answers `Healthy`, `Degraded` or `Unhealthy`:
  - `Degraded` (200): the oldest unpublished row is over 2 min old, parked rows or dead letters wait, the consumer is stuck, or Kafka does not say how far it is (also in the first seconds after the start).
  - `Unhealthy` (503): the database cannot be read, or is read-only. Then no order can be saved.

A broker outage never makes it 503: the API accepts orders without Kafka, also when it starts during the outage, and the outbox delivers them later ([`BrokerDownAtStartTests`](tests/Orders.Tests/BrokerDownAtStartTests.cs)). Alert on `Degraded` or on the metrics. Thresholds are in the `Monitoring` configuration section. [`ReliabilityMonitorTests`](tests/Orders.Tests/ReliabilityMonitorTests.cs) cover a row stuck for 15 minutes, a parked row, an open dead letter (health and gauge), an unreadable database, a read-only one, and both endpoints over HTTP. [`ConsumerLagMonitorTests`](tests/Orders.Tests/ConsumerLagMonitorTests.cs) cover a consumer that is alive but stuck on one message, one that is behind but moving, a group that never committed, a committed offset that retention has deleted, and a Kafka that does not answer. [`NewKafkaStartTests`](tests/Orders.Tests/NewKafkaStartTests.cs) starts the service against a Kafka that no group has used yet.

## Operating parked messages

List what is parked for one order, in arrival order, with topic, partition and offset:

```bash
curl localhost:5000/admin/dead-letters/{orderId}
```

Skip a message that should never be applied:

```bash
curl -X POST localhost:5000/admin/dead-letters/messages/{messageId}/skip
```

After the fix, apply what is parked for an order, in arrival order:

```bash
curl -X POST localhost:5000/admin/dead-letters/{orderId}/replay
```

Both the list and the replay work on one order at a time, and the health check only gives a count. To see every open dead letter, ask the database:

```sql
select entity_key as order_id, message_id, type, error, failed_at from dead_letters where resolved_at is null order by parked_seq;
```

After a bug that hit many orders, call replay once for each `order_id`. A message without a key has no `order_id`: replay cannot reach it, only skip can, with its `message_id`.

Replay stops at the first message that still fails (HTTP 409) and applies nothing after it, and it is safe to repeat. The answer names that message and its position in Kafka (topic/partition/offset; empty for a message parked before positions were stored). One exception to the arrival order: if an event was parked because it arrived before its `OrderPlaced`, and `OrderPlaced` is parked behind it, replay applies `OrderPlaced` first ([`DeadLetterReplayTests`](tests/Orders.Tests/DeadLetterReplayTests.cs)). Skip answers 404 if the message is not parked any more, or if it turns out to be applied already (it is then closed as replayed). Protect these endpoints with your admin authorization; the sample leaves them open.

An event over 900,000 bytes is refused before it is committed. If Kafka still refuses an outbox row as too large (a topic with a lower limit), the relay sets `parked_at` on it, logs an error and holds back that order's later rows; other orders keep flowing ([`OversizedEventTests`](tests/Orders.Tests/OversizedEventTests.cs)). The error log has the message id; `select id, park_reason from outbox where parked_at is not null and published_at is null` lists all of them. Then choose:

- **Send it after all.** Raise the topic's `max.message.bytes` or shorten the payload, then `update outbox set parked_at = null where id = '{messageId}'`. Raising Kafka's limits does not help for a message over 1,000,000 bytes: the client in this repo refuses it itself, because `KafkaPublisher` keeps the client's default `message.max.bytes`.
- **Skip it.** `update outbox set published_at = now() where id = '{messageId}'`. The event is never sent, and the order's later rows go out. Make sure the consumers can do without it.

A database outage never dead-letters a message: the consumer waits and tries again, so alert on `orders.consumer.lag`. The exception is a message whose own statement always times out (a bad plan, a slow trigger). If the database answers a `select 1` after every one of those timeouts for 15 minutes (`Kafka:ParkSlowMessageAfter`), the message is parked and the consumer moves on. Until then this instance handles nothing else: it reads all its partitions in one loop, so with one replica no order's read model moves for those 15 minutes ([`DatabaseOutageTests`](tests/Orders.Tests/DatabaseOutageTests.cs)). Do not count on a second replica: after `max.poll.interval.ms` (5 minutes by default) it takes over these partitions, the one with the slow message included. If your orders cannot wait that long, lower the limit, or change the loop: pause the partition of the slow message, seek back to that message, and go on with the others. A migration that locks a table for longer than that looks the same, and so does a database that is overloaded for that long: then healthy messages are parked, about one per instance every 15 minutes. Set the limit longer than your longest migration, or replay the parked messages afterwards.

**Adding an event type takes two releases.** An instance that does not know a type cannot apply it: it parks the message after about 3 seconds, and the order's later messages behind it, until you replay the order. It also answers 500 to commands for that order. In a rolling deploy, old instances still run next to new ones. So first release the code that can read the type (`EventSerializer`, `OrderState.Apply`, `OrderSummaryProjector`) everywhere, and only then the code that writes it. Rolling back past the first release has the same effect.

Each start brings the schema up to date ([`Schema`](src/Orders.Api/Infrastructure/Schema.cs)). If there is something to change and a table stays busy (a `pg_dump`, for example), new orders wait too, for at most 10 s per lock. Then the start fails, and the next start tries again. So run the service under something that restarts it. Building an index has no such limit: new orders can wait until it is done.

## Tests

This service only. It starts PostgreSQL and Kafka with Testcontainers:

```bash
dotnet test tests/Orders.Tests
```

All 18 test projects, also with RabbitMQ, Redis, PgBouncer, Toxiproxy and the Azure Service Bus emulator:

```bash
dotnet test
```

In CI the 18 projects run as parallel jobs (`Orders.Tests` as two) and add up to about 70 minutes. On one GitHub machine with 4 processors, plain `dotnet test` took 30 and 37 minutes. It runs several projects at once, and in one of those two runs a timing test in `NetworkLatency.Tests` failed. Run such a project alone to check it: `dotnet test tests/NetworkLatency.Tests`.

The suite covers the pure decisions, concurrency conflicts, outbox atomicity, the relay under a broker outage, duplicate delivery, and a full end-to-end flow through Kafka. `FaultInjectionTests`, `DatabaseOutageTests` and `RelayConcurrencyTests` break real infrastructure on purpose: a frozen broker and a frozen database (`PauseAsync`), messages published twice, a payload that cannot be parsed, a message without headers, and a message whose statement always times out. See [Testing distributed failure with Testcontainers](https://hunggithubuser.github.io/reliable-backend/blog/testing-distributed-failure-testcontainers.html). To reuse the docker-compose services instead of Testcontainers, set `ORDERS_TEST_POSTGRES` and `ORDERS_TEST_KAFKA`.

## Relay throughput, measured

`RelayThroughputBenchmark` drains a backlog of 10,000 outbox rows (2,000 orders x 5 events) into a real single-broker Kafka (`acks=all`, idempotent producer). Opt-in: `ORDERS_BENCH=1 dotnet test tests/Orders.Tests -c Release --filter RelayThroughputBenchmark --logger "console;verbosity=detailed"` (PowerShell: `$env:ORDERS_BENCH=1` first). Six runs on GitHub's machines with 4 virtual processors, each setting twice per run. PostgreSQL has durable settings, and it runs with Kafka in containers on the same machine, so the network round trip is well under a millisecond:

| Relay mode | linger.ms | Throughput |
|---|---|---|
| Sequential (await every message) | 5 (librdkafka default) | 176-189 msg/s |
| Sequential | 0 | 2,400-5,400 msg/s |
| Pipelined, batch 100 | 5 | 10,200-12,800 msg/s |
| Pipelined, batch 500 | 5 | 28,500-42,000 msg/s |

- A seventh run, on 25 December 2026, was partly below these ranges: down to 174 msg/s (sequential, linger 5), 7,834 (batch 100) and 18,733 (batch 500). Expect other numbers on your machine.
- An awaited `ProduceAsync` waits out `linger.ms` every time, so a sequential relay with the default pays 5 ms per message. The relay now uses `linger.ms=0` when it is sequential (the default): 14 to 29 times faster in these runs, depending on the machine, with no change to ordering.
- Pipelining (`Kafka:PipelinedPublish=true`) queues the whole batch and then awaits every delivery report. It is faster again: 2 to 5 times with batches of 100 and 6 to 15 times with batches of 500, and `PipelinedRelayOrderingTests` checks that per-order order holds on a real broker. The cost: if the broker is unreachable for longer than `message.timeout.ms`, message N of an order can time out while N+1 still gets through, and N is then re-published after N+1. librdkafka's `enable.gapless.guarantee` (turned on in this mode) does not cover timeouts. Use it only when consumers tolerate that, for example by checking per-order versions. This repo's projector does not: it refuses an `OrderPaid` that arrives before its `OrderPlaced`, and both end up in the dead letters.
- On a real network the sequential numbers drop with the round trip (1 ms RTT caps it near 1,000 msg/s); pipelining is far less sensitive to it.

## Write-ups: what each test project measured

Most test projects here back one or more posts that explain the result in plain words. Each post says what was measured and on which versions.

### [AzureServiceBus.Tests](tests/AzureServiceBus.Tests)

- [Azure Service Bus peek-lock in .NET: with lock renewal off, a slow handler ran 10 times and was dead-lettered](https://hunggithubuser.github.io/reliable-backend/blog/azure-service-bus-peek-lock-slow-handler-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Azure Service Bus sessions in .NET: what happens to the order when the session lock is lost](https://hunggithubuser.github.io/reliable-backend/blog/azure-service-bus-session-lock-lost-order-dotnet.html?utm_source=github&utm_campaign=readme-posts)

### [EfConcurrency.Tests](tests/EfConcurrency.Tests)

- [EF Core EnableRetryOnFailure against a frozen PostgreSQL: a silent duplicate insert, and errors for rows that were saved](https://hunggithubuser.github.io/reliable-backend/blog/ef-core-retry-on-failure-frozen-postgresql-duplicate-insert.html?utm_source=github&utm_campaign=readme-posts)
- [EF Core EnableRetryOnFailure with an outbox transaction: the retry that writes an orphan message](https://hunggithubuser.github.io/reliable-backend/blog/ef-core-retry-strategy-transaction-outbox-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [EF Core with SERIALIZABLE on PostgreSQL: 40001 instead of lost updates, and retries that work only if they repeat the read](https://hunggithubuser.github.io/reliable-backend/blog/ef-core-serializable-repeatable-read-40001-retry-postgresql.html?utm_source=github&utm_campaign=readme-posts)
- [Lost updates in parallel .NET message handlers: measured with EF Core on PostgreSQL](https://hunggithubuser.github.io/reliable-backend/blog/ef-core-lost-updates-concurrent-handlers-postgresql.html?utm_source=github&utm_campaign=readme-posts)
- [Npgsql through PgBouncer transaction pooling: two lock holders, leaked SETs and another client's query result](https://hunggithubuser.github.io/reliable-backend/blog/npgsql-pgbouncer-transaction-mode-advisory-lock-set-prepared-statements.html?utm_source=github&utm_campaign=readme-posts)
- [The Npgsql connection pool after a PostgreSQL restart: one failed request, or one per busy connection](https://hunggithubuser.github.io/reliable-backend/blog/npgsql-connection-pool-after-postgresql-restart.html?utm_source=github&utm_campaign=readme-posts)

### [Hangfire.Tests](tests/Hangfire.Tests)

- [Hangfire with PostgreSQL: when a background job runs twice (killed worker, job longer than the invisibility timeout, shutdown, retries), measured](https://hunggithubuser.github.io/reliable-backend/blog/hangfire-postgresql-duplicate-job-execution-dotnet.html?utm_source=github&utm_campaign=readme-posts)

### [HttpResilience.Tests](tests/HttpResilience.Tests)

- [HttpClient AddStandardResilienceHandler and POST: an order per attempt, and a timeout for orders that were created](https://hunggithubuser.github.io/reliable-backend/blog/httpclient-standard-resilience-handler-post-retry-duplicate-dotnet.html?utm_source=github&utm_campaign=readme-posts)

### [KafkaFlowConsumer.Tests](tests/KafkaFlowConsumer.Tests)

- KafkaFlow 4.2.0 when a second consumer joins (cooperative-sticky, slow handlers, full buffers) and when the process is killed, with controls: the KafkaFlow part of [Per-key parallel Kafka consumers in .NET](https://hunggithubuser.github.io/reliable-backend/blog/kafka-parallel-consumer-dotnet.html?utm_source=github&utm_campaign=readme-posts#libraries)

### [KafkaPoisonMessage.Tests](tests/KafkaPoisonMessage.Tests)

- [Kafka poison message in .NET: catch-and-continue drops it, a crash skips it or blocks the partition, a dead-letter topic keeps it](https://hunggithubuser.github.io/reliable-backend/blog/kafka-poison-message-deserialization-error-dotnet.html?utm_source=github&utm_campaign=readme-posts)

### [KafkaShutdown.Tests](tests/KafkaShutdown.Tests)

- [Kafka consumer shutdown in .NET, tested: without Close() the partition stalled 44 s; a SIGKILL under auto-commit lost a message](https://hunggithubuser.github.io/reliable-backend/blog/kafka-consumer-sigterm-sigkill-graceful-shutdown-dotnet.html?utm_source=github&utm_campaign=readme-posts)

### [MassTransitOutbox.Tests](tests/MassTransitOutbox.Tests)

- [A MassTransit outbox bug worth checking for: Publish after SaveChanges, found in evolutionary-architecture-by-example](https://hunggithubuser.github.io/reliable-backend/blog/evolutionary-architecture-masstransit-outbox-review.html?utm_source=github&utm_campaign=readme-posts)
- [Other ways the MassTransit EF Core bus outbox is skipped, and a check for your own tests](https://hunggithubuser.github.io/reliable-backend/blog/evolutionary-architecture-masstransit-outbox-review.html?utm_source=github&utm_campaign=readme-posts#other-ways) (tests: [SkippedOutbox](tests/MassTransitOutbox.Tests/SkippedOutbox))
- [EshopModularMonoliths' outbox, reviewed: one failed publish resends the batch, overlapping replicas send it twice](https://hunggithubuser.github.io/reliable-backend/blog/eshop-modular-monoliths-outbox-review.html?utm_source=github&utm_campaign=readme-posts)
- [MassTransit EF Core inbox, measured: it drops duplicates inside the window, not after it or with a new MessageId](https://hunggithubuser.github.io/reliable-backend/blog/masstransit-ef-core-inbox-duplicate-detection-window-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [MassTransit EF Core inbox, measured: concurrent duplicates run the consumer once, but the losing copy fails to _error](https://hunggithubuser.github.io/reliable-backend/blog/masstransit-ef-core-inbox-concurrent-duplicates-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [MassTransit Publish when RabbitMQ goes away: it waits, a cancelled publish may still arrive, and one success can deliver twice](https://hunggithubuser.github.io/reliable-backend/blog/masstransit-rabbitmq-publish-broker-outage-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [MassTransit consumer, RabbitMQ outage mid-message: if the connection closes before the ack, the handler runs twice](https://hunggithubuser.github.io/reliable-backend/blog/masstransit-consumer-rabbitmq-restart-mid-message-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [MassTransit poison messages on RabbitMQ: in-memory retry holds the consumer, redelivery multiplies handler calls, and without the delayed-exchange plugin the endpoint stalls](https://hunggithubuser.github.io/reliable-backend/blog/masstransit-poison-message-retry-redelivery-rabbitmq-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [RabbitMQ quorum queue delivery limit in .NET: 21 deliveries, then dropped, and the MassTransit messages it drops without an _error entry](https://hunggithubuser.github.io/reliable-backend/blog/rabbitmq-quorum-queue-delivery-limit-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [When an outbox publish fails: mark it done, stop, or retry and park (tested)](https://hunggithubuser.github.io/reliable-backend/blog/outbox-publish-failure-strategies-dotnet.html?utm_source=github&utm_campaign=readme-posts)

### [MassTransitSwitch.Tests](tests/MassTransitSwitch.Tests)

- A service moves from MassTransit 8.5.13 to Wolverine 7.4.3 on the same RabbitMQ queue and PostgreSQL database: waiting messages are handled once, unsent outbox rows and `_error` stay behind, and two settings decide whether messages are lost or the service starts. Also the safe order, a message scheduled by v8, and the way back to v8. Explained in [Leaving MassTransit v8: what happens to waiting messages](https://hunggithubuser.github.io/reliable-backend/blog/masstransit-dotnet-reliability-guide.html?utm_source=github&utm_campaign=readme-posts#v8)

### [Orders.Tests](tests/Orders.Tests)

- ["The connection pool has been exhausted": Npgsql and parallel .NET message handlers, measured](https://hunggithubuser.github.io/reliable-backend/blog/npgsql-connection-pool-exhausted-parallel-handlers.html?utm_source=github&utm_campaign=readme-posts)
- [A new Kafka consumer group in .NET skips messages by default: auto.offset.reset, tested](https://hunggithubuser.github.io/reliable-backend/blog/kafka-auto-offset-reset-new-consumer-group-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [A slow Kafka handler in .NET gets the same message processed twice: max.poll.interval.ms, tested](https://hunggithubuser.github.io/reliable-backend/blog/kafka-max-poll-interval-slow-handler-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Adding Kafka partitions breaks per-key ordering, and librdkafka's default partitioner is not Java's](https://hunggithubuser.github.io/reliable-backend/blog/kafka-adding-partitions-key-ordering-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [BackgroundService message consumers in .NET 10: exceptions, startup and graceful shutdown, tested](https://hunggithubuser.github.io/reliable-backend/blog/backgroundservice-consumer-exceptions-shutdown-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Confluent.Kafka Commit when the broker freezes: it blocked for the whole outage, and UnknownMemberId does not say whether the offset was saved](https://hunggithubuser.github.io/reliable-backend/blog/kafka-consumer-commit-frozen-broker-unknown-member-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Confluent.Kafka ProduceAsync when the broker freezes: a NotPersisted timeout that was persisted, and a duplicate without idempotence](https://hunggithubuser.github.io/reliable-backend/blog/kafka-produceasync-frozen-broker-timeout-duplicate-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Exit code 139 with Confluent.Kafka: the admin call that kills a .NET process](https://hunggithubuser.github.io/reliable-backend/blog/confluent-kafka-exit-code-139-listconsumergroupoffsets-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Kafka consumer offsets in .NET: the default can lose messages, Commit per message is slow, here is the fix](https://hunggithubuser.github.io/reliable-backend/blog/kafka-consumer-offset-commit-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Kafka cooperative-sticky rebalancing in .NET: what changes in your handlers, and the rolling-deploy trap](https://hunggithubuser.github.io/reliable-backend/blog/kafka-cooperative-sticky-rebalancing-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Kafka producer retries without idempotence: 50 successes, 52 messages, reordered in 2 of 3 runs](https://hunggithubuser.github.io/reliable-backend/blog/kafka-producer-retry-duplicates-reordering-idempotence-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Kafka transactions in .NET: an unfinished transaction stalls read_committed consumers of its partition, tested](https://hunggithubuser.github.io/reliable-backend/blog/kafka-transactions-read-committed-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Leader election with a PostgreSQL advisory lock in .NET: which connection holds it matters](https://hunggithubuser.github.io/reliable-backend/blog/postgresql-advisory-lock-leader-election-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Npgsql transient errors in .NET: what IsTransient really covers, and the two retry traps](https://hunggithubuser.github.io/reliable-backend/blog/npgsql-transient-errors-retries-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Npgsql when PostgreSQL stops answering: a 30-second timeout that takes 60 seconds, and a COMMIT that failed but committed](https://hunggithubuser.github.io/reliable-backend/blog/npgsql-frozen-postgresql-timeouts-commit-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [One line made my .NET Kafka outbox relay over 10 times faster](https://hunggithubuser.github.io/reliable-backend/blog/kafka-outbox-relay-linger-ms-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Outbox relay latency in .NET: polling vs PostgreSQL LISTEN/NOTIFY, measured](https://hunggithubuser.github.io/reliable-backend/blog/outbox-listen-notify-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [Per-key parallel Kafka consumers in .NET: over 20x throughput without breaking order or losing offsets](https://hunggithubuser.github.io/reliable-backend/blog/kafka-parallel-consumer-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [PostgreSQL as a job queue in .NET: FOR UPDATE SKIP LOCKED, measured](https://hunggithubuser.github.io/reliable-backend/blog/postgresql-job-queue-skip-locked-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [The outbox pattern in .NET without a framework (and the 3 bugs it prevents)](https://hunggithubuser.github.io/reliable-backend/blog/outbox-pattern-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [The outbox relay that silently skips messages: sequence ids and commit order in PostgreSQL](https://hunggithubuser.github.io/reliable-backend/blog/outbox-commit-order-postgresql.html?utm_source=github&utm_campaign=readme-posts)

### [RabbitMqConfirms.Tests](tests/RabbitMqConfirms.Tests)

- [RabbitMQ.Client 7: what happens to a message when your async handler throws](https://hunggithubuser.github.io/reliable-backend/blog/rabbitmq-async-consumer-exception-unacked-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [RabbitMQ consumer timeout in .NET: tested on 4.1 and 4.4, and the late ack that raises no error](https://hunggithubuser.github.io/reliable-backend/blog/rabbitmq-consumer-timeout-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [RabbitMQ dead-letter queues in .NET: setup, delayed retries, and why nack with requeue: true loops forever on RabbitMQ 4.3+](https://hunggithubuser.github.io/reliable-backend/blog/rabbitmq-dead-letter-queue-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [RabbitMQ publisher confirms in .NET: what an unconfirmed publish hides, and what confirms really cost](https://hunggithubuser.github.io/reliable-backend/blog/rabbitmq-publisher-confirms-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- [What a RabbitMQ consumer crash redelivers, and what autoAck loses: tested in .NET](https://hunggithubuser.github.io/reliable-backend/blog/rabbitmq-prefetch-consumer-crash-redelivery-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- A reconnect that is accepted but never answered: RabbitMQ.Client 7.3.1 recovers, 7.2.2 was still not consuming after 75 seconds ([StuckReconnectTests](tests/RabbitMqConfirms.Tests/StuckReconnectTests.cs), and [with MassTransit](tests/MassTransitOutbox.Tests/StuckReconnectTests.cs) 8.5.12 and 8.5.13): the reconnect part of [RabbitMQ in .NET: messages lost, duplicated or stuck](https://hunggithubuser.github.io/reliable-backend/blog/rabbitmq-dotnet-reliability-guide.html?utm_source=github&utm_campaign=readme-posts)

### [RedisStreams.Tests](tests/RedisStreams.Tests)

- [Redis Streams consumer groups in .NET: a crashed consumer's message never comes back on its own, and one slower than the claim's min-idle-time is processed twice](https://hunggithubuser.github.io/reliable-backend/blog/redis-streams-consumer-group-crash-xautoclaim-dotnet.html?utm_source=github&utm_campaign=readme-posts)

### [Wolverine.Tests](tests/Wolverine.Tests)

- [Wolverine's durable outbox when RabbitMQ is down: 200 of 200 delivered, and what Inline and Buffered sending lose](https://hunggithubuser.github.io/reliable-backend/blog/wolverine-durable-outbox-rabbitmq-outage-dotnet.html?utm_source=github&utm_campaign=readme-posts)
- How small Maximum Pool Size can be for Wolverine's durable inbox and outbox on PostgreSQL: five replicas with pools of 2, 4 and 20, and what happens when a handler keeps a connection from the same pool ([WolverineConnectionPoolTests](tests/Wolverine.Tests/WolverineConnectionPoolTests.cs))

## Trade-offs worth knowing

- **At-least-once, not exactly-once.** The outbox guarantees a message is sent at least once; idempotent consumers make the duplicates harmless. That is cheaper and more portable than distributed transactions.
- **How safe a confirmed event is depends on your cluster.** The producer uses `acks=all`, which waits only for the replicas that are in sync at that moment. Kafka's defaults are one replica, and `min.insync.replicas=1`: then one broker's copy is enough for the relay to mark a row as published, and if that broker loses its disk, the event is gone from Kafka. Use a replication factor of 3 **and** `min.insync.replicas=2`. The service creates the topic with the cluster's defaults, does not check them and does not warn. If it has no right to create topics, create the topic yourself ([`TopicRightsTests`](tests/Orders.Tests/TopicRightsTests.cs)). The event itself stays in the `events` table.
- **One relay publishes at a time.** Every replica runs a relay, but a transaction-scoped advisory lock lets only one publish at a time, so two replicas cannot interleave one order's events (`RelayConcurrencyTests`). If PostgreSQL drops the relay's session in the middle of a batch, the lock is free while that relay still publishes: the next one then sends duplicates. If the relay's machine vanishes in the middle of a batch, without closing its connection, the lock is free after about 30 seconds: the batch sets `tcp_keepalives_*` and `tcp_user_timeout` for its own transaction ([`VanishedRelayTests`](tests/Orders.Tests/VanishedRelayTests.cs)). With Linux defaults it would take over two hours, with those of Amazon RDS and Cloud SQL about 6 minutes. Behind PgBouncer those settings only watch the pooler: set its own `tcp_keepidle`, `tcp_keepintvl`, `tcp_keepcnt` and `tcp_user_timeout` too. Throughput is therefore one relay's throughput; partition the outbox by stream if you outgrow it.
- **One Kafka partition without a leader stops all orders.** The relay stops at the first row that Kafka does not confirm. Each attempt takes 30 seconds (`message.timeout.ms`), with a pause of at most 10 in between, and the rows behind it wait, also those of partitions that work ([`DeadPartitionTests`](tests/Orders.Tests/DeadPartitionTests.cs)). The rows before it are marked as published and not sent again. In pipelined mode, rows behind it can reach Kafka and are sent again on every attempt. Letting other partitions pass needs one relay per partition, or a relay that skips the orders of a failing partition. The alert is the age of the oldest unpublished row.
- **A slow Kafka makes a long transaction.** The 30 seconds are per message, and a batch of 100 rows is one PostgreSQL transaction, idle while the relay waits for Kafka. A server with a short `idle_in_transaction_session_timeout` would end it before the rows are marked, and the batch would be sent again, every time. So the relay sets its own limit of 5 minutes, for this transaction only ([`IdleTransactionLimitTests`](tests/Orders.Tests/IdleTransactionLimitTests.cs)). It is not switched off: a relay that freezes would keep the lock and stop the other replicas. A batch that takes longer than 5 minutes (3 seconds per message) is sent again and again: lower the `BatchSize` constant in `OutboxRelay`. If your server sets `transaction_timeout` (PostgreSQL 17 and later), keep that longer than your slowest batch: the relay does not change it. The same goes for PgBouncer's `idle_transaction_timeout` (off by default).
- **The relay orders by an identity column, not by time.** `outbox.seq` is handed out at insert. `created_at` is the transaction start time, so rows written in one transaction share it, and the version 7 UUID in `id` is random within a millisecond: ordering by `created_at, id` relayed 18, 70 and 103 of 200 five-event appends out of order in three runs (`OutboxOrderTests`). If you write the outbox with EF Core, make `seq` the primary key: EF Core sorts the inserts of one `SaveChanges` by key, so with the message id as the key `seq` follows the ids (197 to 199 of 200 saves out of order, `OutboxRowOrderTests`). A sequence number is not commit order across transactions, but one order's transactions queue on the unique `(stream_id, version)` before they take a number.
- **Outbox cleanup.** [`OutboxCleanup`](src/Orders.Api/Messaging/OutboxCleanup.cs) deletes rows published more than 7 days ago, 1,000 at a time, every 10 minutes. Unpublished rows are never deleted, however old: they are a reason to alert, not garbage. Processed-message ids are deleted after 21 days, longer than Kafka can keep a message by default (7 days of retention, plus up to 7 days until its log segment is closed), so a redelivered message is still recognised.
- **Read-your-writes.** The read model lags slightly behind commands. Clients that need their own write immediately can read the event stream or wait for the projection.

## About

Built by [Duong Quang Hung](https://hunggithubuser.github.io/reliable-backend/en.html), a .NET backend engineer. My own sample, not client work, made with AI tools. Available part-time for EU teams.

Want the same checks run on your own system? The [message-processing reliability review](https://hunggithubuser.github.io/reliable-backend/review.html) goes through your consumers, outbox and retries, shows the serious findings with a failing test where your setup allows it, otherwise a step-by-step scenario, and gives you a short written report. Here is a [sample report](https://hunggithubuser.github.io/reliable-backend/sample-review.html) on an earlier version of this repo. All seven of its findings have since been fixed here, and the [`sample-review` branch](https://github.com/HungGithubUser/reliable-orders/tree/sample-review) has a test for each.
