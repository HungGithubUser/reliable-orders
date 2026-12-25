# The tests behind the sample review

This branch belongs to the [sample report](https://hunggithubuser.github.io/reliable-backend/sample-review.html) of my message-processing reliability review. The report has seven findings about this small order service (.NET 10, PostgreSQL, Kafka). Here is a test for each one, so you do not have to take my word for it. The report itself was written from reading the code, with one test, for F1. The tests for F2 to F7 came later.

- `src/` is the service exactly as I reviewed it, at commit [`2e1b411`](https://github.com/HungGithubUser/reliable-orders/tree/2e1b411).
- [`tests/SampleReview.Tests`](tests/SampleReview.Tests) has one test per finding. Each one **fails** on this code, and the message says what went wrong.
- [`fixes`](fixes) has a small fix per finding, as a patch. With it, the test **passes**.

The [`main` branch](https://github.com/HungGithubUser/reliable-orders/tree/main) has the current service, which passes all seven tests.

## Findings and tests

| Finding and severity in the report | What the test does | Failure on the reviewed code | Fix |
|---|---|---|---|
| **F1** (High) A 15-second database outage stops the whole service | [Stops PostgreSQL for 15 seconds](tests/SampleReview.Tests/F1_DatabaseOutageTests.cs) while a message arrives | The service stopped | [Keep retrying while the database is away](fixes/F1.patch) |
| **F2** (High) With two or more replicas, events of one order can be published out of order | [Runs two replicas](tests/SampleReview.Tests/F2_TwoReplicasTests.cs) and holds back `OrderPlaced` in one of them | `OrderPaid` reached Kafka first, and the paid order is shown as "Placed" | [One active relay](fixes/F2.patch) |
| **F3** (Medium) A Kafka outage keeps a database transaction open for 5 minutes at a time | [Freezes Kafka, then stops it](tests/SampleReview.Tests/F3_BrokerOutageTests.cs), and times the transaction | Open for 300 seconds, both times | [A 30-second message timeout](fixes/F3.patch) |
| **F4** (Medium) Outages are invisible: no health checks, lag or backlog metrics | [Freezes Kafka](tests/SampleReview.Tests/F4_VisibilityTests.cs) until an order is stuck, then asks for the health status | No health check and no metric about it | [A health check on the oldest waiting order](fixes/F4.patch) |
| **F5** (Medium) Dead letters cannot be replayed | [Parks an order during a fault](tests/SampleReview.Tests/F5_DeadLetterReplayTests.cs), repairs the fault, lets the customer pay, then replays | The paid order is still missing | [A replay command, and later events of the order wait for it](fixes/F5.patch) |
| **F6** (Low) Outbox and processed-message tables grow without limit | [Adds rows of 400 days old](tests/SampleReview.Tests/F6_TableGrowthTests.cs) and starts the service | They are still there | [A scheduled cleanup](fixes/F6.patch) |
| **F7** (Low) Synchronous offset commit per message limits throughput | [Counts the commits](tests/SampleReview.Tests/F7_OffsetCommitTests.cs) for 2,000 messages | 2,000 commits | [Commit in the background](fixes/F7.patch) |

## Run it

You need the .NET 10 SDK and Docker. The tests start their own PostgreSQL and Kafka.

```bash
git clone -b sample-review https://github.com/HungGithubUser/reliable-orders.git
cd reliable-orders

dotnet test tests/SampleReview.Tests --filter F5    # fails: "Finding F5: the cause is repaired, but ..."
git apply fixes/F5.patch
dotnet test tests/SampleReview.Tests --filter F5    # passes
git apply -R fixes/F5.patch                         # back to the reviewed code
```

Apply one patch at a time: each was made for the reviewed code, and some change the same lines. Most tests take about a minute with the build; the first run also downloads the packages and the Docker images. F3 takes about 11 minutes on the reviewed code, because it waits until each transaction ends.

A failure that does not start with "Finding" is a problem with the run, for example Docker that is not running.

### The current service

The same tests pass on the service from `main` (commit `180ba6d`, 25 December 2026):

```bash
git restore --source=180ba6d --staged --worktree src
dotnet test tests/SampleReview.Tests                # all pass
git restore --staged --worktree src                 # back to the reviewed code
```

## Results

On 25 December 2026, each test ran five times in each situation, every time on a new GitHub machine:

| Finding | Reviewed code | With its fix | `main` |
|---|---|---|---|
| F1 | fails 5 of 5 | passes 5 of 5 | passes 5 of 5 |
| F2 | fails 5 of 5 | passes 5 of 5 | passes 5 of 5 |
| F3 | fails 5 of 5: open for 300 s | passes 5 of 5: 30 to 31 s | passes 5 of 5: 30 to 31 s |
| F4 | fails 5 of 5 | passes 5 of 5 | passes 5 of 5 |
| F5 | fails 5 of 5 | passes 5 of 5 | passes 5 of 5 |
| F6 | fails 5 of 5 | passes 5 of 5 | passes 5 of 5 |
| F7 | fails 5 of 5: 2,000 commits | passes 5 of 5: 3 commits | passes 5 of 5: 3 commits |

These runs are not the ones behind the numbers in the report. For F7, the report gives a median of 410 messages per second, and 855 with the fix, on one partition. This test uses three partitions and is faster: in these runs 584 to 900, and 1,042 to 2,075 with the fix.

[GitHub Actions](https://github.com/HungGithubUser/reliable-orders/actions/workflows/sample-review.yml) also runs each test on this branch in all three situations. There, a job for the reviewed code is green when the test **fails** with the message of its finding.

## What the tests do not show

- **How often** F2 happens. The test holds back one message to force it.
- **Every part of a finding.** F4 only tests a stuck outbox, not consumer lag or dead letters. F6 does not measure what the growth costs, and F3 does not measure the effect on vacuum. Two parts were added to `main` after commit `180ba6d`, also on 25 December 2026: it measures consumer lag (F4), and a dead letter keeps its topic, partition and offset (F5). The tests here do not check those two; the tests on `main` do.
- **Production-ready fixes.** The patches are the smallest change that solves the tested problem.
  - F4: the report also advises checks for PostgreSQL and Kafka, metrics and alerts. The patch has none of those.
  - F5: the report advises republishing dead letters. The patch, like `main`, applies them directly: while the order waits for its replay, the consumer would park a republished message again. In the patch, a message that arrives just while the last parked one is replayed can stay parked until the next replay, and a message that can never be applied cannot be skipped. `main` handles both.

## What the tests corrected

The later tests confirmed all six problems and changed no severity, but some details in the report were wrong. They were [corrected on 25 December 2026](https://hunggithubuser.github.io/reliable-backend/sample-review.html#corrections). The most important one: the report said that replaying a dead letter is safe, because the consumer skips duplicates. But if `OrderPlaced` is replayed after `OrderPaid` was applied, the order shows "Placed", and replaying `OrderPaid` too does not help: it is skipped as a duplicate. So the order's later events have to wait until the replay.
