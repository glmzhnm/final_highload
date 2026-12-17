# LedgerFlow: a distributed banking ledger

Final project for the Data-Intensive Application Development course.

Team: Galymzhan Bazarbayev, <teammate name>

LedgerFlow is a money transfer platform. Customers open accounts, deposit and withdraw money and send transfers to each other. Every transfer passes an asynchronous fraud check and is executed by a saga. Accounts are hash partitioned across two PostgreSQL shards, every shard has a streaming replica that can be promoted, services talk through a three-broker Kafka cluster with Avro schemas, a ClickHouse read model serves analytics, and Prometheus and Grafana show what the system is doing.

The domain was chosen because it makes every course topic necessary rather than decorative: money cannot be created or lost (transactions, consistency), the data must survive node failures (replication), it must scale past one database (partitioning), and transfers between shards need distributed coordination (sagas, idempotency, event-driven architecture).

![Architecture](docs/architecture.png)

## Quick start

Requirements: Docker with Compose v2, about 6 GB of free RAM.

```bash
make up            # or: docker compose up -d --build
./scripts/demo.sh  # scripted walkthrough of every flow (needs curl and python3)
make load          # 2000 concurrent transfers, then a reconciliation check
make explain       # EXPLAIN ANALYZE of the statement and outbox queries
make encoding      # JSON vs Avro, schema evolution, registry compatibility
./scripts/chaos.sh # list of failure scenarios
```

| What | URL |
|---|---|
| Ledger API (Swagger UI) | http://localhost:8000/docs |
| Analytics API (Swagger UI) | http://localhost:8001/docs |
| Grafana dashboard "LedgerFlow" (no login) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Kafka UI (topics, partitions, consumer groups, Avro messages) | http://localhost:8080 |
| Schema Registry | http://localhost:8081/subjects |
| Postgres shard0 primary / replica | localhost:54320 / 54321 (user and password: ledgerflow) |
| Postgres shard1 primary / replica | localhost:54330 / 54331 |
| ClickHouse HTTP | http://localhost:8123 (ledgerflow / ledgerflow) |

## Components

| Component | Technology | Responsibility |
|---|---|---|
| ledger-api | Python 3.12, FastAPI | Accounts, deposits, withdrawals, transfer requests, statements, admin endpoints. Stateless, routes every request to the right shard. |
| pg-shard0/1-primary | PostgreSQL 16 | System of record. Each shard owns 8 of the 16 logical partitions. |
| pg-shard0/1-replica | PostgreSQL 16 hot standby | Physical streaming replica. Serves eventually consistent reads and can be promoted to primary. |
| outbox-relay | Python, confluent-kafka | Publishes the transactional outbox of every shard to Kafka in Kafka transactions. One leader per shard (Postgres advisory lock), zombies fenced by the transactional.id epoch. |
| kafka-1/2/3 | Apache Kafka 3.9 in KRaft mode | Durable, partitioned, replicated event log. |
| schema-registry | Confluent Schema Registry | Stores Avro schemas, enforces BACKWARD compatibility. |
| fraud-service | Python, Redis | Consumes transfer requests, applies limits, publishes decisions. |
| saga-worker | Python | Sender side of the saga: debit, complete, compensate. Runs the stuck-saga sweeper. |
| credit-worker | Python | Receiver side of the saga: credit the destination account or refuse. |
| analytics-worker | Python, ClickHouse | Builds the analytics read model from Kafka in batches. |
| analytics-api | FastAPI, ClickHouse | Aggregations: volume per minute, status breakdown, top accounts. |
| prometheus, grafana, kafka-exporter | | Metrics from every service, consumer lag per group, a provisioned dashboard. |

## Transfer flow

```mermaid
sequenceDiagram
    participant C as Client
    participant API as ledger-api
    participant S0 as shard of sender
    participant K as Kafka
    participant F as fraud-service
    participant W as saga-worker
    participant CW as credit-worker
    participant S1 as shard of receiver

    C->>API: POST /transfers (Idempotency-Key, X-Request-ID)
    API->>S0: tx: transfer PENDING_REVIEW + outbox events
    API-->>C: 202 Accepted
    S0-->>K: outbox-relay (Kafka transaction): TransferRequested
    K->>F: TransferRequested
    F->>K: TransferDecision (approved or rejected)
    K->>W: TransferDecision
    alt same shard
        W->>S0: tx: lock both rows, debit + credit, COMPLETED
    else different shards
        W->>S0: tx: debit, DEBITED, outbox CreditRequested
        K->>CW: CreditRequested
        CW->>S1: tx: credit (or refuse), outbox CreditResult
        K->>W: CreditResult
        W->>S0: tx: COMPLETED, or refund and COMPENSATED
    end
```

## How each course topic is implemented

### Foundations (reliability, scalability, maintainability)
* Reliability: no single broker, replica, primary or worker failure loses data or money. Every write path is idempotent, so retries are always safe. A reconciliation job (`scripts/check_invariants.py`) proves the ledger balances across shards.
* Scalability: the API and all workers are stateless and can be scaled (`docker compose up --scale saga-worker=3`). Data scales by adding shards, events by adding partitions and consumers. Load test: `make load`.
* Maintainability and operability: one code base and one Docker image, configuration only through environment variables, each service has one job, schemas are versioned files. Every service exports Prometheus metrics; Grafana shows request rate and latency percentiles, saga steps, consumer lag, outbox backlog, relay leadership, paused partitions, DLQ and sweeper activity. Every log line carries a correlation id that follows a request through all services (`docker compose logs | grep <id>`).

### Data models and query languages
* Relational model in Postgres (`db/postgres/shard_schema.sql`): accounts, transfers and an append-only double-entry journal (`ledger_entries`). Constraints encode business rules: `CHECK (balance >= 0)`, a unique key per journal leg, a trigger that forbids UPDATE and DELETE on the journal.
* Column-oriented analytical model in ClickHouse (`db/clickhouse/init.sql`), queried with ClickHouse SQL (`argMax`, `sumIf`, `FINAL`).
* Key-value model in Redis for the fraud state: sorted sets for sliding windows, hashes for daily totals, strings with TTL for memoized decisions.
* Event model: immutable facts in Kafka (`TransferRequested`, `LedgerEntryRecorded`, ...).

### Storage and retrieval
* B-tree indexes chosen for the real queries: `(account_id, id DESC)` for statements, `(from_account, created_at DESC)` for transfer history. Statements use keyset pagination instead of OFFSET.
* Partial indexes: `outbox (id) WHERE published_at IS NULL` stays tiny however many events were published; `transfers (updated_at) WHERE status IN (...)` finds stuck sagas.
* `make explain` proves it with `EXPLAIN (ANALYZE, BUFFERS)` on 400 000 journal rows (inside a transaction that is rolled back). A measured run: keyset page 0.2 ms and 26 buffers, the same page with OFFSET 17 ms and 5 515 buffers, the keyset query with indexes disabled 30 ms with a parallel sequential scan and sort, and the outbox relay query hits the 16 kB partial index instead of a 4 MB full index.
* Postgres is row oriented with a write-ahead log (good for OLTP point reads and updates). ClickHouse MergeTree writes sorted immutable parts and merges them in the background, similar to an LSM tree, and stores columns separately (good for scans and aggregations). The analytics worker inserts in batches because column stores prefer few large writes.

### Encoding and data formats
* REST API: JSON. Money is sent as a decimal string and stored as BIGINT minor units, never as float.
* Outbox: JSONB in Postgres.
* Kafka: Avro binary with the Confluent wire format (magic byte, 4-byte schema id, body). Schemas are in `schemas/avro`. Message keys are account ids (UTF-8), metadata travels in Kafka headers (correlation id, source shard, DLQ error details).
* Schema evolution: the registry enforces BACKWARD compatibility. `make encoding` shows that Avro is about 57% smaller than JSON, that a new optional field with a default is readable in both directions, and that the registry rejects a field without a default. Enums have a default symbol so old readers survive new statuses.

### Replication
* Postgres: single-leader physical streaming replication per shard, asynchronous by default, with a replication slot so a replica that was down can catch up. Bootstrap with `pg_basebackup` in `db/postgres/replica/entrypoint.sh`.
* Failover: `./scripts/chaos.sh primary-failover` stops a primary and promotes its replica with `pg_promote()`. The services need no restart: each shard DSN lists both servers with `target_session_attrs=read-write`, so libpq finds whichever server is the primary now. During the outage writes return HTTP 503 (safe to retry with the same Idempotency-Key) and reads keep working. The scenario also explains split brain and why real systems add fencing (Patroni with etcd).
* Read routing: `consistency=strong` reads the primary (read-your-writes), `consistency=eventual` reads the replica (`target_session_attrs=prefer-standby`) and reports in `served_by` which server answered. `GET /admin/replication` shows lag in bytes and seconds.
* Synchronous replication can be switched on for a shard (`./scripts/chaos.sh sync-replication-on`) to show the trade-off: no data loss on failover, but writes block when the replica is down.
* Kafka: every partition has 3 replicas, producers use `acks=all` with `min.insync.replicas=2`, so a confirmed event survives the loss of any one broker.

### Partitioning
* Accounts are hash partitioned: `crc32(account_id) mod 16` gives a logical partition, a map assigns logical partitions to shards (`src/ledgerflow/sharding.py`). Adding a shard means moving a few whole logical partitions and changing the map (`map_string()`), not rehashing every key; a unit test proves only the moved partitions change shard.
* Everything that belongs to one account lives on the same shard, so single-account operations are local ACID transactions.
* A transfer lookup by id alone is a scatter-gather query over all shards in parallel, because transfers are partitioned by sender.
* Kafka topics have 6 partitions and use the account id as the message key (murmur2, like the Java client), so all events of one account are ordered and handled by one consumer at a time.

### Transactions
* Each money movement is one ACID transaction on one shard, using READ COMMITTED with `SELECT ... FOR UPDATE` row locks. Two accounts are locked in id order so opposite transfers cannot deadlock; deadlock and serialization errors are retried anyway.
* Optimistic concurrency for profile changes: `PATCH /accounts/{id}` requires `If-Match: <version>` and returns 412 on a concurrent change, so no lost update.
* Idempotency keys: a POST retried with the same key returns the stored response; concurrent duplicates block on the primary key and then read the stored result.
* Transactional outbox: the state change and its event are committed together, which removes the dual-write problem. The relay publishes each batch in one Kafka transaction and consumers read with `isolation.level=read_committed`.
* Cross-shard transfers use a saga instead of two-phase commit, with a compensating transaction (refund) when the credit is refused.
* Saga recovery: a sweeper re-publishes steps that made no progress for 30 s (lost message, service down). A transfer that was never reviewed times out as FAILED after 10 attempts, which is safe because nothing was debited. A DEBITED transfer is never refunded blindly: the credit is retried, and the destination recognises an already applied credit by its business key and only answers again.

### Distributed systems fundamentals
* Partial failures are expected: every network call can time out, every message can arrive twice. Consumers commit offsets only after their database transaction committed (at-least-once) and deduplicate with an inbox table (`processed_events`), which gives an exactly-once effect. A commit that fails during a rebalance is ignored for the same reason.
* Transient failures (database or Redis down) pause only the affected partition and rewind it to the failed message, with exponential backoff. The consumer keeps polling, so it stays in its group and other partitions keep flowing. Poison messages go to a dead letter topic after three attempts; `scripts/dlq_replay.py` sends them back after a fix.
* Zombie processes: a relay leader that lost its lock is fenced by Kafka (producer epoch), so it cannot publish out of order.
* The fraud service uses event time from the message, not wall-clock time, so a replay gives the same decision.
* `scripts/chaos.sh` contains ready-made failure scenarios: primary failover, broker down, two brokers down, replica down, paused replica, synchronous replication, killed workers, stuck saga, poison message, relay failover, scaling consumer groups, request tracing.

### Consistency and consensus
* Strong consistency inside a shard (single leader, ACID). Eventual consistency between the ledger, the replicas and the analytics model, with the guarantee visible in every read (`served_by`).
* Kafka uses KRaft: the three nodes run a Raft quorum that elects the controller and stores cluster metadata; partition leaders are chosen from the in-sync replica set.
* Leader election for the outbox relay uses `pg_try_advisory_lock` (exactly one session can hold it). Fencing tokens come from Kafka's transactional producer epoch: a new leader's `init_transactions()` invalidates the old producer.
* Invariants are checked continuously: `CHECK (balance >= 0)`, one credit leg per transfer (unique constraint), and the global reconciliation `sum of balances + money in flight == deposits - withdrawals`.

### Event-driven architecture
* Services never call each other synchronously; they react to events. The fraud service, both saga roles and the analytics worker can be stopped independently and catch up from their committed offsets.
* The saga is a choreography between four consumers in separate consumer groups: fraud-service, saga-worker (sender side), credit-worker (receiver side) and analytics-worker.
* Patterns used: transactional outbox, inbox (idempotent consumer), saga with compensation, CQRS read model, dead letter queue with replay, consumer groups with cooperative rebalancing, correlation ids in message headers.

## API overview

| Method | Path | Notes |
|---|---|---|
| POST | /accounts | `{"owner_name", "currency"}`, returns placement (shard and logical partition) |
| GET | /accounts/{id}?consistency=strong\|eventual | returns `served_by` and an ETag with the version |
| PATCH | /accounts/{id} | requires `If-Match`, changes owner name or status (ACTIVE, FROZEN, CLOSED) |
| POST | /accounts/{id}/deposits, /withdrawals | requires `Idempotency-Key` |
| GET | /accounts/{id}/statement?limit&before_id&consistency | keyset pagination, replica by default |
| POST | /transfers | requires `Idempotency-Key`, returns 202 |
| GET | /transfers/{id} | scatter-gather over all shards |
| GET | /admin/topology, /admin/replication, /admin/stuck-transfers | operations view |
| GET | /metrics | Prometheus metrics |
| GET | :8001/analytics/overview, /volume, /top-accounts, /accounts/{id}/daily | ClickHouse |

Every response carries `X-Correlation-ID` (send `X-Request-ID` to choose it). A shard that is down answers 503 with `Retry-After`.

## Tests

```bash
pip install -r requirements-dev.txt
make test         # unit tests: sharding, fraud rules, Avro evolution
make kafka-test   # Kafka layer on librdkafka's in-process mock cluster (no Docker)
make it           # everything, incl. integration tests against the Postgres shards and Redis
```

39 tests:
* Unit: sharding balance and rebalancing, money, fraud rules, Avro size and evolution, enum defaults.
* Kafka layer (real Kafka protocol on a 3-broker mock cluster): Avro round trip with per-key order and correlation header, DLQ for undecodable and failing messages, partition pause and resume with order kept, batch rewind with exact commits, transactional publishing with read_committed, stepping down when fenced.
* Integration (real shards with replicas): same-shard and cross-shard transfers, redelivery of every message, compensation, fraud rejection, balance re-check at execution, concurrent deposits and withdrawals, concurrent duplicate idempotency keys, opposite transfers without deadlocks, optimistic locking, append-only journal, replica reads and fallback, relay leader failover, sweeper recovery of lost messages, review timeout, correlation ids, the HTTP API.

The full pipeline (API, relay, fraud-service, saga-worker, credit-worker as real processes, a Kafka protocol mock cluster, an HTTP schema registry, Postgres shards with replicas, Redis) was also run under load with failures injected: a shard primary stopped for 8 s, a saga worker killed with SIGKILL, the fraud service restarted, the relay leader killed. Result: 2000 of 2000 transfers completed, 128 client retries absorbed by idempotency keys, ledger consistent.

## Repository layout

```
db/postgres/shard_schema.sql         schema of every shard
db/postgres/primary, replica         replication bootstrap
db/clickhouse/init.sql               analytics schema
infra/kafka/create-topics.sh         topics, partitions, replication factor
infra/prometheus, infra/grafana      metrics scraping and dashboard
schemas/avro/                        event schemas (+ evolution examples)
src/ledgerflow/sharding.py           partition router
src/ledgerflow/db.py                 shard pools, read routing, retries
src/ledgerflow/messaging.py          Kafka producers and consumer: transactions, pause/resume, DLQ
src/ledgerflow/observability.py      correlation ids and metrics
src/ledgerflow/ledger/service.py     business logic, saga steps, sweeper
src/ledgerflow/ledger/api.py         HTTP API
src/ledgerflow/ledger/outbox_relay.py
src/ledgerflow/ledger/saga_worker.py saga-worker and credit-worker roles
src/ledgerflow/fraud/                fraud rules and worker
src/ledgerflow/analytics/            ClickHouse worker and API
scripts/                             demo, load test, reconciliation, EXPLAIN, encoding, DLQ replay, chaos
docs/                                architecture diagram
```

## Known limitations

* Promotion of a replica is manual (one command). Automatic failover needs a consensus store to avoid split brain; in production that is Patroni with etcd.
* Moving a logical partition to a new shard is a manual procedure (copy the data, switch the map).
* Authentication and authorization are out of scope.
* Everything runs on one machine, so replicas share hardware with their primaries; the failure scenarios simulate node loss by stopping containers.
# final_highload
