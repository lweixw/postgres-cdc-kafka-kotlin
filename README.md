# postgres-cdc-kafka-kotlin

Transactional outbox for Postgres → Kafka, in Kotlin, using only `pgjdbc` and `kafka-clients`.

- **Write side**: the service emits events into the WAL in its own transaction with
  `pg_logical_emit_message(true, prefix, envelope)`. No outbox table: nothing to vacuum or clean up.
  The event is streamed only if the transaction commits.
- **Publish side**: one logical replication slot (`pgoutput`) per outbox, read by one active
  publisher that forwards events to Kafka (idempotent producer, `acks=all`), similar to
  DynamoDB Streams. Run it as the dedicated `publisher-worker` (2 replicas, recommended) or embedded
  in every service instance. Postgres lets only one connection stream a slot, so the others stand by
  and take over when the active one goes away. `OutboxPublisher.isActive` shows which one holds it.

Diagrams: `docs/diagrams/outbox-architecture.html` (components) and `docs/diagrams/outbox-sequence.html`
(subscribe → write → publish/confirm → idle → failure/replay → partition), and `docs/diagrams/failover-sequence.html`
(primary failover to a promoted standby). Sources are the `*.json` files next to them.

Operations (multi-instance behaviour, takeover times, WAL growth, alarms, runbooks): [`docs/operations.md`](docs/operations.md).
Several outboxes in one database and publisher deployment patterns: [`docs/multi-outbox.md`](docs/multi-outbox.md).

Requires PostgreSQL 17+ (failover slots; tested on 17, 18 and 19) and Java 21+.

## Usage

Runnable example: `examples/` (`docker compose up -d`, then `OUTBOX_CREATE_SLOT=true ./gradlew :examples:run`
the first time, and `./gradlew :examples:runConsumer`).

```kotlin
val config = OutboxConfig(
    prefix = "orders",
    publication = "orders_outbox",
    slot = "orders_outbox",
    allowedTopics = setOf("orders"), // must exist in Kafka; the publisher refuses to start otherwise
)

// Once, on the first deployment, before the first event is written (or use infra/sql/bootstrap.sql).
// Events emitted before the slot exists are never streamed. Later starts must not pass createSlot:
// a missing slot then means events were lost, and ensure() fails instead of hiding it.
dataSource.connection.use { OutboxSetup(config).ensure(it, createSlot = true) }

// Write side: inside your business transaction
val writer = OutboxWriter(config)
connection.autoCommit = false
// ... business writes ...
writer.write(connection, OutboxEvent(topic = "orders", key = orderId.toByteArray(), payload = json))
connection.commit()

// Exposed
transaction {
    // ... Exposed DSL/DAO writes ...
    writer.write(connection.connection as java.sql.Connection, event)
}

// Publish side, embedded mode (recommended instead: run publisher-worker, see docs/operations.md):
// start in every instance, close on shutdown
val publisher = OutboxPublisher(
    jdbcUrl = "jdbc:postgresql://host:5432/db?sslmode=verify-full&sslrootcert=/path/global-bundle.pem",
    pgProperties = Properties().apply { put("user", "outbox_publisher"); put("password", "...") },
    kafkaProperties = Properties().apply { put("bootstrap.servers", "...") },
    config = config,
)
publisher.start()
```

Kafka record: topic = `event.topic`, key = `event.key`, value = `event.payload`, headers =
`event.headers` plus `outbox-id` (the event UUID).

## Guarantees

- **At-least-once.** A transaction's end LSN is confirmed to the slot only after Kafka
  acknowledged every event of that transaction and of all earlier ones. A crash, Kafka failure or
  failover replays from the last confirmed position, and Postgres itself persists slot positions
  only at checkpoint. **Consumers must de-duplicate on `outbox-id`.** Exactly-once across Postgres
  and Kafka is not possible here.
- **Poison events are skipped, not retried**, so one bad event cannot stall the outbox. Each is logged at
  ERROR (with its event id when it can be decoded):
  - an undecodable, non-transactional or oversized (`maxEventBytes`) message with the outbox prefix;
  - a topic outside `allowedTopics`;
  - a record Kafka rejects on its own: too large, invalid topic, topic not authorized;
  - a topic that does not exist (or the publisher may not access). A send timeout is ambiguous, and Kafka
    treats an unknown topic as retriable (broker metadata can be briefly stale), so the publisher asks the
    cluster (`describeTopics`) and keeps replaying, with a WARN, until brokers have reported the topic
    unknown continuously for `missingTopicConfirmation` (default 5 minutes, Kafka's
    `metadata.max.age.ms`). Only then are its events skipped. A really missing topic therefore stalls the
    outbox for that window. After that, further events for the topic are skipped without a send, and the
    cluster is asked again every 5s, so events flow again within seconds of the topic being created.

  An outage (broker unreachable, timeouts on existing topics) and other broker errors halt and replay
  instead. A user-set `max.request.size` lower than your events makes the publisher skip them, so keep
  `maxEventBytes` below it.
- **The publisher refuses to start** when a topic listed by exact name in `allowedTopics` does not
  exist. If Kafka is unreachable it starts anyway (a service can boot during a Kafka outage) and checks
  the topics before streaming.
- **Order:** events are sent in commit order, and per key that order holds in Kafka. After a replay,
  a consumer can see a duplicate of an older event after a newer one. De-duplication handles that.
- **Idle slots advance:** when nothing is in flight, the publisher confirms the server's keepalive
  position. Without this the slot would pin WAL forever when only non-outbox tables change.

## Configuring the slot

| `OutboxConfig` | Default | Meaning |
|---|---|---|
| `prefix` | `outbox` | `pg_logical_emit_message` prefix; other prefixes are ignored |
| `publication` | `outbox_pub` | required by `pgoutput`; stays empty (messages don't depend on tables) |
| `slot` | `outbox_slot` | one slot per outbox = one active publisher |
| `maxEventBytes` | `1000000` | largest encoded event `OutboxWriter` accepts; keep below Kafka's `max.request.size` / `max.message.bytes` |
| `allowedTopics` | empty (all) | topics or `prefix*` this outbox may publish to; the writer rejects others, the publisher skips them. **Set it**: any DB role can emit outbox messages |

The slot is always created with `failover => true` (PG17+) so it syncs to standbys.

`OutboxEvent` also rejects topic names Kafka would refuse and the reserved `outbox-id` header at write
time, so the business transaction fails instead of the publisher skipping the event later.

If a DBA or Terraform owns the objects, skip `ensure()` and run:

```sql
CREATE PUBLICATION orders_outbox;
SELECT pg_create_logical_replication_slot('orders_outbox', 'pgoutput', false, false, true);
```

The publisher runs `verify()` on every connect: `wal_level`, publication exists, slot exists, uses
pgoutput, is not invalidated, and was created with failover.

Publisher tuning: `statusInterval` (default 10s) must stay below the server's `wal_sender_timeout`.
`retryDelay` (default 5s) is how often a standby retries the slot. Unless you set them, the publisher uses
producer `max.block.ms=10000` (a blocked `send()` stalls the replication loop) and pgjdbc
`loginTimeout=10` / `socketTimeout` (so a dead network fails instead of hanging). While it checks
whether a topic is missing, the publisher does not serve Postgres for up to `max.block.ms` plus the admin
lookup timeout (10s + 10s by default), so keep `wal_sender_timeout` well above that.

Use `sslmode=verify-full` with the RDS CA bundle
(`https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem`): `sslmode=require` encrypts but
does not authenticate the server.

## AWS RDS for PostgreSQL

Examples: `infra/terraform/main.tf`, `infra/cloudformation/rds-outbox.yaml`, `infra/sql/bootstrap.sql`.

Parameter group (primary):

| Parameter | Value | Notes |
|---|---|---|
| `rds.logical_replication` | `1` | static, needs a reboot; sets `wal_level = logical` |
| `max_replication_slots`, `max_wal_senders` | RDS defaults (20, 35) | fit about 10 outboxes with 2 publisher instances each, worst case included; for more, raise `max_wal_senders` (cheap, one reboot). With embedded publishers every pod counts. See [operations.md](docs/operations.md#slots-and-wal-senders) |
| `max_slot_wal_keep_size` | peak WAL rate × outage to survive (MB) | RDS default is no cap. Caps WAL a stuck slot can pin; past it the slot is **invalidated and events are lost**, so alert well before. See [Sizing](docs/operations.md#sizing) |
| `synchronized_standby_slots` | physical slot of the replica you'd promote | only with read-replica promotion, see below |

Roles:

```sql
-- publisher: needs replication to stream/create the slot
CREATE ROLE outbox_publisher LOGIN;
GRANT rds_replication TO outbox_publisher;
\password outbox_publisher   -- psql: sends a SCRAM verifier, never the cleartext
-- application role: no extra privilege needed for pg_logical_emit_message (covered by a test)
```

**Security:** any role that can connect to the database can call `pg_logical_emit_message`, so any
of them can publish through the outbox to any topic the publisher's Kafka principal can write. The
publisher credentials (`rds_replication`) can decode every row change in the database. See
[docs/operations.md#security](docs/operations.md#security).

High availability:

- **Multi-AZ DB instance** (classic standby): AWS documentation doesn't say whether logical slots
  survive a Multi-AZ failover. In our test on RDS for PostgreSQL 18.3 the slot survived 5 forced
  failovers with no lost events; publishing resumed ~30 s after each failover started.
- **Multi-AZ DB cluster**: RDS copies logical slots from the writer to the readers (14.8+/15.3+).
  Tested on 18.3: the slot survived 3 failovers with no lost events.
- **Read-replica promotion (PG17)**: on the replica set `sync_replication_slots = 1`,
  `hot_standby_feedback = 1` and `rds.logical_slot_sync_dbname = <db>`. On the primary set
  `synchronized_standby_slots`. The slot must be created with `failover = true` (always, here).
  Tested on 18.3: the synced slot replayed the backlog after promotion with no lost events.

[`infra/aws-validation`](infra/aws-validation/README.md) is the harness behind these results, with the
numbers. Re-run it on your engine version before relying on them.

AWS's logical-replication page lists `test_decoding` and `wal2json` as plugins. `pgoutput` is the
built-in plugin behind native publications, which RDS supports. `ensure()`/`verify()` fail fast if it
isn't available.

## Operations

See [`docs/operations.md`](docs/operations.md): deployment modes and `publisher-worker`, takeover
times, WAL growth when publishers are down, CloudWatch alarms (`infra/terraform/alarms.tf`), runbooks.

## Build & test

```
./gradlew test               # Testcontainers: postgres:17 + apache/kafka:4.4.0, needs Docker
./gradlew testPg18 testPg19   # same suite against postgres:18 and postgres:19
./gradlew :examples:e2eTest  # docker-compose stack; left running so the event can be inspected
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders.events --from-beginning --formatter-property print.key=true \
  --formatter-property print.headers=true --timeout-ms 5000
docker compose down          # tear down
```

## License

Copyright 2026 lweixw. Licensed under the [Apache License, Version 2.0](LICENSE).
