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
(subscribe → write → publish/confirm → idle → failure/replay → partition). Sources are the `*.json` files next to them.

Operations (multi-instance behaviour, takeover times, WAL growth, alarms, runbooks): [`docs/operations.md`](docs/operations.md).

Requires PostgreSQL 17+ (failover slots) and Java 21+.

## Usage

Runnable example: `examples/` (`docker compose up -d`, then `./gradlew :examples:run` and `./gradlew :examples:runConsumer`).

```kotlin
val config = OutboxConfig(prefix = "orders", publication = "orders_outbox", slot = "orders_outbox")

// Once, before the first event is written (startup, migration or DBA).
// Events emitted before the slot exists are never streamed.
dataSource.connection.use { OutboxSetup(config).ensure(it) }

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

// Publish side: start in every instance, close on shutdown
val publisher = OutboxPublisher(
    jdbcUrl = "jdbc:postgresql://host:5432/db?sslmode=require",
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
| `slotFailover` | `true` | create slot with `failover => true` so it syncs to standbys |

If a DBA or Terraform owns the objects, skip `ensure()` and run:

```sql
CREATE PUBLICATION orders_outbox;
SELECT pg_create_logical_replication_slot('orders_outbox', 'pgoutput', false, false, true);
```

The publisher runs `verify()` on every connect: `wal_level`, publication exists, slot exists, uses
pgoutput, is not invalidated, and its failover flag matches.

Publisher tuning: `statusInterval` (default 10s) must stay below the server's `wal_sender_timeout`.
`retryDelay` (default 5s) is how often a standby retries the slot.

## AWS RDS for PostgreSQL

Examples: `infra/terraform/main.tf`, `infra/cloudformation/rds-outbox.yaml`, `infra/sql/bootstrap.sql`.

Parameter group (primary):

| Parameter | Value | Notes |
|---|---|---|
| `rds.logical_replication` | `1` | static, needs a reboot; sets `wal_level = logical` |
| `max_replication_slots`, `max_wal_senders` | ≥ slots + replicas + headroom | |
| `max_slot_wal_keep_size` | e.g. `51200` (MB) | caps WAL a stuck slot can pin. If exceeded the slot is **invalidated and events are lost**, so alert well before |
| `synchronized_standby_slots` | physical slot of the replica you'd promote | only with read-replica promotion, see below |

Roles:

```sql
-- publisher: needs replication to stream/create the slot
CREATE ROLE outbox_publisher LOGIN PASSWORD '...';
GRANT rds_replication TO outbox_publisher;
-- application role: no extra privilege needed for pg_logical_emit_message (covered by a test)
```

High availability:

- **Multi-AZ DB instance** (classic standby): AWS documentation doesn't say whether logical slots
  survive a Multi-AZ failover. **Verify this with a reboot-with-failover test before relying on it.**
- **Multi-AZ DB cluster**: RDS copies logical slots from the writer to the readers (14.8+/15.3+).
- **Read-replica promotion (PG17)**: on the replica set `sync_replication_slots = 1`,
  `hot_standby_feedback = 1` and `rds.logical_slot_sync_dbname = <db>`. On the primary set
  `synchronized_standby_slots`. The slot must be created with `failover = true` (the default here).

AWS's logical-replication page lists `test_decoding` and `wal2json` as plugins. `pgoutput` is the
built-in plugin behind native publications, which RDS supports. `ensure()`/`verify()` fail fast if it
isn't available.

## Operations

See [`docs/operations.md`](docs/operations.md): deployment modes and `publisher-worker`, takeover
times, WAL growth when publishers are down, CloudWatch alarms (`infra/terraform/alarms.tf`), runbooks.

## Build & test

```
./gradlew test               # Testcontainers: postgres:17 + apache/kafka:4.4.0, needs Docker
./gradlew :examples:e2eTest  # docker-compose stack; left running so the event can be inspected
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders.events --from-beginning --formatter-property print.key=true \
  --formatter-property print.headers=true --timeout-ms 5000
docker compose down          # tear down
```
