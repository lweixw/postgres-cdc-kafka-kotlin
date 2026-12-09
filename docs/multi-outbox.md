# Several outboxes and publisher patterns

How to run more than one outbox against one database, and the ways to deploy publishers.

Diagram: [`diagrams/multi-outbox-architecture.html`](diagrams/multi-outbox-architecture.html)
(source `multi-outbox.architecture.json`).

## How the pieces relate

An outbox is one `OutboxConfig`. Writer and publisher must use the same one.

| Field | Role | Shared between outboxes? |
|---|---|---|
| `prefix` | Exact tag on every message (`pg_logical_emit_message(true, prefix, ...)`). The publisher keeps only messages whose tag **equals** its prefix: `orders` does not match `orders2`. | **No** |
| `slot` | Logical replication slot: the stream and its confirmed position. One slot = one active publisher. | **No** |
| `publication` | Required by `pgoutput` when streaming (`publication_names`), but logical messages ignore it, so it stays empty. | Yes, may be shared |
| `allowedTopics` | Topics the outbox may publish to. The writer rejects others and the publisher skips them. | Should differ per outbox |

What happens in Postgres:
- Every logical message goes to **every** slot; `pgoutput` does not filter messages by publication.
- Each publisher reads its own slot and drops messages with another prefix (`PgOutputDecoder`), without
  copying their content.
- So outboxes are separated by **prefix + slot**, not by publication.

The slot is created with the `pgoutput` output plugin: the built-in plugin that turns WAL into the
documented binary stream (Begin, Message, Commit, ...) the publisher parses. The plugin is fixed per slot.

```sql
SELECT pg_create_logical_replication_slot(
  'orders_outbox',  -- slot name
  'pgoutput',       -- output plugin: format of the stream
  false,            -- temporary: no, survives disconnects and restarts
  false,            -- twophase: no PREPARE TRANSACTION decoding
  true              -- failover: synced to standbys (PG17)
);
```

## When to use several outboxes

- Several services share one database.
- One service wants independent streams, for throughput or isolation: a stall in one outbox (Kafka
  outage on its topic, a missing topic during `missingTopicConfirmation`) does not block the others.
- Ordering only holds **within** an outbox.

If none of that applies, prefer **one outbox with several topics** in `allowedTopics`: one slot, one
publisher, one decode of the WAL.

## Setup: `orders` and `payments` in one database

Runnable version: [`examples/.../MultiOutboxDemo.kt`](../examples/src/main/kotlin/example/MultiOutboxDemo.kt).

### 1. Configs

```kotlin
val ordersOutbox = OutboxConfig(
    prefix = "orders", publication = "outbox_pub", slot = "orders_outbox",
    allowedTopics = setOf("orders.events"),
)
val paymentsOutbox = OutboxConfig(
    prefix = "payments", publication = "outbox_pub", slot = "payments_outbox",
    allowedTopics = setOf("payments.events"),
)
```

### 2. Provision once, before the first event (master user)

```sql
CREATE PUBLICATION outbox_pub;
SELECT pg_create_logical_replication_slot('orders_outbox',   'pgoutput', false, false, true);
SELECT pg_create_logical_replication_slot('payments_outbox', 'pgoutput', false, false, true);
```

Or run the worker's first deployment with `OUTBOX_CREATE_SLOT=true`. Create the Kafka topics
`orders.events` and `payments.events` too: the publisher refuses to start if an exact allowed topic is missing.

### 3. Write

Each writer uses its own config. Both events can be part of one transaction:

```kotlin
db.connection.use { conn ->
    conn.autoCommit = false
    OutboxWriter(ordersOutbox).write(conn, OutboxEvent("orders.events", key, orderPlaced))
    OutboxWriter(paymentsOutbox).write(conn, OutboxEvent("payments.events", key, paymentRequested))
    conn.commit()  // both or neither; published by different slots, ordered per outbox only
}
```

### 4. Publish

Pick a pattern below. With the multi-outbox worker:

```
OUTBOX_NAMES=orders,payments
OUTBOX_ORDERS_ALLOWED_TOPICS=orders.events
OUTBOX_PAYMENTS_ALLOWED_TOPICS=payments.events
# per outbox, optional: OUTBOX_<NAME>_PREFIX (default: name), OUTBOX_<NAME>_SLOT (default: <name>_outbox)
# optional: OUTBOX_PUBLICATION (default: outbox_pub), one publication for all outboxes
DB_URL=... DB_USER=outbox_publisher DB_PASSWORD=... KAFKA_BOOTSTRAP_SERVERS=...
```

Without `OUTBOX_NAMES` the worker serves one outbox from `OUTBOX_PREFIX`, `OUTBOX_PUBLICATION`,
`OUTBOX_SLOT` and `OUTBOX_ALLOWED_TOPICS`, as before. The worker refuses to start if two outboxes share a
slot or a prefix, or if `OUTBOX_PREFIX`, `OUTBOX_SLOT` or `OUTBOX_ALLOWED_TOPICS` is set together with
`OUTBOX_NAMES` (they would be ignored: move them to `OUTBOX_<NAME>_*`). It also refuses a
`OUTBOX_*_PREFIX`/`_SLOT`/`_ALLOWED_TOPICS`/`_PUBLICATION` variable for a name not in `OUTBOX_NAMES`, so a typo cannot
silently drop an allow-list.

## Publisher patterns

Every `OutboxPublisher` is independent: its own thread, slot, replication and lease connections, Kafka
producer and admin client. Leader election is per slot. So the patterns below only differ in what shares
a process.

| Pattern | How | Good for | Watch out |
|---|---|---|---|
| **One worker, several outboxes** | `publisher-worker` with `OUTBOX_NAMES`, 2 replicas | A handful of low-to-medium-volume outboxes owned by one team; fewer deployments | A crash, OOM or long GC pause of the active replica pauses **all** its outboxes until the other replica takes over (about 5s graceful, about `wal_sender_timeout` on host death). A missing topic or slot in any one outbox stops the whole worker at startup. The active slots may end up split across replicas at random. |
| **One deployment per outbox** | one `publisher-worker` deployment per outbox, 2 replicas each | High-volume or critical outboxes; separate owners or credentials | More deployments to run and monitor. |
| **Embedded** | every service instance calls `OutboxPublisher.start()` | Small services; no extra deployment | Publishing stops when all service instances are down, and service pods hold replication credentials (see Security in [operations.md](operations.md)). |
| **One outbox, many topics** | one `OutboxConfig` with several `allowedTopics` | One service, no need for ordering or stall isolation between topics | One slow or missing topic stalls the other topics during the confirmation window. |

In code, several publishers in one process are just a list:

```kotlin
val publishers = listOf(ordersOutbox, paymentsOutbox).map { config ->
    OutboxPublisher(jdbcUrl, pgProperties, kafkaProperties, config)
}
// Register the hook first, so publishers already started are closed if a later start() throws.
Runtime.getRuntime().addShutdownHook(Thread { publishers.forEach { it.close() } })
publishers.forEach { it.start() }
```

## Mistakes to avoid

- **Two outboxes, one slot:** only one publisher can stream it. The other outbox's events are never
  published, and the slot is confirmed past them: lost.
- **Two outboxes, one prefix:** both publishers send both outboxes' events. That means duplicates, or
  ERROR skips when `allowedTopics` differ.
- **Treating outboxes as a security boundary:** they are not. Any role allowed to run
  `pg_logical_emit_message` (EXECUTE is granted to PUBLIC by default) can emit with any prefix, so one
  service's role can inject events into another outbox's allowed topics. If services do not trust each
  other, use separate databases (on RDS, EXECUTE cannot be revoked from PUBLIC; see Security in
  [operations.md](operations.md)).
- **Writer and publisher prefixes differ:** the events are ignored and the slot moves past them: lost.
  Take both from one shared constant or variable.

## Costs per extra outbox

- **Decoding:** Postgres decodes the WAL once per slot, and every slot receives every logical message.
  Bytes for other outboxes still cross the network, even though the publisher skips them cheaply.
- **WAL retention:** each slot holds its own WAL. The `OldestReplicationSlotLag` alarm reports the worst
  slot, so it covers all of them (see [operations.md](operations.md)).
- **Connections:** one slot and, in steady state, one WAL sender per outbox; standby retries and
  takeovers briefly add more. RDS's defaults (20 slots, 35 senders) fit about 10 outboxes with 2 publisher
  instances each, worst case included. For more, raise `max_wal_senders` (cheap, one reboot); see
  [operations.md](operations.md#slots-and-wal-senders).

A handful of outboxes is fine. For dozens on a busy database, prefer fewer outboxes with more topics.
