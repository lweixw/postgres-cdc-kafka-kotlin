# Operations

How the publisher behaves with many instances, what happens when publishers are down, how to
monitor it, and what to do when it goes wrong.

## Deployment modes

| Mode | How | When |
|---|---|---|
| **Dedicated worker** (recommended) | Run `publisher-worker` with 2 replicas; the service only writes (`OutboxWriter`) and does not start a publisher | Default. Publishing continues during app outages, bad deploys and scale-to-zero, so WAL keeps draining |
| Embedded | Every service instance calls `OutboxPublisher.start()` | Small services where an extra deployment is not worth it |

Both modes use the same slot, so you can switch between them without migrating anything. Never run
both modes against the same slot by accident: it is harmless (only one streams) but confusing.

### publisher-worker

```
./gradlew :publisher-worker:installDist
docker build -t publisher-worker publisher-worker/
```

| Env | Example |
|---|---|
| `DB_URL` | `jdbc:postgresql://host:5432/orders?sslmode=require` |
| `DB_USER`, `DB_PASSWORD` | role granted `rds_replication` |
| `OUTBOX_PREFIX`, `OUTBOX_PUBLICATION`, `OUTBOX_SLOT` | must match the service's `OutboxConfig` |
| `KAFKA_BOOTSTRAP_SERVERS` | required |
| any other `KAFKA_*` | becomes a producer property: `KAFKA_SECURITY_PROTOCOL=SSL` → `security.protocol=SSL` |

On start the worker runs `OutboxSetup.ensure()` (creates publication and slot if missing), so it can be
deployed before the service. It logs `Now ACTIVE` / `Now STANDBY` on every change. SIGTERM flushes Kafka,
confirms, and releases the slot, so the standby takes over within `retryDelay`.

## Many instances: one active, the rest standby

- Postgres lets one connection stream a slot. The first publisher to connect wins; the others get SQLState
  `55006` and retry every `retryDelay` (5s).
- `OutboxPublisher.isActive` tells whether this instance holds the slot. It is backed by a **lease check**:
  every `statusInterval` the publisher checks, over a separate connection with a socket timeout, that
  `pg_replication_slots.active_pid` is its own backend. If the check fails or another pid holds the slot,
  the publisher drops the session and goes back to standby.
- Why the lease check exists: with a half-open connection (host death, network partition) the client
  never notices on its own. Reads are non-blocking and status writes succeed into the dead socket.
  Without it a partitioned instance would claim to be active for minutes.

### Takeover times

| Active instance stops by | Slot released | Takeover |
|---|---|---|
| Graceful shutdown (`close()`, SIGTERM) | immediately | ≤ `retryDelay` (5s) |
| Process crash (OS closes the socket) | immediately (FIN/RST) | ≤ `retryDelay` |
| Host death / network partition | after `wal_sender_timeout` (PG default 60s; check your parameter group) | ≤ `wal_sender_timeout` + `retryDelay` |

The partition case is covered by a test (`BlackholeProxy`). With `wal_sender_timeout=10s` takeover was
measured at 9.9s.

Requirements:
- Give the shutdown hook time to run. The Kubernetes or ECS stop timeout must exceed Kafka flush time
  plus a few seconds.
- The lib sets pgjdbc `loginTimeout=10` unless you set it. pgjdbc's default is to wait forever for the
  login handshake, which over a half-open network would hang the publisher thread and `close()`.

### No split-brain, but duplicates

Only the connection that holds the slot can confirm positions, so a zombie can never move the slot.
The worst case is duplicates: a dying instance's in-flight sends may land while the new active instance
replays the same events. Briefly, duplicates may even appear out of order per key. Consumers must
de-duplicate on the `outbox-id` header.

### Capacity

- **Throughput does not grow with instance count.** One slot means one active publisher. To scale, split
  into several outboxes (different `prefix` and `slot`). Ordering then only holds within each outbox.
  Each extra slot costs extra:
  - Postgres decodes the WAL separately for every slot.
  - `pgoutput` sends every logical message to every slot. Prefix filtering happens on the client.
- `max_wal_senders` must cover the active publisher, standby retry connections and replicas.

## When every publisher is down: WAL growth

The slot pins all WAL from its last confirmed position. With no publisher streaming it:

1. **Nothing is lost yet.** Events stay in WAL and are published when a publisher returns.
2. WAL grows on the database disk at your WAL generation rate (`TransactionLogsGeneration`).
3. At `max_slot_wal_keep_size` Postgres **invalidates the slot**. The WAL is released and the events in it
   are **lost for good**: with `pg_logical_emit_message` there is no table to re-publish from. Without the
   cap, the disk fills and the database stops accepting writes.

### Sizing

```
max_slot_wal_keep_size  ≈  peak WAL rate (bytes/s)  ×  longest publisher outage to survive (s)
free storage            >  max_slot_wal_keep_size + normal headroom
```

For example, 5 MB/s × 3 h ≈ 54 GB. The infra examples use 51200 MB. Enable RDS storage autoscaling as a
backstop.

### Alarms (`infra/terraform/alarms.tf`, `infra/cloudformation/rds-outbox.yaml`)

All RDS metrics are in **Bytes**.

| Alarm | Metric | Default threshold | Meaning |
|---|---|---|---|
| slot-lag-warning | `OldestReplicationSlotLag` max, 2×5 min | 10 GiB (~20% of cap) | publisher down or too slow |
| slot-lag-critical | `OldestReplicationSlotLag` max, 3×1 min | 30 GiB (~60% of cap) | page: invalidation approaching |
| free-storage-critical | `FreeStorageSpace` min, 5 min | < 20 GiB | disk running out |

`OldestReplicationSlotLag` is the most-lagging slot on the instance, including physical read-replica slots,
so a lagging replica also fires it. Either way WAL is piling up.

The same information is available in SQL:

```sql
SELECT slot_name, active, active_pid, wal_status, safe_wal_size, invalidation_reason,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag
FROM pg_replication_slots;
```

`wal_status` moves `reserved` → `extended` → `unreserved` → `lost`. `safe_wal_size` is the number of bytes
left before invalidation.

## Runbooks

### Slot lag alarm

1. Check `active` and `active_pid` in the query above. If `active = false`, no publisher holds the slot.
2. Check the publisher logs (`Now ACTIVE` / `Now STANDBY`, `session failed`):
   - Kafka unreachable: the publisher keeps retrying and replays once Kafka is back. Fix Kafka.
   - Auth or `verify()` errors (missing slot or publication, `wal_level`): fix configuration.
   - All instances or workers down: start the worker.
3. **To buy time** while you fix it: `max_slot_wal_keep_size` is dynamic. Raise it in the parameter group
   (no reboot needed) if free storage allows.

### Slot invalidated (`invalidation_reason` is not null, `verify()` fails)

Events in the invalidated WAL are gone. Also, events written **after** invalidation are not captured until
a new slot exists, so act quickly.

1. Note the time window: from slot lag first alarming until the new slot is created. Everything committed in
   that window may be missing downstream.
2. Recreate the slot:
   ```sql
   SELECT pg_drop_replication_slot('orders_outbox');
   SELECT pg_create_logical_replication_slot('orders_outbox', 'pgoutput', false, false, true);
   ```
   (or restart the worker: `OutboxSetup.ensure()` creates a missing slot).
3. Publishers pick the new slot up on their next retry.
4. Reconcile downstream for the window, from the source tables (e.g. re-emit `OrderPlaced` for orders
   created in that window). Consumers de-duplicate on `outbox-id`, but re-emitted events have new ids, so
   reconciliation must be idempotent on business keys.

If losing events after invalidation is unacceptable, switch to a real outbox table (insert, deleted by a
purge job after publishing). It costs table bloat and cleanup, but lets you rebuild a slot and re-publish
from the rows.

## Tests

| What | Where | Time |
|---|---|---|
| Integration (9 tests, Testcontainers) | `./gradlew :test` | ~55s |
| End-to-end against docker-compose (event left in topic) | `./gradlew :examples:e2eTest` | ~15s |

Most integration time is deliberate waiting:
- container start ~15s
- the partition test waits for `wal_sender_timeout` (10s)
- the Kafka-outage test pauses Kafka for 8s
