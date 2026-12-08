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
| `DB_URL` | `jdbc:postgresql://host:5432/orders?sslmode=verify-full&sslrootcert=/path/global-bundle.pem` |
| `DB_USER`, `DB_PASSWORD` | role granted `rds_replication` |
| `OUTBOX_PREFIX`, `OUTBOX_PUBLICATION`, `OUTBOX_SLOT` | must match the service's `OutboxConfig` (one outbox) |
| `OUTBOX_ALLOWED_TOPICS` | `orders.events,audit.*`: topics or `prefix*` the worker may publish to (empty = all, logged as a warning). Exact names must exist or the worker refuses to start |
| `OUTBOX_NAMES` | serve several outboxes from one worker, configured with `OUTBOX_<NAME>_*` instead of the rows above, except `OUTBOX_PUBLICATION` (see [multi-outbox.md](multi-outbox.md)) |
| `OUTBOX_CREATE_SLOT` | `true` only on the first deployment. Otherwise a missing slot fails startup (see "Slot missing") |
| `KAFKA_BOOTSTRAP_SERVERS` | required |
| any other `KAFKA_*` | becomes a producer property: `KAFKA_SECURITY_PROTOCOL=SASL_SSL` → `security.protocol=SASL_SSL` |

On start the worker runs `OutboxSetup.ensure()`:
- It creates the publication if missing, but only if its role has CREATE on the database. With the
  recommended `rds_replication`-only role, the publication comes from `bootstrap.sql` or Terraform.
- It creates the slot only with `OUTBOX_CREATE_SLOT=true`. Use that on the first deployment, before the
  service writes events. A slot that disappears later is never silently recreated: that would hide lost events.

The worker logs `Now ACTIVE` / `Now STANDBY` on every change. SIGTERM flushes Kafka, confirms, and
releases the slots (all outboxes in parallel), so the standby takes over within `retryDelay`.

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

## Security

- **Who can publish.** `pg_logical_emit_message` is executable by every role (PUBLIC), and there is no
  outbox table whose grants could restrict writers. Any role that can connect to the database, or any SQL
  injection in any app using it, can emit a message with the outbox prefix. The publisher forwards it to
  whatever topic the envelope names. Mitigations:
  - set `OutboxConfig.allowedTopics` (`OUTBOX_ALLOWED_TOPICS` for the worker): events for other topics
    are skipped with an ERROR log;
  - restrict `CONNECT` on the database to the roles that should write events;
  - give the publisher's Kafka principal WRITE only on the outbox's topics (Kafka ACLs);
  - consumers validate events they act on.
  On RDS, revoking EXECUTE from PUBLIC is likely not possible (the function is owned by `rdsadmin`).
- **Publisher credentials are highly sensitive.** `rds_replication` lets the role create its own slot and
  decode every row change in the database, and drop or advance the outbox slot (losing events). Keep them
  in Secrets Manager. Prefer worker mode so service pods never hold them. See "Publisher credentials" below.
- **TLS.** Use `sslmode=verify-full` with the RDS CA bundle; `require` does not authenticate the server.
  For Kafka use `SASL_SSL`.
- **Envelopes are untrusted input.** The publisher skips messages above `maxEventBytes` before copying
  them and bounds every length inside the envelope. pgjdbc still buffers each message whole, and
  `pg_logical_emit_message` accepts up to ~1 GB from any role, so size the publisher heap with that in
  mind. Undecodable envelopes are logged without echoing their content.
- **Kafka ACLs** limiting the publisher's principal to the outbox topics are safe to use: a forged event
  for an unauthorized topic is skipped with an ERROR log, not retried.

### Publisher credentials

- **Store** the password in Secrets Manager. Create it without putting it in Terraform state:
  `password_wo` in `infra/terraform/main.tf`, or let Secrets Manager generate it. Only the worker's task
  or pod role may read the secret; the services don't need it.
- **Inject** the secret's `username` and `password` at start as `DB_USER` and `DB_PASSWORD`: `secrets` in
  the ECS task definition (`<arn>:username::`, `<arn>:password::`), or External Secrets / Secrets Store
  CSI on Kubernetes. Take both from the secret: with rotation the username changes too. Never bake them
  into images, tfvars or CI logs.
- **Least privilege:** `LOGIN` plus `rds_replication`, no table grants, `CONNECT` only on the outbox
  database, and `rds.force_ssl = 1`.

**Rotation: use the alternating-users strategy.** The worker reads `DB_USER` and `DB_PASSWORD` once, at
start. Open connections survive a password change, but the next reconnect fails to authenticate, and
reconnects happen at the worst times: database failover, lease loss, a network blip. Single-user rotation
would leave every worker unable to reconnect until restarted.

With Secrets Manager's alternating-users rotation there are two users, `outbox_publisher` and
`outbox_publisher_clone`. Each rotation changes the password of the user that is *not* current and points
the secret (username and password) at it, so the credentials a running worker holds stay valid until the
next rotation.

1. Create `outbox_publisher_clone` yourself before enabling rotation, with the same `LOGIN`,
   `rds_replication` and `CONNECT` grants as `outbox_publisher` (in `infra/terraform/main.tf`, next to
   it). Otherwise the first rotation creates it as a member of `outbox_publisher` rather than with its own
   `rds_replication` grant. Check that it can stream
   (`psql "replication=database user=outbox_publisher_clone ..." -c "IDENTIFY_SYSTEM"`). Replication
   slots have no owner, so either user can stream the outbox slot.
2. The rotation function logs in as an admin user to change the passwords. The publisher secret must be
   the JSON it expects: `engine` (`postgres`), `host`, `username`, `password` and `masterarn`, the ARN of
   that admin's secret (e.g. the RDS master secret); `port` and `dbname` are optional. Otherwise the
   first rotation fails and nothing changes.
3. Rotate no more often than you restart the workers. Every worker must restart, and so read the
   current secret, between two rotations. Most deployments do this anyway. Otherwise schedule a rolling
   restart after each rotation (EventBridge on the rotation event).
4. Restart one worker at a time: the standby takes over within `retryDelay`.

A worker still holding a password older than the previous rotation fails its next reconnect with
`password authentication failed`. Restarting it fixes that.

## Runbooks

### `Skipping ...` ERROR in publisher logs

The publisher skipped an event so it would not stall the outbox. The log line names the event id and
topic when the event could be decoded. The event is **not** in Kafka:
- `undecodable outbox message`, `non-transactional message`, `exceeds maxEventBytes`: something other
  than `OutboxWriter` emitted with the outbox prefix (another library version, or a forged message).
  Investigate who can connect to the database.
- `topic ... is not in allowedTopics`: a forged event, or a service writing to a topic you forgot to allow.
- `topic ... does not exist or is not accessible`: the topic was deleted or never created, or the
  publisher's principal lost access to it (ACLs). Create it or fix the ACL; events already skipped are gone.
  This is preceded by `Topic ... is reported unknown` WARNs for `missingTopicConfirmation` (default 5
  minutes), during which the outbox stalls and replays. Alert on that WARN to fix the topic before
  events start being skipped. Once the topic exists, events flow again within about 5s.
- `rejected by Kafka`: the record was too large, the topic name invalid, or the publisher's principal is
  not authorized for the topic. Re-emit it from the source data if it matters.

### Slot missing (`replication slot ... does not exist`)

On purpose, nothing streams: running publishers keep retrying and log `replication slot ... does not
exist` (WARN) every `retryDelay`, and `ensure()` (worker startup) fails. If the slot existed before, events
were lost:
- events committed after the slot's last confirmed position, if it disappeared in a failover;
- events committed since it disappeared.

Common causes:
- a primary failover where the standby had no synced copy (see "Database failover");
- the slot was dropped by hand.

1. Find the window: from the failover or drop until the slot is recreated.
2. Recreate the slot: run the worker once with `OUTBOX_CREATE_SLOT=true`, or
   `SELECT pg_create_logical_replication_slot('orders_outbox', 'pgoutput', false, false, true);`.
3. Reconcile downstream for the window, as for an invalidated slot.

### Slot lag alarm

1. Check `active` and `active_pid` in the query above. If `active = false`, no publisher holds the slot.
2. Check the publisher logs (`Now ACTIVE` / `Now STANDBY`, `session failed`):
   - Kafka unreachable: the publisher keeps retrying and replays once Kafka is back. Fix Kafka.
   - Auth or `verify()` errors (missing slot or publication, `wal_level`): fix configuration.
   - `outbox topics do not exist`: create the topic. The publisher started while Kafka was unreachable
     and does not stream until every exact `allowedTopics` entry exists.
   - `Topic ... is reported unknown`: an event targets a missing topic; see "`Skipping ...` ERROR".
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
   (or drop it and restart the worker once with `OUTBOX_CREATE_SLOT=true`).
3. Publishers pick the new slot up on their next retry.
4. Reconcile downstream for the window, from the source tables (e.g. re-emit `OrderPlaced` for orders
   created in that window). Consumers de-duplicate on `outbox-id`, but re-emitted events have new ids, so
   reconciliation must be idempotent on business keys.

If losing events after invalidation is unacceptable, switch to a real outbox table (insert, deleted by a
purge job after publishing). It costs table bloat and cleanup, but lets you rebuild a slot and re-publish
from the rows.

## Database failover

Diagram: [`docs/diagrams/failover-sequence.html`](diagrams/failover-sequence.html) (source `failover.sequence.json`).

The outbox survives a primary failover when the standby is a **physical** replica and holds a synced
copy of the slot (PG17 failover slots). This covers an RDS read replica, a Multi-AZ DB cluster reader, or
a self-managed streaming standby.

| Where | Setting | Why |
|---|---|---|
| slot | created with `failover = true` (always, here) | marks it for sync |
| standby | `sync_replication_slots = on`, `hot_standby_feedback = on`, `primary_slot_name`, `dbname` in `primary_conninfo` (RDS: `rds.logical_slot_sync_dbname`) | keeps a synced copy |
| primary | `synchronized_standby_slots = '<standby physical slot>'` | logical decoding never runs ahead of the standby |

How it plays out:
- The publisher's `DB_URL` must point at an endpoint that moves on failover (the RDS instance or cluster
  writer endpoint). The publisher reconnects on its own.
- On the promoted standby the synced slot becomes usable. The publisher resumes from it and replays
  events after the slot's last synced position: duplicates, never gaps.
- **Without `synchronized_standby_slots`**, the publisher can publish a transaction the async standby
  never received. After failover that transaction does not exist, but its event is in Kafka: a phantom.
- **The slot syncs only after the publisher has consumed past the standby's start.** A freshly added
  standby logs `could not synchronize replication slot ... could lead to data loss` until then. Check
  readiness on the standby before relying on it:
  ```sql
  SELECT slot_name, synced AND NOT temporary AND invalidation_reason IS NULL AS failover_ready
  FROM pg_replication_slots;
  ```
- **No synced slot** (sync not configured, PG16, or a classic Multi-AZ instance whose slot behaviour AWS
  does not document): the promoted primary has no slot. Publishers keep retrying without streaming, and
  the worker refuses to recreate it without `OUTBOX_CREATE_SLOT=true`; follow "Slot missing".
- **Logical replication to another database** (`CREATE SUBSCRIPTION`, DMS) does not carry outbox
  messages or slots. Failing over to such a database loses the outbox history.

Covered by `FailoverIntegrationTest`: primary plus streaming standby with slot sync, publisher behind a
proxy standing in for the endpoint. It kills the primary, promotes the standby, and checks every event
arrives.

## Tests

| What | Where | Time |
|---|---|---|
| Unit (envelope, config) and integration (Testcontainers: publish, standby, partition, Kafka outage, poison events, missing topic, failover) | `./gradlew :test` | ~1.5 min |
| End-to-end against docker-compose (event left in topic) | `./gradlew :examples:e2eTest` | ~15s |

Most integration time is deliberate waiting:
- container start ~15s per test class
- the partition test waits for `wal_sender_timeout` (10s)
- the Kafka-outage test pauses Kafka for 8s
