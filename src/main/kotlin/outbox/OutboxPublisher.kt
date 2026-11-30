package outbox

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.errors.InvalidTopicException
import org.apache.kafka.common.errors.RecordTooLargeException
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.errors.TopicAuthorizationException
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.postgresql.PGConnection
import org.postgresql.PGProperty
import org.postgresql.replication.LogSequenceNumber
import org.postgresql.replication.PGReplicationStream
import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException
import java.time.Duration
import java.util.Properties
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * Streams outbox messages from the replication slot and publishes them to Kafka.
 *
 * Guarantees:
 * - At-least-once. A transaction's end LSN is confirmed to the slot only after Kafka acknowledged
 *   every event of that transaction and of all earlier transactions. After a crash or reconnect
 *   the slot replays from its last confirmed position, so consumers must de-duplicate on the
 *   `outbox-id` header.
 * - Per-key order follows commit order (idempotent producer, acks=all).
 * - Poison events are skipped with an ERROR log instead of stalling the outbox: an undecodable
 *   message, a topic outside [OutboxConfig.allowedTopics], a record Kafka rejects on its own merits
 *   (too large, invalid topic, topic not authorized), or a topic that does not exist. A send timeout is
 *   ambiguous (missing topic or outage), so the publisher asks the cluster: only when a reachable broker
 *   says the topic is unknown is the event skipped. Everything else (outage, broker errors) fails the
 *   session and the transaction is replayed.
 * - One active publisher per slot: Postgres lets only one connection stream a slot. Run this in
 *   every service instance or in publisher-worker replicas; the others retry every [retryDelay]
 *   and take over when the active one dies.
 *
 * @param jdbcUrl  e.g. `jdbc:postgresql://host:5432/db?sslmode=verify-full&sslrootcert=/path/global-bundle.pem`
 * @param pgProperties user/password and other pgjdbc properties. The role needs the REPLICATION
 *   attribute (on RDS: `rds_replication`).
 * @param kafkaProperties producer config (bootstrap.servers, security, ...). Serializers,
 *   idempotence and acks are set by the publisher; `max.block.ms` defaults to 10s.
 */
class OutboxPublisher(
    private val jdbcUrl: String,
    private val pgProperties: Properties,
    private val kafkaProperties: Properties,
    private val config: OutboxConfig = OutboxConfig(),
    private val retryDelay: Duration = Duration.ofSeconds(5),
    /** How often confirmed LSNs are reported to Postgres; must be below the server's wal_sender_timeout. */
    private val statusInterval: Duration = Duration.ofSeconds(10),
    /**
     * How long a topic must keep being reported unknown before its events are skipped. Kafka treats unknown
     * topics as retriable (metadata reaches brokers asynchronously and can be stale after restarts), so until
     * then the publisher replays, stalling the outbox. Default: 5 minutes, Kafka's metadata refresh interval
     * (`metadata.max.age.ms`).
     */
    private val missingTopicConfirmation: Duration = Duration.ofMinutes(5),
) : AutoCloseable {

    init {
        require(!retryDelay.isNegative && !retryDelay.isZero) { "retryDelay must be positive" }
        require(!missingTopicConfirmation.isNegative) { "missingTopicConfirmation must not be negative" }
        require(statusInterval >= Duration.ofSeconds(1) && statusInterval.toMillis() <= Int.MAX_VALUE) {
            "statusInterval must be between 1s and ${Int.MAX_VALUE}ms"
        }
    }

    private val log = LoggerFactory.getLogger(OutboxPublisher::class.java)

    @Volatile private var running = false
    private var thread: Thread? = null
    /** Set by [close]; a later [start] throws, so a shutdown that races a start never leaves a publisher running. */
    private var closed = false

    /**
     * True while this instance holds the slot and streams it. Postgres is the source of truth: every
     * [statusInterval] the publisher checks that `pg_replication_slots.active_pid` is its own backend
     * over a separate connection, so a partitioned instance stops reporting active once that check fails.
     */
    @Volatile var isActive: Boolean = false
        private set

    /**
     * Starts publishing in a background thread. Refuses to start (throws) if a topic listed by exact name
     * in [OutboxConfig.allowedTopics] does not exist. If Kafka cannot be reached, it starts anyway (so a
     * service can boot during a Kafka outage) and each session checks the topics before streaming.
     * Prefix entries (`orders.*`) cannot be checked up front. Throws after [close]: a publisher is not restartable.
     */
    @Synchronized
    fun start() {
        check(!closed) { "publisher is closed" }
        check(thread == null) { "already started" }
        if (config.allowedTopics.isEmpty()) {
            log.warn("OutboxConfig.allowedTopics is empty: any database role can publish to any topic through slot {}", config.slot)
        }
        topicsVerified = try {
            checkTopicsExist()
            true
        } catch (e: KafkaUnreachable) {
            log.warn("Cannot reach Kafka to check outbox topics; checking again before streaming", e.cause)
            false
        }
        running = true
        thread = Thread(::runLoop, "outbox-publisher-${config.slot}").apply { isDaemon = true; start() }
    }

    /**
     * Stops streaming, flushes in-flight Kafka sends and confirms what was acknowledged. Bounded by
     * [SHUTDOWN_TIMEOUT] so it fits a typical container stop grace period; after that the publisher thread
     * is interrupted and unconfirmed events are replayed by the next active publisher.
     */
    @Synchronized
    override fun close() {
        closed = true
        running = false
        thread?.let { t ->
            t.join(SHUTDOWN_TIMEOUT.toMillis())
            if (t.isAlive) {
                log.warn("Outbox publisher did not stop within {}; interrupting", SHUTDOWN_TIMEOUT)
                t.interrupt()
                t.join(Duration.ofSeconds(5).toMillis())
            }
        }
        thread = null
    }

    @Volatile private var topicsVerified = false

    /**
     * Per topic, when a broker first reported it unknown (nanoTime). Survives session restarts, because each
     * unconfirmed report fails the session. Only touched by the publisher thread.
     */
    private val unknownSince = HashMap<String, Long>()
    /** Topics confirmed missing, and when to ask the cluster again (nanoTime); their events skip without a send. */
    private val confirmedMissing = HashMap<String, Long>()

    private class KafkaUnreachable(cause: Exception) : Exception(cause)

    /** Throws [IllegalStateException] if an exact allowed topic is missing, [KafkaUnreachable] if Kafka is down. */
    private fun checkTopicsExist() {
        val exact = config.allowedTopics.filterNot { it.endsWith("*") }
        if (exact.isEmpty()) return
        val existing = try {
            Admin.create(adminProperties()).use { it.listTopics().names().get() }
        } catch (e: Exception) {
            throw KafkaUnreachable(e)
        }
        val missing = exact - existing
        check(missing.isEmpty()) { "outbox topics do not exist: $missing (create them before starting the publisher)" }
    }

    private fun runLoop() {
        while (running) {
            try {
                runSession()
            } catch (e: Throwable) {
                if (e is SQLException && e.sqlState == OBJECT_IN_USE) {
                    log.debug("Slot {} is active in another process; standing by", config.slot)
                } else if (running) {
                    log.warn("Outbox publisher session failed; retrying in {}", retryDelay, e)
                }
            }
            sleepWhileRunning(retryDelay)
        }
    }

    private fun runSession() {
        if (!topicsVerified) {
            checkTopicsExist() // fails the session (and retries) until Kafka answers and the topics exist
            topicsVerified = true
        }
        DriverManager.getConnection(jdbcUrl, replicationProperties()).use { connection ->
            OutboxSetup(config).verify(connection)
            val backendPid = connection.createStatement().use { st ->
                st.executeQuery("SELECT pg_backend_pid()").use { rs -> rs.next(); rs.getInt(1) }
            }
            // Acquire the slot first: standbys fail here (55006) without opening a producer or lease connection.
            val stream = startStream(connection)
            log.info("Outbox publisher streaming slot {}", config.slot)
            try {
                DriverManager.getConnection(jdbcUrl, leaseProperties()).use { leaseConnection ->
                    KafkaProducer(producerProperties(), ByteArraySerializer(), ByteArraySerializer()).use { producer ->
                        Admin.create(adminProperties()).use { admin ->
                            Session(stream, producer, admin, Lease(leaseConnection, backendPid)).use { it.run() }
                        }
                    }
                }
            } finally {
                isActive = false
            }
        }
    }

    private fun startStream(connection: Connection): PGReplicationStream =
        connection.unwrap(PGConnection::class.java).replicationAPI
            .replicationStream()
            .logical()
            .withSlotName(config.slot)
            .withSlotOption("proto_version", "1")
            .withSlotOption("publication_names", config.publication)
            .withSlotOption("messages", "true")
            .withStatusInterval(statusInterval.toMillis().toInt(), TimeUnit.MILLISECONDS)
            // Off: otherwise pgjdbc confirms keepalive positions on its own, past events Kafka has not acked yet.
            .withAutomaticFlush(false)
            .start() // no start position: the server resumes from the slot's confirmed_flush_lsn

    /**
     * Confirms with Postgres that this connection still owns the slot. A half-open replication connection
     * (host death, network partition) is invisible to the client: reads are non-blocking and status writes
     * still succeed locally. The lease query runs on its own connection with a socket timeout, so it fails
     * (or returns another pid) once Postgres has dropped us after wal_sender_timeout or the network is gone.
     */
    private inner class Lease(private val connection: Connection, private val backendPid: Int) {
        private var lastCheck: Long? = null

        fun checkIfDue() {
            val now = System.nanoTime()
            val last = lastCheck
            if (last != null && now - last < statusInterval.toNanos()) return
            val activePid = connection.prepareStatement(
                "SELECT active_pid FROM pg_replication_slots WHERE slot_name = ?"
            ).use { ps ->
                ps.setString(1, config.slot)
                ps.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else 0 }
            }
            check(activePid == backendPid) { "lost slot ${config.slot}: active_pid=$activePid, ours=$backendPid" }
            isActive = true
            lastCheck = now
        }
    }

    /** One replication connection + one producer. Any failure ends the session; the slot replays from its last confirmation. */
    private inner class Session(
        private val stream: PGReplicationStream,
        private val producer: KafkaProducer<ByteArray, ByteArray>,
        private val admin: Admin,
        private val lease: Lease,
    ) : AutoCloseable {
        private val committed = ArrayDeque<Tx>()
        private var open: Tx? = null
        private val failure = AtomicReference<Exception>()
        /** Sends that timed out; classified on the publisher thread (the callback runs on Kafka's IO thread). */
        private val timedOut = ConcurrentLinkedQueue<TimedOut>()
        private var failed = false
        private var confirmedLsn = 0L

        fun run() {
            try {
                stream()
            } catch (e: Throwable) {
                failed = true
                throw e
            }
        }

        private fun stream() {
            while (running) {
                lease.checkIfDue()
                val buf = stream.readPending() // also sends status updates on the status interval
                if (buf == null) {
                    confirm()
                    Thread.sleep(IDLE_POLL_MILLIS)
                    continue
                }
                when (val msg = PgOutputDecoder.decode(buf, config.prefix, config.maxEventBytes)) {
                    PgOutputDecoder.Begin -> open = Tx()
                    is PgOutputDecoder.Commit -> {
                        val tx = checkNotNull(open) { "Commit without Begin" }
                        tx.endLsn = msg.endLsn
                        committed.addLast(tx)
                        open = null
                    }
                    is PgOutputDecoder.Message ->
                        send(checkNotNull(open) { "transactional message outside a transaction" }, msg.content)
                    is PgOutputDecoder.Rejected ->
                        log.error("Skipping outbox message on slot {}: {}", config.slot, msg.reason)
                    PgOutputDecoder.Other -> Unit
                }
                confirm()
            }
        }

        private fun send(tx: Tx, content: ByteArray) {
            val event = try {
                OutboxEvent.decode(content)
            } catch (e: Exception) {
                log.error("Skipping undecodable outbox message ({} bytes) on slot {}", content.size, config.slot, e)
                return
            }
            if (!config.isTopicAllowed(event.topic)) {
                log.error("Skipping outbox event {}: topic {} is not in allowedTopics", event.id, event.topic)
                return
            }
            if (event.topic in confirmedMissing && stillMissing(event.topic)) {
                log.error("Skipping outbox event {}: topic {} does not exist or is not accessible", event.id, event.topic)
                return
            }
            val record = ProducerRecord<ByteArray, ByteArray>(event.topic, event.key, event.payload)
            record.headers().add(ID_HEADER, event.id.toString().toByteArray())
            event.headers.forEach { (name, value) -> record.headers().add(name, value) }
            tx.pending.incrementAndGet()
            producer.send(record) { _, error ->
                when (error) {
                    null -> tx.pending.decrementAndGet()
                    is RecordTooLargeException, is InvalidTopicException, is TopicAuthorizationException -> {
                        log.error("Skipping outbox event {} for topic {}: rejected by Kafka", event.id, event.topic, error)
                        tx.pending.decrementAndGet()
                    }
                    is TimeoutException -> timedOut.add(TimedOut(tx, event.id, event.topic, error))
                    // Never decremented, so this transaction (and everything after it) is not confirmed and is replayed.
                    else -> failure.compareAndSet(null, error)
                }
            }
        }

        /** Confirms the end LSN of the longest prefix of committed transactions fully acknowledged by Kafka. */
        private fun confirm() {
            failure.get()?.let { throw it }
            while (true) {
                val t = timedOut.poll() ?: break
                if (!topicConfirmedMissing(t.topic)) throw t.error // outage, transient, or not confirmed yet: replay
                log.error("Skipping outbox event {}: topic {} does not exist or is not accessible", t.eventId, t.topic)
                t.tx.pending.decrementAndGet()
            }
            var lsn = confirmedLsn
            while (committed.firstOrNull()?.pending?.get() == 0) lsn = committed.removeFirst().endLsn
            if (open == null && committed.isEmpty()) {
                // Nothing in flight: everything the server sent is handled. Confirming the last received
                // position (advanced by keepalives) lets the slot release WAL when the outbox is idle;
                // pgoutput skips transactions without outbox messages, so the slot would otherwise never move.
                lsn = maxOf(lsn, stream.lastReceiveLSN.asLong())
            }
            if (lsn > confirmedLsn) {
                val position = LogSequenceNumber.valueOf(lsn)
                stream.setFlushedLSN(position)
                stream.setAppliedLSN(position)
                confirmedLsn = lsn
            }
        }

        /**
         * True once reachable brokers have reported [topic] unknown (or not accessible) continuously for
         * [missingTopicConfirmation]. A single answer is not enough: Kafka treats an unknown topic as
         * retriable, and a broker with stale metadata can report it unknown for a while. Any answer that the
         * topic exists, or a cluster that cannot be reached, resets the clock: that was an outage, not poison.
         */
        private fun topicConfirmedMissing(topic: String): Boolean {
            val now = System.nanoTime()
            confirmedMissing[topic]?.let { if (now - it < 0) return true }
            if (!reportedUnknown(topic)) {
                unknownSince.remove(topic)
                confirmedMissing.remove(topic)
                return false
            }
            val since = unknownSince.getOrPut(topic) { now }
            if (now - since < missingTopicConfirmation.toNanos()) {
                log.warn(
                    "Topic {} is reported unknown; its events are skipped if it stays unknown for {} (since {} ago)",
                    topic, missingTopicConfirmation, Duration.ofNanos(now - since),
                )
                return false
            }
            confirmedMissing[topic] = now + MISSING_TOPIC_RECHECK.toNanos()
            return true
        }

        /**
         * For a topic already confirmed missing: trust the verdict for [MISSING_TOPIC_RECHECK], then ask the
         * cluster again with one lookup (not a send that waits max.block.ms), so events flow again within
         * seconds of the topic being created or the ACL fixed.
         */
        private fun stillMissing(topic: String): Boolean {
            val now = System.nanoTime()
            if (now - confirmedMissing.getValue(topic) < 0) return true
            if (reportedUnknown(topic)) {
                confirmedMissing[topic] = now + MISSING_TOPIC_RECHECK.toNanos()
                return true
            }
            unknownSince.remove(topic)
            confirmedMissing.remove(topic)
            return false
        }

        /** A reachable broker answered that [topic] does not exist or may not be accessed. */
        private fun reportedUnknown(topic: String): Boolean = try {
            admin.describeTopics(listOf(topic)).allTopicNames().get()
            false
        } catch (e: ExecutionException) {
            e.cause is UnknownTopicOrPartitionException || e.cause is TopicAuthorizationException
        }

        override fun close() {
            if (failed) {
                producer.close(Duration.ZERO) // abandon in-flight sends; they are replayed by the next session
                return // the caller closes the replication connection, which never blocks
            }
            // Graceful stop: wait for in-flight sends, then confirm and report them before closing.
            // The replication connection has a socket timeout, so these cannot hang on a dead network.
            producer.flush()
            runCatching {
                confirm()
                stream.forceUpdateStatus()
            }.onFailure { log.warn("Could not confirm final position", it) }
            runCatching { stream.close() }
        }
    }

    private fun replicationProperties() = Properties().apply {
        putAll(pgProperties)
        defaultTimeouts(socketTimeoutSeconds = REPLICATION_SOCKET_TIMEOUT_SECONDS)
        PGProperty.REPLICATION.set(this, "database")
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(this, "17")
        PGProperty.PREFER_QUERY_MODE.set(this, "simple") // replication connections only support the simple protocol
    }

    /** The lease query must fail fast on a dead network, so its socket timeout follows the check interval. */
    private fun leaseProperties() = Properties().apply {
        putAll(pgProperties)
        defaultTimeouts(socketTimeoutSeconds = statusInterval.toSeconds())
    }

    /**
     * pgjdbc waits forever for the login handshake and for socket reads by default. Over a half-open network
     * that would hang the publisher thread (and close()) instead of failing the attempt and retrying.
     * Streaming is unaffected: readPending() never blocks on the socket.
     */
    private fun Properties.defaultTimeouts(socketTimeoutSeconds: Long) {
        if (getProperty(PGProperty.LOGIN_TIMEOUT.getName()) == null) PGProperty.LOGIN_TIMEOUT.set(this, "10")
        if (getProperty(PGProperty.SOCKET_TIMEOUT.getName()) == null) {
            PGProperty.SOCKET_TIMEOUT.set(this, socketTimeoutSeconds.toString())
        }
    }

    private fun producerProperties() = Properties().apply {
        // send() blocks the replication loop (no status updates, no lease check) for up to max.block.ms
        // on metadata or a full buffer; keep it well below wal_sender_timeout.
        put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000")
        putAll(kafkaProperties)
        put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
        put(ProducerConfig.ACKS_CONFIG, "all")
    }

    /** Admin client for topic lookups, bounded so a broker outage fails the check quickly. */
    private fun adminProperties() = Properties().apply {
        put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000")
        kafkaProperties.forEach { (k, v) -> if (k.toString() in AdminClientConfig.configNames()) put(k, v) }
        if (!kafkaProperties.containsKey(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG)) {
            // Must not be below request.timeout.ms, or the admin client refuses to start.
            val requestTimeout = getProperty(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG).toLong()
            put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, maxOf(10_000L, requestTimeout).toString())
        }
    }

    private fun sleepWhileRunning(duration: Duration) {
        val deadline = System.nanoTime() + duration.toNanos()
        while (running && deadline - System.nanoTime() > 0) Thread.sleep(50)
    }

    companion object {
        /** Kafka header carrying the event id, for consumer-side de-duplication. */
        const val ID_HEADER = "outbox-id"
        private const val OBJECT_IN_USE = "55006"
        private const val IDLE_POLL_MILLIS = 10L
        private const val REPLICATION_SOCKET_TIMEOUT_SECONDS = 30L
        private val SHUTDOWN_TIMEOUT = Duration.ofSeconds(20)
        private val MISSING_TOPIC_RECHECK = Duration.ofSeconds(5)
    }
}

/** A committed (or still open) transaction: Kafka sends still pending and the end LSN to confirm. */
private class Tx {
    val pending = AtomicInteger()
    var endLsn = 0L
}

/** A send that timed out: missing topic or outage, decided by [OutboxPublisher] on its own thread. */
private class TimedOut(val tx: Tx, val eventId: UUID, val topic: String, val error: Exception)
