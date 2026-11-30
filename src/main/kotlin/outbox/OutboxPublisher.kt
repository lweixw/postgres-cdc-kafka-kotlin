package outbox

import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.postgresql.PGConnection
import org.postgresql.PGProperty
import org.postgresql.replication.LogSequenceNumber
import org.postgresql.replication.PGReplicationStream
import org.slf4j.LoggerFactory
import java.sql.DriverManager
import java.sql.SQLException
import java.time.Duration
import java.util.Properties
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
 * - One active publisher per slot: Postgres lets only one connection stream a slot. Run this in
 *   every service instance; the others retry every [retryDelay] and take over when the active one dies.
 *
 * @param jdbcUrl  e.g. `jdbc:postgresql://host:5432/db?sslmode=require`
 * @param pgProperties user/password and other pgjdbc properties. The role needs the REPLICATION
 *   attribute (on RDS: `rds_replication`).
 * @param kafkaProperties producer config (bootstrap.servers, security, ...). Serializers,
 *   idempotence and acks are set by the publisher.
 */
class OutboxPublisher(
    private val jdbcUrl: String,
    private val pgProperties: Properties,
    private val kafkaProperties: Properties,
    private val config: OutboxConfig = OutboxConfig(),
    private val retryDelay: Duration = Duration.ofSeconds(5),
    /** How often confirmed LSNs are reported to Postgres; must be below the server's wal_sender_timeout. */
    private val statusInterval: Duration = Duration.ofSeconds(10),
    private val idlePoll: Duration = Duration.ofMillis(10),
) : AutoCloseable {

    private val log = LoggerFactory.getLogger(OutboxPublisher::class.java)

    @Volatile private var running = false
    private var thread: Thread? = null

    /**
     * True while this instance holds the slot and streams it. Postgres is the source of truth: every
     * [statusInterval] the publisher checks that `pg_replication_slots.active_pid` is its own backend
     * over a separate connection, so a partitioned instance stops reporting active once that check fails.
     */
    @Volatile var isActive: Boolean = false
        private set

    /** Highest LSN confirmed to the slot by this publisher (0 until the first confirmation). */
    @Volatile var confirmedLsn: Long = 0
        private set

    @Synchronized
    fun start() {
        check(thread == null) { "already started" }
        running = true
        thread = Thread(::runLoop, "outbox-publisher-${config.slot}").apply { isDaemon = true; start() }
    }

    /** Stops streaming, flushes in-flight Kafka sends and confirms what was acknowledged. */
    @Synchronized
    override fun close() {
        running = false
        thread?.join()
        thread = null
    }

    private fun runLoop() {
        while (running) {
            try {
                runSession()
            } catch (e: SQLException) {
                if (e.sqlState == OBJECT_IN_USE) {
                    log.debug("Slot {} is active in another process; standing by", config.slot)
                } else {
                    log.warn("Outbox publisher session failed; retrying in {}", retryDelay, e)
                }
            } catch (e: Exception) {
                log.warn("Outbox publisher session failed; retrying in {}", retryDelay, e)
            }
            sleepWhileRunning(retryDelay)
        }
    }

    private fun runSession() {
        DriverManager.getConnection(jdbcUrl, replicationProperties()).use { connection ->
            OutboxSetup(config).verify(connection)
            val backendPid = connection.createStatement().use { st ->
                st.executeQuery("SELECT pg_backend_pid()").use { rs -> rs.next(); rs.getInt(1) }
            }
            DriverManager.getConnection(jdbcUrl, leaseProperties()).use { leaseConnection ->
                KafkaProducer(producerProperties(), ByteArraySerializer(), ByteArraySerializer()).use { producer ->
                    val stream = connection.unwrap(PGConnection::class.java).replicationAPI
                        .replicationStream()
                        .logical()
                        .withSlotName(config.slot)
                        .withSlotOption("proto_version", "1")
                        .withSlotOption("publication_names", config.publication)
                        .withSlotOption("messages", "true")
                        .withStatusInterval(statusInterval.toMillis().toInt(), TimeUnit.MILLISECONDS)
                        .start() // no start position: the server resumes from the slot's confirmed_flush_lsn
                    log.info("Outbox publisher streaming slot {}", config.slot)
                    try {
                        Session(stream, producer, Lease(leaseConnection, backendPid)).use { it.run() }
                    } finally {
                        isActive = false
                    }
                }
            }
        }
    }

    /**
     * Confirms with Postgres that this connection still owns the slot. A half-open replication connection
     * (host death, network partition) is invisible to the client: reads are non-blocking and status writes
     * still succeed locally. The lease query runs on its own connection with a socket timeout, so it fails
     * (or returns another pid) once Postgres has dropped us after wal_sender_timeout or the network is gone.
     */
    private inner class Lease(private val connection: java.sql.Connection, private val backendPid: Int) {
        private var nextCheck = 0L

        fun checkIfDue() {
            val now = System.nanoTime()
            if (now < nextCheck) return
            val activePid = connection.prepareStatement(
                "SELECT active_pid FROM pg_replication_slots WHERE slot_name = ?"
            ).use { ps ->
                ps.setString(1, config.slot)
                ps.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else 0 }
            }
            if (activePid != backendPid) {
                isActive = false
                error("lost slot ${config.slot}: active_pid=$activePid, ours=$backendPid")
            }
            isActive = true
            nextCheck = now + statusInterval.toNanos()
        }
    }

    /** One replication connection + one producer. Any failure ends the session; the slot replays from its last confirmation. */
    private inner class Session(
        private val stream: PGReplicationStream,
        private val producer: KafkaProducer<ByteArray, ByteArray>,
        private val lease: Lease,
    ) : AutoCloseable {
        private inner class Tx {
            val pending = AtomicInteger()
            var endLsn = 0L
        }

        private val committed = ArrayDeque<Tx>()
        private var open: Tx? = null
        private val failure = AtomicReference<Exception>()
        private var failed = false

        fun run() {
            try {
                stream()
            } catch (e: Throwable) {
                isActive = false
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
                    Thread.sleep(idlePoll.toMillis())
                    continue
                }
                when (val msg = PgOutputDecoder.decode(buf)) {
                    PgOutputDecoder.Begin -> open = Tx()
                    is PgOutputDecoder.Commit -> {
                        val tx = checkNotNull(open) { "Commit without Begin" }
                        tx.endLsn = msg.endLsn
                        committed.addLast(tx)
                        open = null
                    }
                    is PgOutputDecoder.Message -> if (msg.prefix == config.prefix) {
                        if (msg.transactional) {
                            send(checkNotNull(open) { "transactional message outside a transaction" }, msg.content)
                        } else {
                            log.warn("Ignoring non-transactional message with prefix {}", msg.prefix)
                        }
                    }
                    PgOutputDecoder.Other -> Unit
                }
                confirm()
            }
        }

        private fun send(tx: Tx, content: ByteArray) {
            val event = OutboxEvent.decode(content)
            val record = ProducerRecord<ByteArray, ByteArray>(event.topic, event.key, event.payload)
            record.headers().add(ID_HEADER, event.id.toString().toByteArray())
            event.headers.forEach { (name, value) -> record.headers().add(name, value) }
            tx.pending.incrementAndGet()
            producer.send(record) { _, error ->
                // A failed send never decrements, so its transaction (and everything after it) is never confirmed.
                if (error != null) failure.compareAndSet(null, error) else tx.pending.decrementAndGet()
            }
        }

        /** Confirms the end LSN of the longest prefix of committed transactions fully acknowledged by Kafka. */
        private fun confirm() {
            failure.get()?.let { throw it }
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

        override fun close() {
            if (!failed) {
                // Graceful stop: wait for in-flight sends, then confirm and report them before closing.
                producer.flush()
                runCatching {
                    confirm()
                    stream.forceUpdateStatus()
                }.onFailure { log.warn("Could not confirm final position", it) }
                // Only on a healthy connection: stream.close() waits for the server and hangs if the network is dead.
                runCatching { stream.close() }
            } else {
                producer.close(Duration.ZERO) // abandon in-flight sends; they are replayed by the next session
            }
            // On failure the replication connection is closed by the caller, which never blocks.
        }
    }

    private fun replicationProperties() = Properties().apply {
        putAll(pgProperties)
        defaultLoginTimeout()
        PGProperty.REPLICATION.set(this, "database")
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(this, "17")
        PGProperty.PREFER_QUERY_MODE.set(this, "simple") // replication connections only support the simple protocol
    }

    private fun leaseProperties() = Properties().apply {
        putAll(pgProperties)
        defaultLoginTimeout()
        // Bound the lease query so a dead network fails the check instead of hanging the publisher.
        if (getProperty(PGProperty.SOCKET_TIMEOUT.getName()) == null) {
            PGProperty.SOCKET_TIMEOUT.set(this, maxOf(1, statusInterval.toSeconds()).toString())
        }
    }

    /**
     * pgjdbc waits forever for the login handshake by default. Over a half-open network that would hang
     * the publisher thread (and close()) instead of failing the attempt and retrying.
     */
    private fun Properties.defaultLoginTimeout() {
        if (getProperty(PGProperty.LOGIN_TIMEOUT.getName()) == null) PGProperty.LOGIN_TIMEOUT.set(this, "10")
    }

    private fun producerProperties() = Properties().apply {
        putAll(kafkaProperties)
        put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
        put(ProducerConfig.ACKS_CONFIG, "all")
    }

    private fun sleepWhileRunning(duration: Duration) {
        val deadline = System.nanoTime() + duration.toNanos()
        while (running && System.nanoTime() < deadline) Thread.sleep(50)
    }

    companion object {
        /** Kafka header carrying the event id, for consumer-side de-duplication. */
        const val ID_HEADER = "outbox-id"
        private const val OBJECT_IN_USE = "55006"
    }
}
