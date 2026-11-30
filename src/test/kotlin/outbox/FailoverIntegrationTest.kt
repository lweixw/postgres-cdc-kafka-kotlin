package outbox

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.Network
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import java.sql.Connection
import java.sql.DriverManager
import java.time.Duration
import java.util.Properties
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Primary failover with PG17 failover slots: a streaming standby with sync_replication_slots keeps a copy of
 * the outbox slot; after the primary dies and the standby is promoted, the publisher resumes on it without
 * losing events. The publisher reaches the database through a proxy that plays the role of the RDS endpoint.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class FailoverIntegrationTest {
    private val network = Network.newNetwork()
    private val kafka = KafkaContainer("apache/kafka:4.4.0")
    private val primary = PostgreSQLContainer(POSTGRES_IMAGE)
        .withNetwork(network)
        .withNetworkAliases("primary")
        .withCommand("postgres", "-c", "wal_level=logical", "-c", "wal_sender_timeout=10s")
    private lateinit var standby: GenericContainer<*>

    private val slot = "fo_slot"
    private val config = OutboxConfig(prefix = "fo", publication = "fo_pub", slot = slot)
    private val topic = "failover-events"

    @AfterAll
    fun stop() {
        if (::standby.isInitialized) standby.stop()
        primary.stop()
        kafka.stop()
        network.close()
    }

    @Test
    fun `publisher resumes on the promoted standby without losing events`() {
        kafka.start()
        startPrimaryAndStandby()

        val primaryUrl = primary.jdbcUrl
        val standbyUrl = "jdbc:postgresql://${standby.host}:${standby.getMappedPort(5432)}/${primary.databaseName}"
        connect(primaryUrl).use { OutboxSetup(config).ensure(it, createSlot = true) }

        BlackholeProxy(primary.host, primary.getMappedPort(5432)).use { endpoint ->
            val endpointUrl = "jdbc:postgresql://localhost:${endpoint.port}/${primary.databaseName}"
            val events = (1..6).map { OutboxEvent(topic, "k".toByteArray(), "e$it".toByteArray()) }

            // 1. Normal operation: e1..e3 published and confirmed. The standby can only sync the slot once the
            //    slot's catalog_xmin has moved past the standby's, which requires the publisher to keep consuming.
            publisher(endpointUrl).use {
                events.take(3).forEach { e -> write(primaryUrl, e) }
                assertEquals(events.take(3).map { it.id.toString() }, consumeDistinctIds(3))
                try {
                    awaitTrue(Duration.ofSeconds(90)) {
                        connect(primaryUrl).use { c -> c.createStatement().execute("SELECT pg_log_standby_snapshot()") }
                        slotSyncedOnStandby(standbyUrl)
                    }
                } catch (e: AssertionError) {
                    throw AssertionError("slot not synced to standby; standby log:\n${standby.logs.takeLast(4000)}", e)
                }
            }

            // 2. Publisher down; e4, e5 committed on the primary and replicated, but never published.
            events.subList(3, 5).forEach { write(primaryUrl, it) }
            awaitStandbyCaughtUp(primaryUrl, standbyUrl)

            // 3. Primary dies; standby is promoted; the endpoint moves to it.
            primary.stop()
            connect(standbyUrl).use { c -> c.createStatement().execute("SELECT pg_promote(true, 60)") }
            endpoint.redirect(standby.host, standby.getMappedPort(5432))

            // 4. Publisher resumes from the synced slot on the new primary; e6 is written there.
            publisher(endpointUrl).use { publisher ->
                awaitTrue(Duration.ofSeconds(30)) { publisher.isActive }
                write(standbyUrl, events[5])
                assertEquals(events.map { it.id.toString() }, consumeDistinctIds(6))
            }
        }
    }

    private fun startPrimaryAndStandby() {
        primary.start()
        // The official image only allows local replication connections. $PGDATA differs per major (18+ moved it).
        primary.execInContainer(
            "bash", "-c", "echo 'host replication all all scram-sha-256' >> \"${'$'}PGDATA/pg_hba.conf\""
        )
        connect(primary.jdbcUrl).use { it.createStatement().execute("SELECT pg_reload_conf()") }

        val user = primary.username
        val password = primary.password
        val db = primary.databaseName
        val script = """
            set -e
            D="${'$'}PGDATA"
            rm -rf "${'$'}D"/* && mkdir -p "${'$'}D" && chown postgres:postgres "${'$'}D" && chmod 700 "${'$'}D"
            # -R writes standby.signal and primary_conninfo (with dbname, needed for slot sync); -C -S creates
            # the physical slot the standby streams from, which the primary lists in synchronized_standby_slots.
            gosu postgres pg_basebackup -d "host=primary port=5432 user=$user password=$password dbname=$db" \
              -D "${'$'}D" -R -X stream -C -S standby_slot
            exec gosu postgres postgres -D "${'$'}D" -c wal_level=logical -c hot_standby_feedback=on \
              -c sync_replication_slots=on -c wal_sender_timeout=10s
        """.trimIndent()
        standby = GenericContainer(POSTGRES_IMAGE)
            .withNetwork(network)
            .withExposedPorts(5432)
            .withCreateContainerCmdModifier { it.withEntrypoint("bash", "-c", script) }
            .waitingFor(Wait.forLogMessage(".*ready to accept read-only connections.*", 1))
            .withStartupTimeout(Duration.ofMinutes(2))
        standby.start()

        // Logical decoding never runs ahead of the standby: no event can reach Kafka that the standby lacks.
        connect(primary.jdbcUrl).use { c ->
            c.createStatement().execute("ALTER SYSTEM SET synchronized_standby_slots = 'standby_slot'")
            c.createStatement().execute("SELECT pg_reload_conf()")
        }
    }

    private fun publisher(jdbcUrl: String) = OutboxPublisher(
        jdbcUrl = jdbcUrl,
        pgProperties = Properties().apply { put("user", primary.username); put("password", primary.password) },
        kafkaProperties = Properties().apply { put("bootstrap.servers", kafka.bootstrapServers) },
        config = config,
        retryDelay = Duration.ofMillis(500),
        statusInterval = Duration.ofSeconds(1),
    ).also { it.start() }

    private fun connect(url: String): Connection = DriverManager.getConnection(url, primary.username, primary.password)

    private fun write(url: String, event: OutboxEvent) = connect(url).use { c ->
        c.autoCommit = false
        OutboxWriter(config).write(c, event)
        c.commit()
    }

    private fun awaitStandbyCaughtUp(primaryUrl: String, standbyUrl: String) {
        val lsn = connect(primaryUrl).use { c ->
            c.createStatement().executeQuery("SELECT pg_current_wal_lsn()::text").use { it.next(); it.getString(1) }
        }
        awaitTrue(Duration.ofSeconds(30)) {
            connect(standbyUrl).use { c ->
                c.prepareStatement("SELECT pg_last_wal_replay_lsn() >= ?::pg_lsn").use { ps ->
                    ps.setString(1, lsn)
                    ps.executeQuery().use { it.next(); it.getBoolean(1) }
                }
            }
        }
    }

    /** The slot sync worker has created a persistent (not temporary) copy of the outbox slot. */
    private fun slotSyncedOnStandby(standbyUrl: String): Boolean = connect(standbyUrl).use { c ->
        c.prepareStatement("SELECT synced AND NOT temporary FROM pg_replication_slots WHERE slot_name = ?").use { ps ->
            ps.setString(1, slot)
            ps.executeQuery().use { it.next() && it.getBoolean(1) }
        }
    }

    private fun consumeDistinctIds(count: Int): List<String> {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers)
            put(ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString())
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
        }
        KafkaConsumer(props, ByteArrayDeserializer(), ByteArrayDeserializer()).use { consumer ->
            consumer.subscribe(listOf(topic))
            val ids = LinkedHashSet<String>() // replays after failover are expected duplicates
            val deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos()
            while (ids.size < count && deadline - System.nanoTime() > 0) {
                consumer.poll(Duration.ofMillis(500)).forEach { ids += String(it.headers().lastHeader(OutboxPublisher.ID_HEADER).value()) }
            }
            return ids.toList()
        }
    }

    private fun awaitTrue(timeout: Duration, condition: () -> Boolean) {
        val deadline = System.nanoTime() + timeout.toNanos()
        while (!condition()) {
            assertTrue(deadline - System.nanoTime() > 0, "condition not met within $timeout")
            Thread.sleep(500)
        }
    }
}
