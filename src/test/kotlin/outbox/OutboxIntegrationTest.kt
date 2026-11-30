package outbox

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import java.sql.Connection
import java.sql.DriverManager
import java.time.Duration
import java.util.Properties
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OutboxIntegrationTest {
    private val postgres = PostgreSQLContainer(POSTGRES_IMAGE)
        // Each test creates its own slot; the default max_replication_slots (10) is too few for the suite.
        .withCommand(
            "postgres", "-c", "wal_level=logical", "-c", "wal_sender_timeout=10s",
            "-c", "max_replication_slots=30", "-c", "max_wal_senders=30",
        )
    private val kafka = KafkaContainer("apache/kafka:4.4.0")
    private val counter = AtomicInteger()

    @BeforeAll
    fun start() {
        postgres.start()
        kafka.start()
    }

    @AfterAll
    fun stop() {
        kafka.stop()
        postgres.stop()
    }

    /** Each test gets its own slot/publication/prefix/topic so tests are independent. */
    private fun newOutbox(): Pair<OutboxConfig, String> {
        val n = counter.incrementAndGet()
        val config = OutboxConfig(prefix = "outbox$n", publication = "pub$n", slot = "slot$n")
        connect().use { OutboxSetup(config).ensure(it, createSlot = true) }
        return config to "topic$n"
    }

    private fun connect(user: String = postgres.username, password: String = postgres.password): Connection =
        DriverManager.getConnection(postgres.jdbcUrl, user, password)

    /** Started publisher with test-friendly timings; [pgExtra]/[kafkaExtra] add or override driver properties. */
    private fun publisher(
        config: OutboxConfig,
        jdbcUrl: String = postgres.jdbcUrl,
        pgExtra: Properties.() -> Unit = {},
        kafkaExtra: Properties.() -> Unit = {},
    ) = OutboxPublisher(
        jdbcUrl = jdbcUrl,
        pgProperties = Properties().apply { put("user", postgres.username); put("password", postgres.password); pgExtra() },
        kafkaProperties = Properties().apply { put("bootstrap.servers", kafka.bootstrapServers); kafkaExtra() },
        config = config,
        retryDelay = Duration.ofMillis(500),
        statusInterval = Duration.ofSeconds(1),
    ).also { it.start() }

    private fun inTx(
        user: String = postgres.username,
        password: String = postgres.password,
        block: (Connection) -> Unit,
    ) = connect(user, password).use { c ->
        c.autoCommit = false
        block(c)
        c.commit()
    }

    private fun consume(topic: String, count: Int, timeout: Duration = Duration.ofSeconds(60)): List<ConsumerRecord<ByteArray, ByteArray>> {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers)
            put(ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString())
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
        }
        KafkaConsumer(props, ByteArrayDeserializer(), ByteArrayDeserializer()).use { consumer ->
            consumer.subscribe(listOf(topic))
            val records = mutableListOf<ConsumerRecord<ByteArray, ByteArray>>()
            val deadline = System.nanoTime() + timeout.toNanos()
            while (records.size < count && System.nanoTime() < deadline) {
                records += consumer.poll(Duration.ofMillis(500))
            }
            // Short extra poll to catch unexpected extra records.
            records += consumer.poll(Duration.ofSeconds(2))
            return records
        }
    }

    private fun ConsumerRecord<ByteArray, ByteArray>.id() =
        String(headers().lastHeader(OutboxPublisher.ID_HEADER).value())

    @Test
    fun `publishes committed events in order with key and headers, skips rolled back ones`() {
        val (config, topic) = newOutbox()
        val writer = OutboxWriter(config)
        val events = (1..5).map {
            OutboxEvent(topic, "k".toByteArray(), "payload-$it".toByteArray(), mapOf("trace" to "t$it".toByteArray()))
        }
        publisher(config).use {
            inTx { writer.write(it, events.take(3)) }
            connect().use { c ->
                c.autoCommit = false
                writer.write(c, OutboxEvent(topic, null, "rolled-back".toByteArray()))
                c.rollback()
            }
            inTx { writer.write(it, events.drop(3)) }

            val records = consume(topic, 5)
            assertEquals(events.map { it.id.toString() }, records.map { it.id() })
            assertEquals(events.map { String(it.payload) }, records.map { String(it.value()) })
            assertTrue(records.all { String(it.key()) == "k" })
            assertEquals("t1", String(records[0].headers().lastHeader("trace").value()))
        }
    }

    @Test
    fun `works inside an Exposed transaction`() {
        val (config, topic) = newOutbox()
        val db = Database.connect(postgres.jdbcUrl, user = postgres.username, password = postgres.password)
        val event = OutboxEvent(topic, null, "from-exposed".toByteArray())
        publisher(config).use {
            transaction(db) {
                OutboxWriter(config).write(connection.connection as Connection, event)
            }
            val records = consume(topic, 1)
            assertEquals(listOf(event.id.toString()), records.map { it.id() })
            assertNull(records[0].key())
        }
    }

    @Test
    fun `large payload survives`() {
        val (config, topic) = newOutbox()
        val payload = ByteArray(900_000) { (it % 251).toByte() }
        publisher(config).use {
            inTx { OutboxWriter(config).write(it, OutboxEvent(topic, null, payload)) }
            assertContentEquals(payload, consume(topic, 1).single().value())
        }
    }

    @Test
    fun `events written while publisher is down are published on restart without loss`() {
        val (config, topic) = newOutbox()
        val writer = OutboxWriter(config)
        val first = OutboxEvent(topic, null, "first".toByteArray())
        val second = OutboxEvent(topic, null, "second".toByteArray())
        publisher(config).use {
            inTx { writer.write(it, first) }
            assertEquals(1, consume(topic, 1).size)
        }
        inTx { writer.write(it, second) }
        publisher(config).use {
            val ids = consume(topic, 2).map { it.id() }
            // Graceful close confirmed `first`, so it is not replayed.
            assertEquals(listOf(first.id.toString(), second.id.toString()), ids)
        }
    }

    @Test
    fun `second publisher stands by and takes over when the active one stops`() {
        val (config, topic) = newOutbox()
        val writer = OutboxWriter(config)
        val a = OutboxEvent(topic, null, "a".toByteArray())
        val b = OutboxEvent(topic, null, "b".toByteArray())
        val active = publisher(config)
        Thread.sleep(2000) // let the first publisher acquire the slot
        publisher(config).use {
            inTx { writer.write(it, a) }
            assertEquals(listOf(a.id.toString()), consume(topic, 1).map { it.id() })
            active.close()
            inTx { writer.write(it, b) }
            assertEquals(listOf(a.id.toString(), b.id.toString()), consume(topic, 2).map { it.id() })
        }
    }

    @Test
    fun `slot advances while outbox is idle and other tables change`() {
        val (config, _) = newOutbox()
        connect().use { it.createStatement().execute("CREATE TABLE IF NOT EXISTS other (v int)") }
        publisher(config).use {
            Thread.sleep(2000)
            val before = confirmedFlush(config.slot)
            val deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos()
            var after = before
            while (after <= before && System.nanoTime() < deadline) {
                connect().use { it.createStatement().execute("INSERT INTO other VALUES (1)") }
                Thread.sleep(1000)
                after = confirmedFlush(config.slot)
            }
            assertTrue(after > before, "confirmed_flush_lsn did not advance: $before -> $after")
        }
    }

    @Test
    fun `application role without special privileges can emit outbox messages`() {
        val (config, topic) = newOutbox()
        connect().use { c ->
            c.createStatement().execute("DO $$ BEGIN CREATE ROLE app LOGIN PASSWORD 'app'; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        }
        val event = OutboxEvent(topic, null, "from-app-role".toByteArray())
        publisher(config).use {
            inTx("app", "app") { OutboxWriter(config).write(it, event) }
            assertEquals(listOf(event.id.toString()), consume(topic, 1).map { it.id() })
        }
    }

    @Test
    fun `events whose Kafka send failed are not confirmed and are replayed once Kafka is back`() {
        val (config, topic) = newOutbox()
        val writer = OutboxWriter(config)
        val warmup = OutboxEvent(topic, null, "warmup".toByteArray())
        val a = OutboxEvent(topic, "k".toByteArray(), "a".toByteArray())
        val b = OutboxEvent(topic, "k".toByteArray(), "b".toByteArray())
        // Short timeouts so a hung broker fails sends within seconds instead of the 120s default.
        publisher(config, kafkaExtra = {
            put("request.timeout.ms", "1000")
            put("delivery.timeout.ms", "2000")
            put("max.block.ms", "2000")
        }).use {
            inTx { writer.write(it, warmup) }
            assertEquals(listOf(warmup.id.toString()), consume(topic, 1).map { it.id() })

            val docker = kafka.dockerClient
            docker.pauseContainerCmd(kafka.containerId).exec()
            val lsnBeforeA: Long
            try {
                lsnBeforeA = currentWalLsn()
                inTx { writer.write(it, a) }
                inTx { writer.write(it, b) }
                // Several delivery timeouts → several failed sessions, each replaying a and b from the slot.
                Thread.sleep(8000)
                val confirmed = confirmedFlush(config.slot)
                assertTrue(confirmed <= lsnBeforeA, "slot confirmed $confirmed past unsent events (a starts after $lsnBeforeA)")
            } finally {
                docker.unpauseContainerCmd(kafka.containerId).exec()
            }

            // Same publisher instance recovers on its own and replays a and b, in order.
            val ids = consume(topic, 3).map { it.id() }.distinct()
            assertEquals(listOf(warmup.id, a.id, b.id).map { it.toString() }, ids)

            awaitTrue(Duration.ofSeconds(30)) { confirmedFlush(config.slot) > lsnBeforeA }
        }
    }

    @Test
    fun `standby takes over after the active publisher's host is partitioned away`() {
        val (config, topic) = newOutbox()
        val writer = OutboxWriter(config)
        val before = OutboxEvent(topic, null, "before".toByteArray())
        val after = OutboxEvent(topic, null, "after".toByteArray())

        BlackholeProxy(postgres.host, postgres.getMappedPort(5432)).use { proxy ->
            // Publisher A reaches Postgres only through the proxy; B connects directly.
            val viaProxy = postgres.jdbcUrl.replace(":${postgres.getMappedPort(5432)}/", ":${proxy.port}/")
            val active = publisher(config, jdbcUrl = viaProxy, pgExtra = {
                put("connectTimeout", "2") // A's reconnect attempts during the partition fail fast
                put("loginTimeout", "2")
            })
            awaitTrue(Duration.ofSeconds(15)) { active.isActive }

            publisher(config).use { standby ->
                Thread.sleep(2000)
                assertFalse(standby.isActive, "standby must not be active while A holds the slot")
                inTx { writer.write(it, before) }
                assertEquals(listOf(before.id.toString()), consume(topic, 1).map { it.id() })

                val partitionedAt = System.nanoTime()
                proxy.blackhole() // A's host "dies": no FIN/RST, Postgres and A just stop hearing each other
                inTx { writer.write(it, after) }

                // A notices via the lease check (socket timeout) and stops claiming the slot.
                awaitTrue(Duration.ofSeconds(10)) { !active.isActive }
                // Postgres releases the slot after wal_sender_timeout (10s in this container), then B takes it.
                awaitTrue(Duration.ofSeconds(40)) { standby.isActive }
                val takeoverSeconds = (System.nanoTime() - partitionedAt) / 1_000_000_000.0
                println("takeover after partition: %.1fs".format(takeoverSeconds))
                assertTrue(takeoverSeconds >= 5, "slot released before wal_sender_timeout could have expired")

                val ids = consume(topic, 2).map { it.id() }.distinct()
                assertEquals(listOf(before.id.toString(), after.id.toString()), ids)
            }
            active.close()
        }
    }

    @Test
    fun `concurrent ensure from several instances succeeds`() {
        val n = counter.incrementAndGet()
        val config = OutboxConfig(prefix = "outbox$n", publication = "pub$n", slot = "slot$n")
        val pool = Executors.newFixedThreadPool(4)
        try {
            val start = CountDownLatch(1)
            val results = (1..4).map {
                pool.submit<Unit> { connect().use { c -> start.await(); OutboxSetup(config).ensure(c, createSlot = true) } }
            }
            start.countDown()
            results.forEach { it.get() } // throws if any instance lost the creation race with an error
            connect().use { OutboxSetup(config).verify(it) }
        } finally {
            pool.shutdown()
        }
    }

    @Test
    fun `oversized event is rejected by the writer at write time`() {
        val (config, topic) = newOutbox()
        val small = config.copy(maxEventBytes = 1000)
        assertFailsWith<IllegalArgumentException> {
            inTx { OutboxWriter(small).write(it, OutboxEvent(topic, null, ByteArray(2000))) }
        }
    }

    @Test
    fun `poison events are skipped and later events still flow`() {
        val (open, topic) = newOutbox()
        val config = open.copy(allowedTopics = setOf(topic), maxEventBytes = 500_000)
        Admin.create(mapOf<String, Any>("bootstrap.servers" to kafka.bootstrapServers)).use {
            it.createTopics(listOf(NewTopic(topic, 1, 1.toShort()))).all().get()
        }
        val forgedTopic = "forged-$topic"
        val good = OutboxEvent(topic, null, "good".toByteArray())
        // Kafka rejects records above max.request.size; the writer's own limit is higher.
        publisher(config, kafkaExtra = { put("max.request.size", "100000") }).use {
            // Raw messages any role that can connect could emit: undecodable, non-transactional, oversized.
            for (sql in listOf(
                "SELECT pg_logical_emit_message(true, ?, '\\x00'::bytea)",
                "SELECT pg_logical_emit_message(false, ?, '\\x00'::bytea)",
                "SELECT pg_logical_emit_message(true, ?, decode(repeat('00', 600000), 'hex'))",
            )) {
                inTx { c ->
                    c.prepareStatement(sql).use { ps ->
                        ps.setString(1, config.prefix)
                        ps.executeQuery().close()
                    }
                }
            }
            // Forged event for a topic outside allowedTopics (written with a config that does not check).
            inTx { OutboxWriter(open).write(it, OutboxEvent(forgedTopic, null, "forged".toByteArray())) }
            // Too large for the producer.
            inTx { OutboxWriter(config).write(it, OutboxEvent(topic, null, ByteArray(200_000))) }
            inTx { OutboxWriter(config).write(it, good) }

            assertEquals(listOf(good.id.toString()), consume(topic, 1).map { it.id() })
            assertTrue(consume(forgedTopic, 0, Duration.ofSeconds(1)).isEmpty())
        }
    }

    private fun awaitTrue(timeout: Duration, condition: () -> Boolean) {
        val deadline = System.nanoTime() + timeout.toNanos()
        while (!condition()) {
            check(System.nanoTime() < deadline) { "condition not met within $timeout" }
            Thread.sleep(100)
        }
    }

    private fun currentWalLsn(): Long = connect().use { c ->
        c.createStatement().executeQuery("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn").use { rs ->
            rs.next(); rs.getBigDecimal(1).toLong()
        }
    }

    private fun confirmedFlush(slot: String): Long = connect().use { c ->
        c.prepareStatement("SELECT confirmed_flush_lsn - '0/0'::pg_lsn FROM pg_replication_slots WHERE slot_name = ?").use { ps ->
            ps.setString(1, slot)
            ps.executeQuery().use { rs -> rs.next(); rs.getBigDecimal(1).toLong() }
        }
    }
}
