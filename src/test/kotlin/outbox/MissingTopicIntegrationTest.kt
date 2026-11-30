package outbox

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import java.sql.DriverManager
import java.time.Duration
import java.util.Properties
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * With topic auto-creation off, a send to a missing topic times out exactly like a broker outage.
 * The publisher must ask the cluster and skip the event instead of stalling the outbox.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MissingTopicIntegrationTest {
    private val postgres = PostgreSQLContainer(POSTGRES_IMAGE).withCommand("postgres", "-c", "wal_level=logical")
    private val kafka = KafkaContainer("apache/kafka:4.4.0").withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")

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

    @Test
    fun `event for a missing topic is skipped and later events still flow`() {
        val config = OutboxConfig(prefix = "mt", publication = "mt_pub", slot = "mt_slot")
        val existing = "existing-topic"
        Admin.create(mapOf<String, Any>("bootstrap.servers" to kafka.bootstrapServers)).use {
            it.createTopics(listOf(NewTopic(existing, 1, 1.toShort()))).all().get()
        }
        val pg = Properties().apply { put("user", postgres.username); put("password", postgres.password) }
        DriverManager.getConnection(postgres.jdbcUrl, pg).use { OutboxSetup(config).ensure(it, createSlot = true) }

        val good = OutboxEvent(existing, null, "good".toByteArray())
        OutboxPublisher(
            jdbcUrl = postgres.jdbcUrl,
            pgProperties = pg,
            kafkaProperties = Properties().apply {
                put("bootstrap.servers", kafka.bootstrapServers)
                put("max.block.ms", "2000") // metadata wait for the missing topic
            },
            config = config,
            retryDelay = Duration.ofMillis(500),
            statusInterval = Duration.ofSeconds(1),
            missingTopicConfirmation = Duration.ofSeconds(3), // production default: 5 minutes
        ).use { publisher ->
            publisher.start()
            DriverManager.getConnection(postgres.jdbcUrl, pg).use { c ->
                c.autoCommit = false
                // Two events for the missing topic: the second is skipped from the cached verdict, without waiting.
                val lost = { OutboxEvent("missing-topic", null, "lost".toByteArray()) }
                OutboxWriter(config).write(c, lost(), lost(), good)
                c.commit()
            }
            assertEquals(listOf(good.id.toString()), consumeIds(existing, 1))
        }
    }

    @Test
    fun `publisher refuses to start when an allowed topic does not exist`() {
        val config = OutboxConfig(prefix = "mt2", publication = "mt2_pub", slot = "mt2_slot", allowedTopics = setOf("nope", "audit.*"))
        val publisher = OutboxPublisher(
            jdbcUrl = postgres.jdbcUrl,
            pgProperties = Properties(),
            kafkaProperties = Properties().apply { put("bootstrap.servers", kafka.bootstrapServers) },
            config = config,
        )
        val error = assertFailsWith<IllegalStateException> { publisher.start() }
        assertTrue("nope" in error.message.orEmpty())
        publisher.close()
    }

    private fun consumeIds(topic: String, count: Int): List<String> {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers)
            put(ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString())
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
        }
        KafkaConsumer(props, ByteArrayDeserializer(), ByteArrayDeserializer()).use { consumer ->
            consumer.subscribe(listOf(topic))
            val ids = mutableListOf<String>()
            val deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos()
            while (ids.size < count && deadline - System.nanoTime() > 0) {
                consumer.poll(Duration.ofMillis(500)).forEach { ids += String(it.headers().lastHeader(OutboxPublisher.ID_HEADER).value()) }
            }
            return ids
        }
    }
}
