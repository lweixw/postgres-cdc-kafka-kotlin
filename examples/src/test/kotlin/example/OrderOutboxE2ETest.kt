package example

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import outbox.OutboxPublisher
import outbox.OutboxSetup
import java.sql.DriverManager
import java.time.Duration
import java.util.Properties
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

/**
 * End-to-end: docker-compose Postgres + Kafka, real OrderService, real OutboxPublisher.
 *
 *   ./gradlew :examples:e2eTest
 *
 * The stack is left running; the event stays in the `orders.events` topic:
 *   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
 *     --bootstrap-server localhost:9092 --topic orders.events --from-beginning \
 *     --formatter-property print.key=true --formatter-property print.headers=true --timeout-ms 5000
 */
@Tag("e2e")
class OrderOutboxE2ETest {
    private val dbUrl = "jdbc:postgresql://localhost:5432/orders"
    private val pgProps = Properties().apply { put("user", "postgres"); put("password", "postgres") }
    private val bootstrap = "localhost:9092"

    @Test
    fun `placed order is published to the orders events topic`() {
        DriverManager.getConnection(dbUrl, pgProps).use { conn ->
            OutboxSetup(outboxConfig).ensure(conn)
            conn.createStatement().execute(
                "CREATE TABLE IF NOT EXISTS orders (id uuid PRIMARY KEY, customer_id text NOT NULL, amount_cents bigint NOT NULL)"
            )
        }
        val db = PGSimpleDataSource().apply { setURL(dbUrl); user = "postgres"; password = "postgres" }

        val orderId = OutboxPublisher(
            jdbcUrl = dbUrl,
            pgProperties = pgProps,
            kafkaProperties = Properties().apply { put("bootstrap.servers", bootstrap) },
            config = outboxConfig,
        ).use { publisher ->
            publisher.start()
            val orderId = OrderService(db).placeOrder(customerId = "e2e-customer", amountCents = 4200)
            val record = awaitRecord(orderId)

            assertNotNull(record.headers().lastHeader(OutboxPublisher.ID_HEADER))
            assertEquals("OrderPlaced", String(record.headers().lastHeader("event-type").value()))
            assertEquals(
                """{"type":"OrderPlaced","orderId":"$orderId","customerId":"e2e-customer","amountCents":4200}""",
                String(record.value()),
            )
            println("E2E: order $orderId published to orders.events partition=${record.partition()} offset=${record.offset()}")
            orderId
        }

        // The order row committed together with the event.
        db.connection.use { conn ->
            conn.prepareStatement("SELECT amount_cents FROM orders WHERE id = ?").use { ps ->
                ps.setObject(1, orderId)
                ps.executeQuery().use { rs -> rs.next(); assertEquals(4200, rs.getLong(1)) }
            }
        }
    }

    /** Reads `orders.events` from the beginning until the record keyed by [orderId] shows up. */
    private fun awaitRecord(orderId: UUID, timeout: Duration = Duration.ofSeconds(60)): ConsumerRecord<ByteArray, ByteArray> {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
            put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-${UUID.randomUUID()}")
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
        }
        KafkaConsumer(props, ByteArrayDeserializer(), ByteArrayDeserializer()).use { consumer ->
            consumer.subscribe(listOf("orders.events"))
            val deadline = System.nanoTime() + timeout.toNanos()
            while (System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500))
                    .firstOrNull { it.key() != null && String(it.key()) == orderId.toString() }
                    ?.let { return it }
            }
        }
        error("order $orderId not published to orders.events within $timeout")
    }
}
