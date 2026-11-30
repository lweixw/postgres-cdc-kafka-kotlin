package example

import org.postgresql.ds.PGSimpleDataSource
import outbox.OutboxConfig
import outbox.OutboxEvent
import outbox.OutboxPublisher
import outbox.OutboxSetup
import outbox.OutboxWriter
import java.sql.Connection
import java.sql.DriverManager
import java.util.Properties
import java.util.UUID
import javax.sql.DataSource

/*
 * Example service: places orders and publishes an `OrderPlaced` event per order, atomically.
 *
 * Run locally:
 *   docker compose up -d
 *   OUTBOX_CREATE_SLOT=true ./gradlew :examples:run   (first run only: creates the slot)
 * then consume:
 *   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
 *     --bootstrap-server localhost:9092 --topic orders.events --from-beginning --formatter-property print.headers=true
 */

private fun env(name: String, default: String) = System.getenv(name) ?: default

// One outbox per service. These names must match the publication/slot provisioned in infra/.
val outboxConfig = OutboxConfig(
    prefix = "orders",
    publication = "orders_outbox",
    slot = "orders_outbox",
    allowedTopics = setOf("orders.events"),
)

fun createOrdersTable(connection: Connection) {
    connection.createStatement().use {
        it.execute("CREATE TABLE IF NOT EXISTS orders (id uuid PRIMARY KEY, customer_id text NOT NULL, amount_cents bigint NOT NULL)")
    }
}

class OrderService(private val db: DataSource) {
    private val outbox = OutboxWriter(outboxConfig)

    fun placeOrder(customerId: String, amountCents: Long): UUID {
        val orderId = UUID.randomUUID()
        db.connection.use { conn ->
            conn.autoCommit = false
            try {
                // 1. Business write.
                conn.prepareStatement("INSERT INTO orders (id, customer_id, amount_cents) VALUES (?, ?, ?)").use {
                    it.setObject(1, orderId)
                    it.setString(2, customerId)
                    it.setLong(3, amountCents)
                    it.executeUpdate()
                }
                // 2. Event, in the same transaction: published only if this commits.
                outbox.write(
                    conn,
                    OutboxEvent(
                        topic = "orders.events",
                        key = orderId.toString().toByteArray(), // same key -> same partition -> ordered per order
                        payload = """{"type":"OrderPlaced","orderId":"$orderId","customerId":"$customerId","amountCents":$amountCents}"""
                            .toByteArray(),
                        headers = mapOf("event-type" to "OrderPlaced".toByteArray()),
                    ),
                )
                conn.commit()
            } catch (e: Exception) {
                conn.rollback() // the event is discarded together with the order
                throw e
            }
        }
        return orderId
    }
}

fun main() {
    val dbUrl = env("DB_URL", "jdbc:postgresql://localhost:5432/orders")
    val appDb = PGSimpleDataSource().apply {
        setURL(dbUrl)
        user = env("DB_USER", "postgres")
        password = env("DB_PASSWORD", "postgres")
    }
    // Publisher role needs REPLICATION (on RDS: GRANT rds_replication). Locally the superuser has it.
    val publisherProps = Properties().apply {
        put("user", env("PUBLISHER_USER", "postgres"))
        put("password", env("PUBLISHER_PASSWORD", "postgres"))
    }

    // Startup, before taking traffic: make sure publication + slot exist, using the publisher role.
    // Create the slot once: OUTBOX_CREATE_SLOT=true on the first run (or bootstrap.sql in production).
    // Never on every start: after a failover that lost the slot, that would silently hide lost events.
    val createSlot = env("OUTBOX_CREATE_SLOT", "false").toBoolean()
    DriverManager.getConnection(dbUrl, publisherProps).use { OutboxSetup(outboxConfig).ensure(it, createSlot) }
    appDb.connection.use(::createOrdersTable)

    // Embedded mode (default): every instance runs a publisher; only one streams the slot, the rest stand by.
    // Worker mode (EMBEDDED_PUBLISHER=false): the service only writes; publisher-worker publishes.
    if (env("EMBEDDED_PUBLISHER", "true").toBoolean()) {
        val publisher = OutboxPublisher(
            jdbcUrl = dbUrl,
            pgProperties = publisherProps,
            kafkaProperties = Properties().apply { put("bootstrap.servers", env("KAFKA_BOOTSTRAP", "localhost:9092")) },
            config = outboxConfig,
        )
        publisher.start()
        Runtime.getRuntime().addShutdownHook(Thread { publisher.close() }) // flushes and confirms in-flight events
    }

    val service = OrderService(appDb)
    repeat(3) { i ->
        val id = service.placeOrder(customerId = "customer-$i", amountCents = 1000L * (i + 1))
        println("placed order $id")
    }
    Thread.sleep(3000) // demo only: give the publisher time before the JVM exits
}
