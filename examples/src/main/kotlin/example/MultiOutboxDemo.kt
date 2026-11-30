package example

import org.postgresql.ds.PGSimpleDataSource
import outbox.OutboxConfig
import outbox.OutboxEvent
import outbox.OutboxWriter
import java.util.UUID

/*
 * Two outboxes in one database, written in one transaction, published by one multi-outbox worker.
 * Walkthrough: docs/multi-outbox.md.
 *
 *   docker compose up -d
 *   ./gradlew :publisher-worker:installDist
 *   # terminal 1: the worker (keeps running)
 *   OUTBOX_NAMES=orders,payments \
 *   OUTBOX_ORDERS_ALLOWED_TOPICS=orders.events OUTBOX_PAYMENTS_ALLOWED_TOPICS=payments.events \
 *   OUTBOX_CREATE_SLOT=true DB_URL=jdbc:postgresql://localhost:5432/orders DB_USER=postgres DB_PASSWORD=postgres \
 *   KAFKA_BOOTSTRAP_SERVERS=localhost:9092 publisher-worker/build/install/publisher-worker/bin/publisher-worker
 *   # terminal 2: write the events, then read both topics
 *   ./gradlew :examples:runMultiOutboxDemo
 *   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
 *     --topic orders.events --from-beginning --property print.headers=true
 *   (same with --topic payments.events)
 */

// Each outbox: its own prefix and slot. The (empty) publication can be shared.
private val ordersOutbox = OutboxConfig(
    prefix = "orders", publication = "outbox_pub", slot = "orders_outbox", allowedTopics = setOf("orders.events"),
)
private val paymentsOutbox = OutboxConfig(
    prefix = "payments", publication = "outbox_pub", slot = "payments_outbox", allowedTopics = setOf("payments.events"),
)

fun main() {
    val db = PGSimpleDataSource().apply {
        setURL(System.getenv("DB_URL") ?: "jdbc:postgresql://localhost:5432/orders")
        user = System.getenv("DB_USER") ?: "postgres"
        password = System.getenv("DB_PASSWORD") ?: "postgres"
    }
    val orders = OutboxWriter(ordersOutbox)
    val payments = OutboxWriter(paymentsOutbox)
    val orderId = UUID.randomUUID().toString()

    db.connection.use { conn ->
        conn.autoCommit = false
        // Both events commit or roll back together, but are published by different slots and publishers:
        // ordering holds within each outbox, not across them.
        orders.write(conn, OutboxEvent("orders.events", orderId.toByteArray(), """{"type":"OrderPlaced","orderId":"$orderId"}""".toByteArray()))
        payments.write(conn, OutboxEvent("payments.events", orderId.toByteArray(), """{"type":"PaymentRequested","orderId":"$orderId"}""".toByteArray()))
        conn.commit()
    }
    println("wrote OrderPlaced + PaymentRequested for order $orderId")
}
