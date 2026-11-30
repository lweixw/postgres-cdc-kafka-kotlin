package example

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import outbox.OutboxPublisher
import java.time.Duration
import java.util.Properties

/**
 * Consumer side: delivery is at-least-once, so de-duplicate on the `outbox-id` header.
 * The in-memory set is for the demo; in a service, record processed ids in the consumer's own
 * database in the same transaction as the side effect (e.g. INSERT ... ON CONFLICT DO NOTHING).
 *
 *   ./gradlew :examples:runConsumer
 */
fun main() {
    val props = Properties().apply {
        put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv("KAFKA_BOOTSTRAP") ?: "localhost:9092")
        put(ConsumerConfig.GROUP_ID_CONFIG, "order-events-example")
        put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    }
    val seen = HashSet<String>()
    KafkaConsumer(props, ByteArrayDeserializer(), ByteArrayDeserializer()).use { consumer ->
        consumer.subscribe(listOf("orders.events"))
        val deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos()
        while (System.nanoTime() < deadline) {
            for (record in consumer.poll(Duration.ofMillis(500))) {
                val id = String(record.headers().lastHeader(OutboxPublisher.ID_HEADER).value())
                if (!seen.add(id)) continue // duplicate from a replay
                val type = record.headers().lastHeader("event-type")?.value()?.let(::String)
                println("$type key=${String(record.key())} ${String(record.value())}")
            }
        }
    }
}
