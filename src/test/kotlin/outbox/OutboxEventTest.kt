package outbox

import org.junit.jupiter.api.Test
import java.nio.ByteBuffer
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class OutboxEventTest {

    @Test
    fun `envelope round-trips`() {
        val event = OutboxEvent("orders.events", "k".toByteArray(), "p".toByteArray(), mapOf("trace" to "t".toByteArray()))
        val decoded = OutboxEvent.decode(event.encode())
        assertEquals(event.id, decoded.id)
        assertEquals(event.topic, decoded.topic)
        assertContentEquals(event.key, decoded.key)
        assertContentEquals(event.payload, decoded.payload)
        assertContentEquals(event.headers["trace"], decoded.headers["trace"])
    }

    @Test
    fun `crafted length is rejected instead of allocating`() {
        // Any database role can emit this: version, id, topic "t", then a key length of Int.MAX_VALUE.
        val crafted = ByteBuffer.allocate(1 + 16 + 3 + 4)
            .put(1).putLong(1).putLong(2).putShort(1).put('t'.code.toByte()).putInt(Int.MAX_VALUE)
            .array()
        assertFailsWith<IllegalArgumentException> { OutboxEvent.decode(crafted) }
    }

    @Test
    fun `truncated and trailing envelopes are rejected`() {
        val valid = OutboxEvent("t", null, "p".toByteArray()).encode()
        assertFailsWith<Exception> { OutboxEvent.decode(valid.copyOf(valid.size - 1)) }
        assertFailsWith<IllegalArgumentException> { OutboxEvent.decode(valid + 0) }
    }

    @Test
    fun `allowedTopics matches exact names and prefixes`() {
        val config = OutboxConfig(allowedTopics = setOf("orders.events", "audit.*"))
        assertEquals(true, config.isTopicAllowed("orders.events"))
        assertEquals(true, config.isTopicAllowed("audit.login"))
        assertEquals(false, config.isTopicAllowed("orders.events.v2"))
        assertEquals(false, config.isTopicAllowed("payments"))
        assertEquals(true, OutboxConfig().isTopicAllowed("anything"))
    }

    @Test
    fun `invalid topic and reserved header are rejected at write time`() {
        assertFailsWith<IllegalArgumentException> { OutboxEvent("bad topic!", null, ByteArray(0)) }
        assertFailsWith<IllegalArgumentException> { OutboxEvent("..", null, ByteArray(0)) }
        assertFailsWith<IllegalArgumentException> {
            OutboxEvent("t", null, ByteArray(0), mapOf(OutboxPublisher.ID_HEADER to ByteArray(0)))
        }
    }
}
