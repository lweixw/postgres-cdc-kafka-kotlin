package outbox

import org.junit.jupiter.api.Test
import java.util.Properties
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class OutboxPublisherTest {

    @Test
    fun `start after close throws instead of streaming`() {
        // A shutdown hook may close a publisher before main reaches its start(); that start must not run.
        val publisher = OutboxPublisher("jdbc:postgresql://unused/db", Properties(), Properties())
        publisher.close()
        val e = assertFailsWith<IllegalStateException> { publisher.start() }
        assertEquals("publisher is closed", e.message)
    }
}
