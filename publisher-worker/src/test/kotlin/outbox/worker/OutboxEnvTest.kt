package outbox.worker

import org.junit.jupiter.api.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class OutboxEnvTest {

    @Test
    fun `single outbox from the original variables`() {
        val config = outboxConfigs(
            mapOf("OUTBOX_PREFIX" to "orders", "OUTBOX_SLOT" to "orders_outbox", "OUTBOX_ALLOWED_TOPICS" to "orders.events, audit.*"),
        ).single()
        assertEquals("orders", config.prefix)
        assertEquals("orders_outbox", config.slot)
        assertEquals("outbox_pub", config.publication)
        assertEquals(setOf("orders.events", "audit.*"), config.allowedTopics)
    }

    @Test
    fun `several outboxes with defaults and overrides`() {
        val configs = outboxConfigs(
            mapOf(
                "OUTBOX_NAMES" to "orders, payments",
                "OUTBOX_PUBLICATION" to "shared_pub",
                "OUTBOX_ORDERS_ALLOWED_TOPICS" to "orders.events",
                "OUTBOX_PAYMENTS_PREFIX" to "pay",
                "OUTBOX_PAYMENTS_SLOT" to "pay_slot",
                "OUTBOX_PAYMENTS_ALLOWED_TOPICS" to "payments.events",
            ),
        )
        assertEquals(listOf("orders", "pay"), configs.map { it.prefix })
        assertEquals(listOf("orders_outbox", "pay_slot"), configs.map { it.slot })
        assertEquals(listOf("shared_pub", "shared_pub"), configs.map { it.publication })
        assertEquals(listOf(setOf("orders.events"), setOf("payments.events")), configs.map { it.allowedTopics })
    }

    @Test
    fun `shared slot is rejected`() = assertRejected(
        "share a slot", "OUTBOX_NAMES" to "a,b", "OUTBOX_A_SLOT" to "s", "OUTBOX_B_SLOT" to "s",
    )

    @Test
    fun `shared prefix is rejected`() = assertRejected(
        "share a prefix", "OUTBOX_NAMES" to "a,b", "OUTBOX_A_PREFIX" to "p", "OUTBOX_B_PREFIX" to "p",
    )

    @Test
    fun `duplicate names are rejected`() = assertRejected("duplicates", "OUTBOX_NAMES" to "a,a")

    @Test
    fun `invalid name is rejected`() = assertRejected("invalid outbox name", "OUTBOX_NAMES" to "Orders-1")

    @Test
    fun `empty names are rejected`() = assertRejected("empty", "OUTBOX_NAMES" to " , ")

    @Test
    fun `name clashing with a worker variable is rejected`() =
        assertRejected("clashes", "OUTBOX_NAMES" to "create", "OUTBOX_CREATE_SLOT" to "true")

    @Test
    fun `single-outbox variables are rejected with OUTBOX_NAMES`() =
        assertRejected("OUTBOX_ALLOWED_TOPICS", "OUTBOX_NAMES" to "orders", "OUTBOX_ALLOWED_TOPICS" to "orders.events")

    @Test
    fun `mistyped per-outbox variable is rejected`() =
        assertRejected("OUTBOX_ORDER_ALLOWED_TOPICS", "OUTBOX_NAMES" to "orders", "OUTBOX_ORDER_ALLOWED_TOPICS" to "orders.events")

    @Test
    fun `per-outbox variables without OUTBOX_NAMES are rejected`() =
        assertRejected("OUTBOX_ORDERS_SLOT", "OUTBOX_ORDERS_SLOT" to "orders_outbox")

    @Test
    fun `unrelated OUTBOX_ variables are ignored`() {
        val config = outboxConfigs(mapOf("OUTBOX_SERVICE_HOST" to "10.0.0.1", "OUTBOX_PORT" to "tcp://10.0.0.1:80")).single()
        assertEquals("outbox_slot", config.slot)
    }

    private fun assertRejected(message: String, vararg env: Pair<String, String>) {
        val e = assertFailsWith<IllegalArgumentException> { outboxConfigs(mapOf(*env)) }
        assertContains(e.message.orEmpty(), message)
    }
}
