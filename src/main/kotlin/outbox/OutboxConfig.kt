package outbox

/**
 * Names of the Postgres objects backing one outbox: a logical decoding message prefix, a
 * publication (pgoutput requires one; it may be empty) and a logical replication slot.
 * One slot = exactly one active publisher at a time. The slot is always created with
 * failover = true (PG17+) so it is synced to standbys that have sync_replication_slots enabled.
 */
data class OutboxConfig(
    /** Prefix passed to pg_logical_emit_message; the publisher ignores messages with other prefixes. */
    val prefix: String = "outbox",
    val publication: String = "outbox_pub",
    val slot: String = "outbox_slot",
    /**
     * Largest encoded event OutboxWriter accepts and the publisher reads; larger messages are skipped before
     * being copied. Keep it below the producer's `max.request.size` and the topic's `max.message.bytes`
     * (both 1 MiB by default): an event Kafka rejects is skipped by the publisher and never reaches Kafka.
     */
    val maxEventBytes: Int = 1_000_000,
    /**
     * Topics this outbox may publish to: exact names, or prefixes ending in `*` (`orders.*`). Any database
     * role can emit messages with the outbox prefix, so the publisher skips events for other topics; the
     * writer rejects them up front. Empty allows every topic.
     */
    val allowedTopics: Set<String> = emptySet(),
) {
    init {
        require(prefix.isNotEmpty()) { "prefix must not be empty" }
        require(PUBLICATION.matches(publication)) { "invalid publication name: $publication" }
        // Slot names may only contain lower case letters, numbers and underscore.
        require(SLOT.matches(slot)) { "invalid slot name: $slot" }
        require(maxEventBytes > 0) { "maxEventBytes must be positive" }
        require(allowedTopics.none { it.isEmpty() || it == "*" }) { "allowedTopics entries must not be empty or a bare *" }
    }

    internal fun isTopicAllowed(topic: String): Boolean =
        allowedTopics.isEmpty() || allowedTopics.any {
            if (it.endsWith("*")) topic.startsWith(it.dropLast(1)) else topic == it
        }

    private companion object {
        val PUBLICATION = Regex("[a-z_][a-z0-9_]{0,62}")
        val SLOT = Regex("[a-z0-9_]{1,63}")
    }
}
