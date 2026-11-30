package outbox

/**
 * Names of the Postgres objects backing one outbox: a logical decoding message prefix, a
 * publication (pgoutput requires one; it may be empty) and a logical replication slot.
 * One slot = exactly one active publisher at a time.
 */
data class OutboxConfig(
    /** Prefix passed to pg_logical_emit_message; the publisher ignores messages with other prefixes. */
    val prefix: String = "outbox",
    val publication: String = "outbox_pub",
    val slot: String = "outbox_slot",
    /**
     * Create the slot with failover = true (PG17+) so it is synced to standbys that have
     * sync_replication_slots enabled and survives promotion.
     */
    val slotFailover: Boolean = true,
) {
    init {
        require(prefix.isNotEmpty()) { "prefix must not be empty" }
        require(PUBLICATION.matches(publication)) { "invalid publication name: $publication" }
        // Slot names may only contain lower case letters, numbers and underscore.
        require(SLOT.matches(slot)) { "invalid slot name: $slot" }
    }

    private companion object {
        val PUBLICATION = Regex("[a-z_][a-z0-9_]{0,62}")
        val SLOT = Regex("[a-z0-9_]{1,63}")
    }
}
