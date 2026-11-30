package outbox

import java.sql.Connection

/**
 * Writes events into the WAL as part of the caller's transaction using
 * `pg_logical_emit_message(transactional => true, ...)`. Nothing is stored in a table: the message
 * becomes visible to logical decoding only if the transaction commits, and is discarded on rollback.
 */
class OutboxWriter(private val config: OutboxConfig = OutboxConfig()) {

    fun write(connection: Connection, vararg events: OutboxEvent) = write(connection, events.asList())

    /** Emits all [events] in one round trip, in list order. */
    fun write(connection: Connection, events: List<OutboxEvent>) {
        if (events.isEmpty()) return
        check(!connection.autoCommit) { "OutboxWriter must be called inside a transaction (autoCommit=false)" }
        val envelopes = events.map { event ->
            require(config.isTopicAllowed(event.topic)) { "topic ${event.topic} is not in allowedTopics" }
            event.encode().also {
                require(it.size <= config.maxEventBytes) {
                    "event ${event.id} is ${it.size} bytes, above maxEventBytes=${config.maxEventBytes}"
                }
            }
        }
        connection.prepareStatement(
            "SELECT pg_logical_emit_message(true, ?, m) FROM unnest(?::bytea[]) WITH ORDINALITY AS t(m, i) ORDER BY i"
        ).use { ps ->
            ps.setString(1, config.prefix)
            ps.setArray(2, connection.createArrayOf("bytea", envelopes.toTypedArray()))
            ps.executeQuery().close()
        }
    }
}
