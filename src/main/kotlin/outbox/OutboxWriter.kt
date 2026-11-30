package outbox

import java.sql.Connection

/**
 * Writes events into the WAL as part of the caller's transaction using
 * `pg_logical_emit_message(transactional => true, ...)`. Nothing is stored in a table: the message
 * becomes visible to logical decoding only if the transaction commits, and is discarded on rollback.
 */
class OutboxWriter(config: OutboxConfig = OutboxConfig()) {
    private val prefix = config.prefix

    fun write(connection: Connection, vararg events: OutboxEvent) = write(connection, events.asList())

    fun write(connection: Connection, events: List<OutboxEvent>) {
        if (events.isEmpty()) return
        check(!connection.autoCommit) { "OutboxWriter must be called inside a transaction (autoCommit=false)" }
        connection.prepareStatement("SELECT pg_logical_emit_message(true, ?, ?)").use { ps ->
            for (event in events) {
                ps.setString(1, prefix)
                ps.setBytes(2, event.encode())
                ps.executeQuery().close()
            }
        }
    }
}
