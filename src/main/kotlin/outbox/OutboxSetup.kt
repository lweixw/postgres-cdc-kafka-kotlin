package outbox

import java.sql.Connection

/**
 * Idempotent provisioning of the publication and replication slot.
 *
 * The slot must exist before the first event is written: events emitted before the slot was
 * created are never streamed. Run [ensure] at deploy/startup time, or let a DBA / migration tool
 * create the objects (see [publicationDdl] and [slotSql]); the publisher calls [verify] on start.
 *
 * Privileges: creating the slot needs the REPLICATION attribute (on RDS: `GRANT rds_replication TO <role>`).
 */
class OutboxSetup(private val config: OutboxConfig = OutboxConfig()) {

    /** pgoutput requires at least one publication. Messages are sent regardless of its tables, so it stays empty. */
    fun publicationDdl(): String = "CREATE PUBLICATION ${config.publication}"

    fun slotSql(): String =
        "SELECT pg_create_logical_replication_slot('${config.slot}', 'pgoutput', false, false, ${config.slotFailover})"

    /** Creates publication and slot if missing. The connection must not be in an open transaction. */
    fun ensure(connection: Connection) {
        val previousAutoCommit = connection.autoCommit
        // A logical slot cannot be created in a transaction that has performed writes; autocommit avoids that.
        connection.autoCommit = true
        try {
            checkWalLevel(connection)
            if (!exists(connection, "SELECT 1 FROM pg_publication WHERE pubname = ?", config.publication)) {
                connection.createStatement().use { it.execute(publicationDdl()) }
            }
            if (!exists(connection, "SELECT 1 FROM pg_replication_slots WHERE slot_name = ?", config.slot)) {
                connection.createStatement().use { it.executeQuery(slotSql()).close() }
            }
        } finally {
            connection.autoCommit = previousAutoCommit
        }
    }

    /** Fails fast on misconfiguration that would otherwise surface as silent event loss or stalls. */
    fun verify(connection: Connection) {
        checkWalLevel(connection)
        check(exists(connection, "SELECT 1 FROM pg_publication WHERE pubname = ?", config.publication)) {
            "publication ${config.publication} does not exist"
        }
        connection.prepareStatement(
            "SELECT plugin, slot_type, failover, invalidation_reason FROM pg_replication_slots WHERE slot_name = ?"
        ).use { ps ->
            ps.setString(1, config.slot)
            ps.executeQuery().use { rs ->
                check(rs.next()) { "replication slot ${config.slot} does not exist" }
                check(rs.getString("slot_type") == "logical" && rs.getString("plugin") == "pgoutput") {
                    "slot ${config.slot} must be a logical slot using pgoutput"
                }
                val invalidation = rs.getString("invalidation_reason")
                check(invalidation == null) {
                    "slot ${config.slot} is invalidated ($invalidation); events since then are lost and the slot must be recreated"
                }
                check(rs.getBoolean("failover") == config.slotFailover) {
                    "slot ${config.slot} failover=${rs.getBoolean("failover")} but config expects ${config.slotFailover}"
                }
            }
        }
    }

    private fun checkWalLevel(connection: Connection) {
        connection.createStatement().use { st ->
            st.executeQuery("SHOW wal_level").use { rs ->
                rs.next()
                check(rs.getString(1) == "logical") {
                    "wal_level must be 'logical' (on RDS set rds.logical_replication = 1 and reboot)"
                }
            }
        }
    }

    private fun exists(connection: Connection, sql: String, arg: String): Boolean =
        connection.prepareStatement(sql).use { ps ->
            ps.setString(1, arg)
            ps.executeQuery().use { it.next() }
        }
}
