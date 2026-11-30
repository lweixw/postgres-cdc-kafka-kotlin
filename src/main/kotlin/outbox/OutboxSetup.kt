package outbox

import java.sql.Connection
import java.sql.SQLException

/**
 * Idempotent provisioning of the publication and replication slot.
 *
 * The slot must exist before the first event is written: events emitted before the slot was
 * created are never streamed. Run [ensure] with createSlot = true once on the first deployment (later
 * starts without it), or let a DBA / migration tool create the objects (SQL in the README); the
 * publisher calls [verify] on every connect.
 *
 * Privileges: creating the slot needs the REPLICATION attribute (on RDS: `GRANT rds_replication TO <role>`);
 * creating the publication needs CREATE on the database.
 */
class OutboxSetup(private val config: OutboxConfig = OutboxConfig()) {

    /**
     * Creates the publication if missing and, only when [createSlot] is true, the slot. The connection must
     * not be in an open transaction. Safe to call from several instances starting at once: losing the
     * creation race counts as success.
     *
     * Creating the slot is opt-in on purpose: a slot that existed and is now gone (failover to a standby
     * without slot sync, or dropped by mistake) means events were lost. Recreating it silently would resume
     * streaming at the current position and hide that gap, so pass [createSlot] only for a first deployment.
     */
    fun ensure(connection: Connection, createSlot: Boolean = false) {
        val previousAutoCommit = connection.autoCommit
        // A logical slot cannot be created in a transaction that has performed writes; autocommit avoids that.
        connection.autoCommit = true
        try {
            checkWalLevel(connection)
            if (!publicationExists(connection)) {
                // pgoutput requires a publication; messages are sent regardless of its tables, so it stays empty.
                ignoreAlreadyExists { connection.createStatement().use { it.execute("CREATE PUBLICATION ${config.publication}") } }
            }
            if (!exists(connection, "SELECT 1 FROM pg_replication_slots WHERE slot_name = ?", config.slot)) {
                check(createSlot) {
                    "replication slot ${config.slot} does not exist. First deployment: create it with " +
                        "ensure(createSlot = true) / OUTBOX_CREATE_SLOT=true. If it existed before, events committed " +
                        "since it disappeared were lost (failover without slot sync, or slot dropped): see the " +
                        "'Slot missing' runbook in docs/operations.md before recreating it."
                }
                ignoreAlreadyExists {
                    connection.createStatement().use {
                        it.executeQuery(
                            "SELECT pg_create_logical_replication_slot('${config.slot}', 'pgoutput', false, false, true)"
                        ).close()
                    }
                }
            }
        } finally {
            connection.autoCommit = previousAutoCommit
        }
    }

    /** Fails fast on misconfiguration that would otherwise surface as silent event loss or stalls. */
    fun verify(connection: Connection) {
        checkWalLevel(connection)
        check(publicationExists(connection)) {
            "publication ${config.publication} does not exist"
        }
        connection.prepareStatement(
            "SELECT plugin, slot_type, failover, invalidation_reason FROM pg_replication_slots WHERE slot_name = ?"
        ).use { ps ->
            ps.setString(1, config.slot)
            ps.executeQuery().use { rs ->
                check(rs.next()) {
                    "replication slot ${config.slot} does not exist; if it existed before, events were lost: " +
                        "see the 'Slot missing' runbook in docs/operations.md"
                }
                check(rs.getString("slot_type") == "logical" && rs.getString("plugin") == "pgoutput") {
                    "slot ${config.slot} must be a logical slot using pgoutput"
                }
                val invalidation = rs.getString("invalidation_reason")
                check(invalidation == null) {
                    "slot ${config.slot} is invalidated ($invalidation); events since then are lost and the slot must be recreated"
                }
                check(rs.getBoolean("failover")) {
                    "slot ${config.slot} must be created with failover = true so it survives promotion of a standby"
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

    private fun publicationExists(connection: Connection) =
        exists(connection, "SELECT 1 FROM pg_publication WHERE pubname = ?", config.publication)

    /**
     * Two instances may both see an object missing and race to create it. The loser gets duplicate_object
     * (42710), or unique_violation (23505) for concurrent CREATE PUBLICATION; the object exists either way.
     */
    private fun ignoreAlreadyExists(create: () -> Unit) {
        try {
            create()
        } catch (e: SQLException) {
            if (e.sqlState != DUPLICATE_OBJECT && e.sqlState != UNIQUE_VIOLATION) throw e
        }
    }

    private fun exists(connection: Connection, sql: String, arg: String): Boolean =
        connection.prepareStatement(sql).use { ps ->
            ps.setString(1, arg)
            ps.executeQuery().use { it.next() }
        }

    private companion object {
        const val DUPLICATE_OBJECT = "42710"
        const val UNIQUE_VIOLATION = "23505"
    }
}
