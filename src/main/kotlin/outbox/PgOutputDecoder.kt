package outbox

import java.nio.ByteBuffer

/**
 * Decodes the subset of pgoutput (protocol version 1, streaming off) the outbox needs:
 * Begin, Commit and logical decoding Message. Everything else (Relation, Insert, ...) is ignored,
 * so adding tables to the publication does not break the publisher.
 *
 * Formats: https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html
 */
internal object PgOutputDecoder {

    sealed interface Msg
    data object Begin : Msg
    /** [endLsn] is the end LSN of the transaction; it is what gets confirmed to the slot. */
    data class Commit(val endLsn: Long) : Msg
    class Message(val content: ByteArray) : Msg
    /** An outbox message that must be skipped; its content is never copied. */
    class Rejected(val reason: String) : Msg
    data object Other : Msg

    /**
     * Logical decoding messages are sent to every slot regardless of publication, so messages of other
     * outboxes on the same database arrive here too; those (prefix != [prefix]) decode to [Other]
     * without copying their content. Any role can emit with the outbox prefix, so non-transactional
     * messages and messages above [maxContentBytes] are rejected before their content is copied.
     */
    fun decode(buf: ByteBuffer, prefix: String, maxContentBytes: Int): Msg = when (buf.get().toInt().toChar()) {
        'B' -> Begin
        'C' -> {
            buf.get() // flags, unused
            buf.getLong() // commit LSN
            Commit(endLsn = buf.getLong())
        }
        'M' -> {
            // Protocol v1: no xid field (only present for streamed transactions in v2+).
            val transactional = buf.get().toInt() == 1
            buf.getLong() // message LSN
            when {
                readCString(buf) != prefix -> Other
                !transactional -> Rejected("non-transactional message")
                else -> {
                    val length = buf.getInt()
                    if (length > maxContentBytes) {
                        Rejected("message of $length bytes exceeds maxEventBytes")
                    } else {
                        Message(ByteArray(length).also { buf.get(it) })
                    }
                }
            }
        }
        else -> Other
    }

    private fun readCString(buf: ByteBuffer): String {
        val start = buf.position()
        while (buf.get() != 0.toByte()) Unit
        val bytes = ByteArray(buf.position() - start - 1)
        buf.get(start, bytes)
        return String(bytes, Charsets.UTF_8)
    }
}
