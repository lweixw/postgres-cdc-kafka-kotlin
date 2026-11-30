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
    class Message(val transactional: Boolean, val prefix: String, val content: ByteArray) : Msg
    data object Other : Msg

    fun decode(buf: ByteBuffer): Msg = when (buf.get().toInt().toChar()) {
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
            val prefix = readCString(buf)
            val content = ByteArray(buf.getInt()).also { buf.get(it) }
            Message(transactional, prefix, content)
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
