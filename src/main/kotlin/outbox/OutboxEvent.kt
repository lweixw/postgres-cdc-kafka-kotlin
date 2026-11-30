package outbox

import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.util.UUID

/**
 * An event to publish. [key] decides the Kafka partition; events with the same key stay ordered.
 * [id] is sent as the `outbox-id` Kafka header so consumers can de-duplicate (delivery is at-least-once).
 */
class OutboxEvent(
    val topic: String,
    val key: ByteArray?,
    val payload: ByteArray,
    val headers: Map<String, ByteArray> = emptyMap(),
    val id: UUID = UUID.randomUUID(),
) {
    /**
     * Binary envelope stored as the logical decoding message content:
     * version:u8, id:2×i64, topic:utf, key:i32 len (-1 = null) + bytes,
     * headerCount:i32, (name:utf, value:i32 len + bytes)*, payload:i32 len + bytes.
     */
    fun encode(): ByteArray {
        val bytes = ByteArrayOutputStream(64 + payload.size)
        DataOutputStream(bytes).use { out ->
            out.writeByte(VERSION)
            out.writeLong(id.mostSignificantBits)
            out.writeLong(id.leastSignificantBits)
            out.writeUTF(topic)
            writeBytes(out, key)
            out.writeInt(headers.size)
            for ((name, value) in headers) {
                out.writeUTF(name)
                writeBytes(out, value)
            }
            writeBytes(out, payload)
        }
        return bytes.toByteArray()
    }

    companion object {
        private const val VERSION = 1

        fun decode(bytes: ByteArray): OutboxEvent {
            val input = DataInputStream(bytes.inputStream())
            val version = input.readUnsignedByte()
            require(version == VERSION) { "unsupported outbox envelope version $version" }
            val id = UUID(input.readLong(), input.readLong())
            val topic = input.readUTF()
            val key = readBytes(input)
            val headers = LinkedHashMap<String, ByteArray>()
            repeat(input.readInt()) { headers[input.readUTF()] = readBytes(input)!! }
            val payload = readBytes(input)!!
            return OutboxEvent(topic, key, payload, headers, id)
        }

        private fun writeBytes(out: DataOutputStream, value: ByteArray?) {
            if (value == null) {
                out.writeInt(-1)
            } else {
                out.writeInt(value.size)
                out.write(value)
            }
        }

        private fun readBytes(input: DataInputStream): ByteArray? {
            val len = input.readInt()
            return if (len < 0) null else ByteArray(len).also { input.readFully(it) }
        }
    }
}
