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
    init {
        // Validated at write time, so the business transaction fails instead of the publisher skipping the event.
        // The name may come from an untrusted envelope: never echo it raw into logs (control characters, size).
        require(TOPIC.matches(topic) && topic != "." && topic != "..") {
            "invalid Kafka topic name: ${topic.take(100).replace(Regex("[^\\x20-\\x7e]"), "?")}"
        }
        require(OutboxPublisher.ID_HEADER !in headers) { "header ${OutboxPublisher.ID_HEADER} is reserved" }
    }

    /**
     * Binary envelope stored as the logical decoding message content:
     * version:u8, id:2×i64, topic:utf, key:i32 len (-1 = null) + bytes,
     * headerCount:i32, (name:utf, value:i32 len + bytes)*, payload:i32 len + bytes.
     */
    internal fun encode(): ByteArray {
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

    internal companion object {
        private const val VERSION = 1
        private val TOPIC = Regex("[a-zA-Z0-9._-]{1,249}")

        /**
         * Any database role can emit a message with the outbox prefix, so the envelope is untrusted input:
         * every length is checked against the bytes actually present before allocating.
         */
        fun decode(bytes: ByteArray): OutboxEvent {
            val input = DataInputStream(bytes.inputStream())
            val version = input.readUnsignedByte()
            require(version == VERSION) { "unsupported outbox envelope version $version" }
            val id = UUID(input.readLong(), input.readLong())
            val topic = input.readUTF()
            val key = readBytes(input)
            val headerCount = input.readInt()
            require(headerCount in 0..input.available()) { "invalid header count $headerCount" }
            val headers = LinkedHashMap<String, ByteArray>()
            repeat(headerCount) { headers[input.readUTF()] = requireNotNull(readBytes(input)) { "null header value" } }
            val payload = requireNotNull(readBytes(input)) { "null payload" }
            require(input.available() == 0) { "trailing bytes in outbox envelope" }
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
            if (len == -1) return null
            require(len in 0..input.available()) { "invalid length $len" }
            return ByteArray(len).also { input.readFully(it) }
        }
    }
}
