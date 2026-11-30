package outbox

import java.io.InputStream
import java.io.OutputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.CopyOnWriteArrayList

/**
 * TCP proxy that can silently stop forwarding: sockets stay open but every byte is dropped in both
 * directions. To both ends this looks like a dead host or a network partition (no FIN/RST).
 */
class BlackholeProxy(private val targetHost: String, private val targetPort: Int) : AutoCloseable {
    private val server = ServerSocket(0, 50, InetAddress.getLoopbackAddress())
    private val sockets = CopyOnWriteArrayList<Socket>()
    @Volatile private var blackholed = false

    val port: Int get() = server.localPort

    init {
        Thread({
            while (!server.isClosed) {
                val client = runCatching { server.accept() }.getOrNull() ?: break
                val upstream = Socket(targetHost, targetPort)
                sockets += client
                sockets += upstream
                pump(client.getInputStream(), upstream.getOutputStream())
                pump(upstream.getInputStream(), client.getOutputStream())
            }
        }, "proxy-accept").apply { isDaemon = true }.start()
    }

    fun blackhole() {
        blackholed = true
    }

    private fun pump(input: InputStream, output: OutputStream) {
        Thread({
            val buf = ByteArray(16 * 1024)
            runCatching {
                while (true) {
                    val n = input.read(buf)
                    if (n < 0) break
                    if (!blackholed) {
                        output.write(buf, 0, n)
                        output.flush()
                    }
                }
            }
        }, "proxy-pump").apply { isDaemon = true }.start()
    }

    override fun close() {
        server.close()
        sockets.forEach { runCatching { it.close() } }
    }
}
