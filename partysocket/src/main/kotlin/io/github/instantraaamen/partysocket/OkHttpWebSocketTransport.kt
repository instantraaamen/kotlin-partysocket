package io.github.instantraaamen.partysocket

import java.io.IOException
import kotlin.coroutines.resumeWithException
import kotlin.time.Duration
import kotlin.time.toJavaDuration
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.suspendCancellableCoroutine
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString

/** The client used unless another one is given. It has no cache and no cookies. */
internal val defaultClient: OkHttpClient by lazy { OkHttpClient() }

/**
 * A transport backed by OkHttp.
 *
 * Redirects are not followed, whatever [client] says, as in a browser: the header fields and every
 * message would go to a host the app did not choose. The attempt fails with the status of the
 * redirect.
 *
 * @param client Performs the connections. Pass the client of your app to share its threads, and its
 *   certificate pinner or proxy. Its own `pingInterval` is not used.
 */
public class OkHttpWebSocketTransport(client: OkHttpClient) : WebSocketTransport {
    /** Uses a client of its own, shared by every transport that is created this way. */
    public constructor() : this(defaultClient)

    private val client = client.newBuilder().followRedirects(false).followSslRedirects(false).build()

    override suspend fun connect(request: Request, pingInterval: Duration?): WebSocketConnection {
        // A derived client shares its threads and connections with the original.
        val client = client.newBuilder().pingInterval((pingInterval ?: Duration.ZERO).toJavaDuration()).build()
        return suspendCancellableCoroutine { continuation ->
            val connection = OkHttpWebSocketConnection()
            val socket = client.newWebSocket(request, object : WebSocketListener() {
                @Volatile private var opened = false

                override fun onOpen(webSocket: WebSocket, response: Response) {
                    opened = true
                    connection.socket = webSocket
                    // Cancelled at the same moment: nobody will read from the connection or close it.
                    continuation.resume(connection) { _, _, _ -> webSocket.cancel() }
                }

                override fun onMessage(webSocket: WebSocket, text: String) = connection.received(WebSocketMessage.Text(text))

                override fun onMessage(webSocket: WebSocket, bytes: ByteString) =
                    connection.received(WebSocketMessage.Binary(bytes))

                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                    connection.ended(WebSocketCloseException(code, reason.ifEmpty { null }))
                    // OkHttp keeps the connection until the close has been answered.
                    webSocket.close(1000, null)
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    if (opened) {
                        connection.ended(t as? Exception ?: IOException(t))
                    } else if (continuation.isActive) {
                        val retryAfter = WebSocketHandshakeException.retryAfter(response?.header("Retry-After"))
                        continuation.resumeWithException(WebSocketHandshakeException(response?.code, retryAfter, t))
                    }
                }
            })
            continuation.invokeOnCancellation { socket.cancel() }
        }
    }
}

private class OkHttpWebSocketConnection : WebSocketConnection {
    /** Set before the connection is handed out. */
    @Volatile lateinit var socket: WebSocket

    // The socket takes messages out at once and puts them where `maxUnreadBytes` applies.
    private val incoming = Channel<WebSocketMessage>(Channel.UNLIMITED)

    fun received(message: WebSocketMessage) {
        incoming.trySend(message)
    }

    /** The first cause stays. Messages that arrived before it can still be read. */
    fun ended(cause: Exception) {
        incoming.close(cause)
    }

    override fun send(message: WebSocketMessage) {
        when (message) {
            is WebSocketMessage.Text -> socket.send(message.text)
            is WebSocketMessage.Binary -> socket.send(message.bytes)
        }
    }

    override suspend fun receive(): WebSocketMessage {
        val result = incoming.receiveCatching()
        return result.getOrNull() ?: throw result.exceptionOrNull() ?: WebSocketCloseException(1006)
    }

    override fun close(code: Int, reason: String?) {
        ended(WebSocketCloseException(code, reason))
        try {
            socket.close(code, reason)
        } catch (_: IllegalArgumentException) {
            // A code that must not be sent, such as 1006, or a reason that is too long.
            socket.close(1000, null)
        }
    }
}
