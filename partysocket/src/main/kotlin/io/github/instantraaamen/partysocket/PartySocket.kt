package io.github.instantraaamen.partysocket

import java.io.IOException
import java.util.logging.Logger
import kotlin.coroutines.resumeWithException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.suspendCancellableCoroutine
import okhttp3.Call
import okhttp3.Callback
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response

/**
 * A client for [PartyKit](https://github.com/cloudflare/partykit) and PartyServer rooms.
 *
 * ```kotlin
 * val socket = PartySocket(PartySocketOptions(host = "party.example.com", room = "lobby"), scope)
 * socket.send("hello")
 * socket.events.collect { event -> ... }
 * ```
 *
 * This is an unofficial client. It speaks plain WebSocket and adds reconnection, so it also works
 * against any other WebSocket server through [ReconnectingWebSocket].
 *
 * @param options Where the party lives and how to reconnect to it.
 * @param scope Where the socket runs. Cancelling it closes the connection for good.
 * @param transport What opens the connections.
 * @param shouldReconnect Called after every disconnection that this client did not ask for. The
 *   default always reconnects.
 */
public class PartySocket(
    options: PartySocketOptions,
    scope: CoroutineScope,
    transport: WebSocketTransport = OkHttpWebSocketTransport(),
    shouldReconnect: ReconnectionPolicy = { ReconnectionDecision.Reconnect },
) {
    /**
     * The destination goes up when the options lead somewhere else, so that a message is not
     * delivered to a room it was not meant for.
     */
    private class State(val options: PartySocketOptions, val destination: Int)

    @Volatile private var state = State(options, destination = 0)

    init {
        warnAboutNames(options)
    }

    /** The reconnecting socket underneath. */
    public val socket: ReconnectingWebSocket = ReconnectingWebSocket(
        scope = scope,
        options = options.reconnection,
        transport = transport,
        shouldReconnect = shouldReconnect,
        destination = { state.destination },
        makeRequest = {
            val current = state
            AddressedRequest(current.options.makeRequest(), current.destination)
        },
    )

    /** The connection id, sent to the server as `_pk`. */
    public val id: String get() = state.options.id

    /** The room this socket connects to. */
    public val room: String get() = state.options.room

    /** The party this socket connects to. */
    public val party: String get() = state.options.party

    /**
     * The URL of the room, without the query, or `null` when the options do not form one. The same as
     * `roomUrl` in PartySocket for JavaScript.
     */
    public val roomUrl: String?
        get() = try {
            state.options.roomUrl()
        } catch (_: IllegalArgumentException) {
            null
        }

    /**
     * Changes where the socket connects to.
     *
     * The change applies to the next connection attempt. Call [reconnect] to move an open socket over
     * at once:
     *
     * ```kotlin
     * socket.updateProperties { it.copy(room = "another-room") }
     * socket.reconnect()
     * ```
     *
     * A message only goes where the options led when it was sent. Messages that are still waiting when
     * the address or the id changes are dropped at the next connection; take them out first with
     * [drainQueuedMessages] to send them again. Messages sent after the change wait for the next
     * connection, also while the old one is still open.
     *
     * Changes to [PartySocketOptions.reconnection] are ignored; the reconnection options are fixed when
     * the socket is created.
     */
    public fun updateProperties(update: (PartySocketOptions) -> PartySocketOptions) {
        val updated = synchronized(this) {
            val previous = state
            val options = update(previous.options)
            val hasMoved = options.destination != previous.options.destination
            state = State(options, if (hasMoved) previous.destination + 1 else previous.destination)
            options
        }
        warnAboutNames(updated)
    }

    /** The socket's events. See [ReconnectingWebSocket.events]. */
    public val events: Flow<WebSocketEvent> get() = socket.events

    /** Sends a text message. See [ReconnectingWebSocket.send]. */
    public fun send(text: String): Unit = socket.send(text)

    /** Sends a message. See [ReconnectingWebSocket.send]. */
    public fun send(message: WebSocketMessage): Unit = socket.send(message)

    /** Starts connecting. See [ReconnectingWebSocket.connect]. */
    public fun connect(): Unit = socket.connect()

    /** Closes the connection, if any, and connects again from scratch. */
    public fun reconnect(code: Int = 1000, reason: String? = null): Unit = socket.reconnect(code, reason)

    /** Closes the connection and stops reconnecting. */
    public fun close(code: Int = 1000, reason: String? = null): Unit = socket.close(code, reason)

    /**
     * Removes and returns the messages that are waiting for a connection. See
     * [ReconnectingWebSocket.drainQueuedMessages].
     */
    public suspend fun drainQueuedMessages(): List<WebSocketMessage> = socket.drainQueuedMessages()

    public companion object {
        private val logger = Logger.getLogger(PartySocket::class.java.name)

        private fun warnAboutNames(options: PartySocketOptions) = options.nameWarnings.forEach(logger::warning)

        /**
         * Sends an HTTP request to a party, addressed the same way as a socket.
         *
         * ```kotlin
         * PartySocket.fetch(PartyFetchOptions(host = "party.example.com", room = "lobby")) {
         *     post(body)
         * }.use { response -> ... }
         * ```
         *
         * @param options Where the party lives.
         * @param client Performs the request. The default has no cache and no cookies.
         * @param configure Adjusts the request before it is sent, for example its method and body.
         * @return The response. The caller closes it.
         */
        public suspend fun fetch(
            options: PartyFetchOptions,
            client: OkHttpClient = defaultClient,
            configure: Request.Builder.() -> Unit = {},
        ): Response {
            val call = client.newCall(options.makeRequest().newBuilder().apply(configure).build())
            return suspendCancellableCoroutine { continuation ->
                continuation.invokeOnCancellation { call.cancel() }
                call.enqueue(object : Callback {
                    override fun onResponse(call: Call, response: Response) =
                        continuation.resume(response) { _, _, _ -> response.close() }

                    override fun onFailure(call: Call, e: IOException) = continuation.resumeWithException(e)
                })
            }
        }
    }
}
