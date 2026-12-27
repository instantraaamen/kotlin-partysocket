package io.github.instantraaamen.partysocket

import java.io.IOException
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import okhttp3.Request

internal class FakeConnection : WebSocketConnection {
    val sent = CopyOnWriteArrayList<WebSocketMessage>()
    @Volatile var closeCode: Int? = null
    private val incoming = Channel<WebSocketMessage>(Channel.UNLIMITED)

    override fun send(message: WebSocketMessage) {
        sent.add(message)
    }

    override suspend fun receive(): WebSocketMessage {
        val result = incoming.receiveCatching()
        return result.getOrNull() ?: throw result.exceptionOrNull() ?: WebSocketCloseException(1006)
    }

    override fun close(code: Int, reason: String?) {
        closeCode = code
        incoming.close(WebSocketCloseException(code, reason))
    }

    // What the server does.
    fun deliver(text: String) {
        incoming.trySend(WebSocketMessage.Text(text))
    }

    fun serverClose(code: Int, reason: String? = null) {
        incoming.close(WebSocketCloseException(code, reason))
    }

    fun breakConnection() {
        incoming.close(IOException("network connection lost"))
    }
}

internal class FakeTransport(vararg outcomes: Outcome) : WebSocketTransport {
    sealed interface Outcome {
        class Open(val connection: FakeConnection = FakeConnection()) : Outcome
        class Refuse(val status: Int? = null, val retryAfter: Duration? = null) : Outcome
        data object Hang : Outcome

        /** Ignores the cancellation, and returns a connection that opened after it. */
        class OpenAfterCancellation(val connection: FakeConnection) : Outcome
    }

    private val outcomes = ArrayDeque(outcomes.toList())
    val requests = CopyOnWriteArrayList<Request>()
    val pingIntervals = CopyOnWriteArrayList<Duration?>()

    /** Once the scripted outcomes run out, every further attempt hangs. */
    override suspend fun connect(request: Request, pingInterval: Duration?): WebSocketConnection {
        requests.add(request)
        pingIntervals.add(pingInterval)
        when (val outcome = synchronized(outcomes) { outcomes.removeFirstOrNull() } ?: Outcome.Hang) {
            is Outcome.Open -> return outcome.connection
            is Outcome.Refuse -> throw WebSocketHandshakeException(outcome.status, outcome.retryAfter)
            Outcome.Hang -> awaitCancellation()
            is Outcome.OpenAfterCancellation -> {
                try {
                    awaitCancellation()
                } catch (_: kotlinx.coroutines.CancellationException) {
                    return outcome.connection
                }
            }
        }
    }
}

/** Returns at once for most delays and records them. Delays listed in `hanging` never elapse. */
internal class FakeSleeper(private val hanging: Set<Duration>) {
    val delays = CopyOnWriteArrayList<Duration>()

    /** Without the time limit of the handshake and the uptime. */
    val backoff: List<Duration> get() = delays.filter { it != timeout && it != uptime }

    suspend fun sleep(duration: Duration) {
        delays.add(duration)
        if (duration in hanging) awaitCancellation() else yield()
    }
}

/** Collects the events of a socket. */
internal class EventLog(socket: ReconnectingWebSocket, scope: CoroutineScope) {
    val entries = CopyOnWriteArrayList<String>()

    /** `isReconnection` of every `Open` event, in order. */
    val openIsReconnection = CopyOnWriteArrayList<Boolean>()

    init {
        val events = socket.events
        scope.launch {
            events.collect { event ->
                if (event is WebSocketEvent.Open) openIsReconnection.add(event.isReconnection)
                entries.add(describe(event))
            }
        }
    }

    companion object {
        fun describe(event: WebSocketEvent): String = when (event) {
            is WebSocketEvent.Open -> "open"
            is WebSocketEvent.Message -> when (val message = event.message) {
                is WebSocketMessage.Text -> "message:${message.text}"
                is WebSocketMessage.Binary -> "data:${message.bytes.size}"
            }
            is WebSocketEvent.Disconnected -> {
                val cause = when (val disconnection = event.disconnection) {
                    is Disconnection.HandshakeFailed -> "handshake(${disconnection.statusCode})"
                    Disconnection.ConnectionTimedOut -> "timeout"
                    is Disconnection.Closed -> "closed(${disconnection.code})"
                    is Disconnection.Failed -> "failed"
                }
                "disconnected:$cause:${if (event.willReconnect) "retry" else "stop"}"
            }
        }
    }
}

internal val timeout = 4.seconds
internal val uptime = 5.seconds
internal val startClosed = ReconnectionOptions(startClosed = true)
internal val exampleRequest: Request get() = Request.Builder().url("https://example.com/parties/main/room").build()

internal fun texts(vararg texts: String): List<WebSocketMessage> = texts.map { WebSocketMessage.Text(it) }

internal data class SocketFixture(val socket: ReconnectingWebSocket, val sleeper: FakeSleeper, val log: EventLog)

/** A socket that starts closed, so that the test can subscribe before anything happens. */
internal fun TestScope.makeSocket(
    transport: WebSocketTransport,
    hanging: Set<Duration> = setOf(timeout, uptime),
    options: ReconnectionOptions = startClosed,
    shouldReconnect: ReconnectionPolicy = { ReconnectionDecision.Reconnect },
): SocketFixture {
    val sleeper = FakeSleeper(hanging)
    val socket = ReconnectingWebSocket(
        backgroundScope, options, transport, shouldReconnect, sleep = sleeper::sleep,
        makeRequest = { AddressedRequest(exampleRequest, 0) },
    )
    return SocketFixture(socket, sleeper, EventLog(socket, backgroundScope))
}

/** Polls until the condition holds, for tests that use a real network. */
internal suspend fun eventually(condition: () -> Boolean): Unit = withTimeout(5.seconds) {
    while (!condition()) delay(5.milliseconds)
}
