package io.github.instantraaamen.partysocket

import java.lang.ref.WeakReference
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Logger
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.cancellation.CancellationException
import kotlin.random.Random
import kotlin.time.Duration
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.selects.select
import okhttp3.Request

/**
 * Decides what to do after a disconnection. It may suspend, for example to refresh a token after the
 * server answered 401, before the next attempt is made. The socket stops when it throws.
 */
public typealias ReconnectionPolicy = suspend (Disconnection) -> ReconnectionDecision

/** A request and the number of the destination it leads to. */
internal class AddressedRequest(val request: Request, val destination: Int)

/**
 * A WebSocket that reconnects on its own.
 *
 * ```kotlin
 * val socket = ReconnectingWebSocket(scope) { Request.Builder().url(url).build() }
 * socket.events.collect { event ->
 *     if (event is WebSocketEvent.Message) handle(event.message)
 * }
 * ```
 *
 * The request is built again for every attempt, so a token that has expired in the meantime can be
 * refreshed there.
 *
 * [connect], [send], [close] and the other controls return at once and can be called from any thread.
 * They take effect in the order they were called.
 *
 * Everything the socket does runs in [scope]. Cancelling the scope closes the connection for good.
 */
public class ReconnectingWebSocket internal constructor(
    private val scope: CoroutineScope,
    private val options: ReconnectionOptions,
    private val transport: WebSocketTransport,
    private val shouldReconnect: ReconnectionPolicy,
    private val makeRequest: suspend () -> AddressedRequest,
    private val sleep: suspend (Duration) -> Unit = { delay(it) },
    private val random: (ClosedFloatingPointRange<Double>) -> Double = ::uniform,
    /** The number of the destination that messages sent now are meant for. */
    private val destination: () -> Int = { 0 },
) {
    /**
     * Creates a socket and, unless [ReconnectionOptions.startClosed] is set, starts connecting.
     *
     * @param scope Where the socket runs.
     * @param options How to reconnect.
     * @param transport What opens the connections.
     * @param shouldReconnect Called after every disconnection that this client did not ask for. The
     *   default always reconnects.
     * @param request Builds the request for each attempt.
     */
    public constructor(
        scope: CoroutineScope,
        options: ReconnectionOptions = ReconnectionOptions(),
        transport: WebSocketTransport = OkHttpWebSocketTransport(),
        shouldReconnect: ReconnectionPolicy = { ReconnectionDecision.Reconnect },
        request: suspend () -> Request,
    ) : this(scope, options, transport, shouldReconnect, makeRequest = { AddressedRequest(request(), 0) })

    public enum class ReadyState { CONNECTING, OPEN, CLOSED }

    @Volatile public var readyState: ReadyState = ReadyState.CLOSED
        private set

    /** How many attempts in a row have failed. */
    public val retryCount: Int get() = attempt.coerceAtLeast(0)

    /** Everything below is only touched here, one step at a time. */
    private val confined: CoroutineDispatcher =
        (scope.coroutineContext[ContinuationInterceptor] as? CoroutineDispatcher)
            .takeUnless { it == null || it === Dispatchers.Unconfined }
            .let { it ?: Dispatchers.Default }
            .limitedParallelism(1)

    @Volatile private var attempt = -1

    /**
     * Bumped whenever the caller closes or restarts the socket. Work that began under an older
     * generation checks it after every suspension and stops, so a late callback from a previous
     * connection can never touch the current one.
     */
    private var generation = 0
    private var openSerial = 0
    private var hasOpened = false

    /** Whether `close()` was the last control, so that sends can be reported as going nowhere. */
    private var closeCalled = false
    private var didWarnAboutClosedSend = false
    private var runner: Job? = null
    private var connection: WebSocketConnection? = null

    /** The destination the current connection leads to. Destinations are numbered as they change. */
    private var connectedDestination = 0

    private class Queued(val message: WebSocketMessage, val destination: Int)

    private val queue = ArrayDeque<Queued>()

    private sealed interface Command {
        data object Connect : Command
        class Close(val code: Int, val reason: String?) : Command
        class Reconnect(val code: Int, val reason: String?) : Command
        class Send(val message: WebSocketMessage, val destination: Int, val outcome: CompletableDeferred<SendOutcome>?) : Command
        class Drain(val messages: CompletableDeferred<List<WebSocketMessage>>) : Command
    }

    /** Controls are funnelled through one queue so that they are applied in call order. */
    private val commands = Channel<Command>(Channel.UNLIMITED)
    private val pendingCommands = AtomicInteger(0)

    /** Buffers whose flow nobody collects yet. A flow that was dropped must not count as falling behind. */
    private val waitingObservers = ArrayList<WeakReference<EventBuffer>>()
    private val observers = ArrayList<EventBuffer>()

    init {
        if (!options.startClosed) connect()
    }

    // region Observing

    /**
     * The socket's events. Each access returns a new flow, and every flow receives every event from
     * the moment it is created, also when it is collected later. A flow can be collected once, and
     * does not end on its own.
     *
     * Events wait in memory until they are read, so read them quickly and do slow work elsewhere.
     * [ReconnectionOptions.maxUnreadBytes] says what happens to a collector that falls too far behind.
     */
    public val events: Flow<WebSocketEvent>
        get() {
            val buffer = EventBuffer()
            val isCollected = AtomicBoolean(false)
            synchronized(observers) {
                waitingObservers.removeAll { it.get() == null }
                waitingObservers.add(WeakReference(buffer))
            }
            return flow {
                check(!isCollected.getAndSet(true)) { "A flow of events can only be collected once. Read `events` again for another one." }
                synchronized(observers) {
                    waitingObservers.removeAll { it.get() === buffer }
                    observers.add(buffer)
                }
                try {
                    while (true) emit(buffer.next())
                } finally {
                    synchronized(observers) { observers.remove(buffer) }
                }
            }
        }

    /** Returns `false` when a collector had no room left for the event. */
    private fun publish(event: WebSocketEvent): Boolean {
        val buffers = synchronized(observers) { observers + waitingObservers.mapNotNull { it.get() } }
        var fits = true
        for (buffer in buffers) {
            if (!buffer.append(event, options.maxUnreadBytes)) fits = false
        }
        return fits
    }

    // endregion
    // region Controlling

    /** Starts connecting. Does nothing when the socket is already connecting or open. */
    public fun connect(): Unit = submit(Command.Connect)

    /** Closes the connection and stops reconnecting. */
    public fun close(code: Int = 1000, reason: String? = null): Unit = submit(Command.Close(code, reason))

    /** Closes the connection, if any, and connects again from scratch. */
    public fun reconnect(code: Int = 1000, reason: String? = null): Unit = submit(Command.Reconnect(code, reason))

    /**
     * Sends a message, or keeps it for the next connection when none is open and
     * [ReconnectionOptions.maxEnqueuedMessages] allows.
     */
    public fun send(message: WebSocketMessage): Unit = submit(Command.Send(message, destination(), null))

    /** Sends a text message. */
    public fun send(text: String): Unit = send(WebSocketMessage.Text(text))

    /**
     * Sends a message and reports what became of it.
     *
     * PartySocket for JavaScript returns this from `send` as a boolean. Use it when a message that
     * could not be sent needs handling, for example rolling back an optimistic update.
     */
    public suspend fun sendReportingOutcome(message: WebSocketMessage): SendOutcome =
        ask(SendOutcome.DROPPED) { Command.Send(message, destination(), it) }

    /**
     * Removes and returns the messages that were passed to [send] but are still waiting for a
     * connection.
     *
     * Useful when a socket is being replaced: the new socket can send these messages instead of them
     * being lost with the old one. Sends made before this call are taken into account, because the
     * request goes through the same queue as they do.
     */
    public suspend fun drainQueuedMessages(): List<WebSocketMessage> = ask(emptyList()) { Command.Drain(it) }

    /** Submits a command and waits for its answer. A socket whose scope has ended gives [otherwise]. */
    private suspend fun <T> ask(otherwise: T, command: (CompletableDeferred<T>) -> Command): T {
        val answer = CompletableDeferred<T>(parent = scope.coroutineContext[Job])
        submit(command(answer))
        return try {
            answer.await()
        } catch (_: CancellationException) {
            currentCoroutineContext().ensureActive()
            otherwise
        } finally {
            // An unfinished answer would keep the scope from completing.
            answer.cancel()
        }
    }

    /** Queues a command. The coroutine that empties the queue only runs while there is something in it. */
    private fun submit(command: Command) {
        commands.trySend(command)
        if (pendingCommands.getAndIncrement() != 0) return
        scope.launch(confined) {
            do {
                commands.tryReceive().getOrNull()?.let(::perform)
            } while (pendingCommands.decrementAndGet() != 0)
        }
    }

    private fun perform(command: Command) {
        when (command) {
            Command.Connect -> {
                closeCalled = false
                didWarnAboutClosedSend = false
                startRunning()
            }
            is Command.Close -> {
                closeCalled = true
                stopRunning(command.code, command.reason)
            }
            is Command.Reconnect -> {
                closeCalled = false
                didWarnAboutClosedSend = false
                stopRunning(command.code, command.reason)
                startRunning()
            }
            is Command.Send -> {
                val outcome = deliver(command.message, command.destination)
                command.outcome?.complete(outcome)
            }
            is Command.Drain -> {
                val messages = queue.map { it.message }
                queue.clear()
                command.messages.complete(messages)
            }
        }
    }

    private fun deliver(message: WebSocketMessage, destination: Int): SendOutcome {
        val connection = connection
        if (connection != null && readyState == ReadyState.OPEN) {
            if (destination == connectedDestination) {
                connection.send(message)
                return SendOutcome.SENT
            }
            if (destination < connectedDestination) {
                // Sent before the destination changed, and overtaken by the new connection.
                debug { "drop: meant for an earlier destination" }
                return SendOutcome.DROPPED
            }
            // The destination has changed and the connection has not. The message waits for the next.
        }
        if (closeCalled && !didWarnAboutClosedSend) {
            // After `close()` the socket does not reconnect on its own, so this message only leaves if
            // `connect()` or `reconnect()` is called later. A send against a closed socket usually
            // means a stale reference is still in use.
            didWarnAboutClosedSend = true
            logger.warning("send() was called after close(). The message is only delivered if the socket is connected again.")
        }
        if (queue.size < options.maxEnqueuedMessages &&
            (!options.enqueuesOnlyWhileConnecting || readyState == ReadyState.CONNECTING)
        ) {
            debug { "enqueue" }
            queue.addLast(Queued(message, destination))
            return SendOutcome.ENQUEUED
        }
        debug { "drop: not connected" }
        return SendOutcome.DROPPED
    }

    private fun startRunning() {
        if (runner != null) return
        generation += 1
        attempt = -1
        // The first attempt starts without a delay, so the socket is connecting from this moment. A
        // message sent right after `connect()` must count as sent during the handshake.
        readyState = ReadyState.CONNECTING
        val generation = generation
        runner = scope.launch(confined) {
            try {
                run(generation)
            } finally {
                // Also when the scope was cancelled. After `close()` the generation is another one.
                if (generation == this@ReconnectingWebSocket.generation) {
                    runner = null
                    readyState = ReadyState.CLOSED
                }
            }
        }
    }

    private fun stopRunning(code: Int, reason: String?) {
        generation += 1
        runner?.cancel()
        runner = null
        readyState = ReadyState.CLOSED
        if (options.enqueuesOnlyWhileConnecting) queue.clear()
        val connection = connection ?: return
        this.connection = null
        connection.close(code, reason)
        publish(WebSocketEvent.Disconnected(Disconnection.Closed(code, reason), willReconnect = false))
    }

    // endregion
    // region Running

    private suspend fun run(generation: Int) {
        var overrideDelay: Duration? = null
        var hasSkippedDelay = false

        while (attempt < options.maxRetries) {
            attempt += 1

            var delay = overrideDelay ?: options.delay(forAttempt = attempt)
            if (overrideDelay == null && options.jitter != null) delay *= random(options.jitter)
            overrideDelay = null
            debug { "connect $attempt, delay $delay" }
            if (delay > Duration.ZERO) {
                sleep(delay)
                if (generation != this.generation) return
            }

            readyState = ReadyState.CONNECTING
            val disconnection = connectAndReceive(generation)
            if (generation != this.generation) return

            connection = null
            readyState = ReadyState.CLOSED
            if (options.enqueuesOnlyWhileConnecting) queue.clear()
            debug { "disconnected: $disconnection" }
            val decision = decide(disconnection)
            if (generation != this.generation) return
            val willReconnect = decision != ReconnectionDecision.Stop && attempt < options.maxRetries
            publish(WebSocketEvent.Disconnected(disconnection, willReconnect))

            when (decision) {
                ReconnectionDecision.Reconnect -> Unit
                is ReconnectionDecision.ReconnectAfter -> {
                    val isImmediate = decision.delay <= Duration.ZERO
                    // The attempt is 0 again once a connection has lasted.
                    if (!isImmediate || !hasSkippedDelay || attempt <= 0) {
                        hasSkippedDelay = isImmediate
                        overrideDelay = decision.delay
                    }
                }
                ReconnectionDecision.Stop -> return
            }
        }
    }

    private suspend fun decide(disconnection: Disconnection): ReconnectionDecision =
        try {
            shouldReconnect(disconnection)
        } catch (exception: Exception) {
            // Cancelled from inside, by `withTimeout` for example, is a failure like any other.
            currentCoroutineContext().ensureActive()
            logger.warning("The reconnection policy threw ${exception.javaClass.simpleName}. The socket stops.")
            ReconnectionDecision.Stop
        }

    /** Opens one connection and reads from it until it ends. Returns why it ended. */
    private suspend fun connectAndReceive(generation: Int): Disconnection {
        val connection: WebSocketConnection
        val destination: Int
        try {
            val addressed = makeRequest()
            destination = addressed.destination
            connection = openConnection(addressed.request)
        } catch (exception: WebSocketHandshakeException) {
            return Disconnection.HandshakeFailed(exception.statusCode, exception.retryAfter)
        } catch (_: ConnectionTimeoutException) {
            return Disconnection.ConnectionTimedOut
        } catch (exception: Exception) {
            currentCoroutineContext().ensureActive()
            return Disconnection.Failed(exception)
        }
        if (generation != this.generation || !currentCoroutineContext().isActive) {
            connection.close(1000, null)
            return Disconnection.Closed(1000)
        }

        this.connection = connection
        connectedDestination = destination
        readyState = ReadyState.OPEN
        openSerial += 1
        val serial = openSerial
        // What is meant for a later destination waits for the connection that leads there.
        queue.removeAll { queued ->
            if (queued.destination == destination) connection.send(queued.message)
            if (queued.destination < destination) debug { "drop: meant for an earlier destination" }
            queued.destination <= destination
        }
        debug { "open" }
        publish(WebSocketEvent.Open(isReconnection = hasOpened))
        hasOpened = true

        try {
            return coroutineScope {
                val uptime = launch {
                    sleep(options.minUptime)
                    if (serial == openSerial && readyState == ReadyState.OPEN) attempt = 0
                }
                try {
                    receiveUntilTheEnd(connection, generation)
                } finally {
                    uptime.cancel()
                }
            }
        } finally {
            // Still the current one: nobody asked for the end, but the scope is gone.
            if (!currentCoroutineContext().isActive && this.connection === connection) {
                this.connection = null
                connection.close(1000, null)
            }
        }
    }

    private suspend fun receiveUntilTheEnd(connection: WebSocketConnection, generation: Int): Disconnection {
        while (true) {
            val message = try {
                connection.receive()
            } catch (exception: WebSocketCloseException) {
                return Disconnection.Closed(exception.code, exception.reason)
            } catch (exception: Exception) {
                currentCoroutineContext().ensureActive()
                return Disconnection.Failed(exception)
            }
            if (generation != this.generation) return Disconnection.Closed(1000)
            if (!publish(WebSocketEvent.Message(message))) {
                debug { "a collector has too many unread messages" }
                connection.close(1001, "too many unread messages")
                return Disconnection.Failed(UnreadMessagesException())
            }
        }
    }

    private class ConnectionTimeoutException : Exception()

    private suspend fun openConnection(request: Request): WebSocketConnection {
        var opened: WebSocketConnection? = null
        try {
            return coroutineScope {
                val attempt = async { runCatching { transport.connect(request, options.pingInterval).also { opened = it } } }
                val timeout = launch { sleep(options.connectionTimeout) }
                try {
                    select<Result<WebSocketConnection>?> {
                        attempt.onAwait { it }
                        timeout.onJoin { null }
                    }?.getOrThrow() ?: throw ConnectionTimeoutException()
                } finally {
                    timeout.cancel()
                    attempt.cancel()
                }
            }
        } catch (throwable: Throwable) {
            // The attempt has ended by now, but it may have opened a connection at the last moment, or
            // after it was cancelled. Nobody reads from that one, and the server would keep it.
            opened?.close(1000, null)
            throw throwable
        }
    }

    // endregion

    private fun debug(message: () -> String) {
        options.debugLogger?.invoke(message())
    }

    private companion object {
        val logger: Logger = Logger.getLogger(ReconnectingWebSocket::class.java.name)
    }
}

/** A random number in the range, or its only number. */
private fun uniform(range: ClosedFloatingPointRange<Double>): Double =
    if (range.endInclusive > range.start) Random.nextDouble(range.start, range.endInclusive) else range.start
