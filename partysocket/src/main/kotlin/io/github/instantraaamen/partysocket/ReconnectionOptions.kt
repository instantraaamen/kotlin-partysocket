package io.github.instantraaamen.partysocket

import kotlin.math.pow
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.DurationUnit

/**
 * How a socket reconnects. The names and defaults match PartySocket for JavaScript, with a few
 * additions for mobile clients that are marked below.
 */
public data class ReconnectionOptions(
    /** The delay before the first retry. Only the very first connection is immediate. */
    val minReconnectionDelay: Duration = 3.seconds,
    /** The longest delay between attempts. */
    val maxReconnectionDelay: Duration = 10.seconds,
    /** How much the delay grows with each failed attempt. */
    val reconnectionDelayGrowFactor: Double = 1.3,
    /**
     * How long a connection must stay open before the retry count starts over. A server that
     * accepts and immediately drops connections keeps backing off because of this.
     */
    val minUptime: Duration = 5.seconds,
    /** How long to wait for the handshake. */
    val connectionTimeout: Duration = 4.seconds,
    /** How many times in a row to retry before giving up. */
    val maxRetries: Int = Int.MAX_VALUE,
    /**
     * How many messages to keep while disconnected, to send once the connection opens. Set to `0`
     * when the server sends the full state on connect and stale messages would do harm.
     */
    val maxEnqueuedMessages: Int = Int.MAX_VALUE,
    /** Whether to wait for [ReconnectingWebSocket.connect] instead of connecting on creation. */
    val startClosed: Boolean = false,
    /**
     * Addition: only keep messages that are sent while a handshake is in flight, and drop them if
     * that attempt fails. Messages sent while the socket is waiting to retry are dropped. This
     * suits servers that send the full state on connect: a message sent just before the connection
     * opens still arrives, and nothing stale is replayed after an outage.
     */
    val enqueuesOnlyWhileConnecting: Boolean = false,
    /**
     * Addition: a random factor each delay is multiplied by, so that many clients dropped at once
     * do not all come back in the same instant. `null` disables it.
     */
    val jitter: ClosedFloatingPointRange<Double>? = null,
    /**
     * Addition: how often to ping the server. A connection that has gone silent, which is common
     * when a phone changes networks, is given up when a pong has not arrived by the time the next
     * ping is due. `null` disables it.
     */
    val pingInterval: Duration? = 30.seconds,
    /**
     * Addition: how much a collector of [ReconnectingWebSocket.events] may leave unread, in bytes.
     * The default is 64 MiB.
     *
     * Messages wait in memory until they are read. When a collector falls further behind than
     * this, its unread messages are thrown away and the socket disconnects, for every collector,
     * with [UnreadMessagesException]. A message is always accepted when nothing else is waiting,
     * whatever its size. The policy decides what happens next, as after any disconnection, and the
     * next [WebSocketEvent.Open] with `isReconnection` is the moment to fetch what was missed.
     */
    val maxUnreadBytes: Long = 64L * 1024 * 1024,
    /**
     * Receives a line for each step the socket takes: attempts, delays, opens, disconnections and
     * queued or dropped messages. `null` disables it. This stands in for `debug` and `debugLogger`
     * in PartySocket for JavaScript.
     *
     * The lines never contain the URL, the query or the header fields of a request. An error is
     * reduced to the name of its class, because the message of a networking error can repeat the
     * URL it failed for, and with it a token passed in the query.
     */
    val debugLogger: ((String) -> Unit)? = null,
) {
    /**
     * The delay before the given attempt, before jitter. Attempt 0 is the first connection;
     * attempt 1 is the first retry, and also the retry after a connection that stayed open for
     * [minUptime].
     */
    public fun delay(forAttempt: Int): Duration {
        if (forAttempt <= 0) return Duration.ZERO
        val seconds = minReconnectionDelay.toDouble(DurationUnit.SECONDS) *
            reconnectionDelayGrowFactor.pow((forAttempt - 1).toDouble())
        // The power overflows to infinity after enough attempts, and zero times infinity is not a
        // number, which `Duration` refuses.
        if (!seconds.isFinite()) return maxReconnectionDelay
        return minOf(seconds.coerceAtLeast(0.0).seconds, maxReconnectionDelay)
    }
}

/**
 * Why a connection ended or could not be opened.
 *
 * Every case prints as a short text that is safe to log: it cannot repeat the URL of the request.
 */
public sealed interface Disconnection {
    /**
     * The server refused the upgrade, or could not be reached.
     *
     * @property statusCode The HTTP status, or `null` when there was no answer.
     * @property retryAfter The server's `Retry-After` header, when it sent one. A policy can hand
     *   it to [ReconnectionDecision.ReconnectAfter] instead of guessing how long to wait.
     */
    public data class HandshakeFailed(val statusCode: Int?, val retryAfter: Duration? = null) : Disconnection {
        override fun toString(): String {
            val status = statusCode?.toString() ?: "no response"
            return if (retryAfter == null) "HandshakeFailed($status)" else "HandshakeFailed($status, retryAfter: $retryAfter)"
        }
    }

    /** The handshake did not complete within [ReconnectionOptions.connectionTimeout]. */
    public data object ConnectionTimedOut : Disconnection

    /** The connection was closed, by the server or by this client. */
    public data class Closed(val code: Int, val reason: String? = null) : Disconnection {
        override fun toString(): String = if (reason == null) "Closed($code)" else "Closed($code, $reason)"
    }

    /**
     * The connection broke.
     *
     * Printing [cause] itself can still show the URL of the request, query included.
     */
    public data class Failed(val cause: Throwable) : Disconnection {
        override fun toString(): String = "Failed(${cause.javaClass.simpleName})"
    }
}

/** What to do after a [Disconnection]. */
public sealed interface ReconnectionDecision {
    /** Reconnect with the usual backoff. */
    public data object Reconnect : ReconnectionDecision

    /**
     * Reconnect after this delay instead of the backoff, for example when the server is refusing
     * the client and hammering it would not help.
     *
     * A delay of zero is honoured once. If that attempt does not lead to a connection that lasts
     * for [ReconnectionOptions.minUptime], the next one waits for the usual backoff, so that a
     * server that sends `Retry-After: 0` is not asked again and again without a pause.
     */
    public data class ReconnectAfter(val delay: Duration) : ReconnectionDecision

    /** Stop. The socket stays closed until [ReconnectingWebSocket.connect] is called. */
    public data object Stop : ReconnectionDecision
}

/** What a socket reports to its collectors. */
public sealed interface WebSocketEvent {
    /**
     * The connection is open. Sent again after every reconnection.
     *
     * @property isReconnection `false` for the first connection this socket opens and `true` for
     *   every one after it. Anything the server only sends once, or anything that was missed while
     *   disconnected, is worth fetching again when it is `true`.
     */
    public data class Open(val isReconnection: Boolean) : WebSocketEvent

    /** A message arrived. */
    public data class Message(val message: WebSocketMessage) : WebSocketEvent

    /** The connection ended. [willReconnect] is `false` when the socket has stopped. */
    public data class Disconnected(val disconnection: Disconnection, val willReconnect: Boolean) : WebSocketEvent
}

/** What became of a message passed to [ReconnectingWebSocket.sendReportingOutcome]. */
public enum class SendOutcome {
    /** The message was handed to an open connection. */
    SENT,

    /** No connection was open. The message is kept and goes out when the next one opens. */
    ENQUEUED,

    /** No connection was open and the options do not allow keeping the message. It is lost. */
    DROPPED,
}
