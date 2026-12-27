package io.github.instantraaamen.partysocket

import java.time.Instant
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.format.DateTimeParseException
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import okhttp3.Request
import okio.ByteString

/** A WebSocket message. */
public sealed interface WebSocketMessage {
    public data class Text(val text: String) : WebSocketMessage

    public data class Binary(val bytes: ByteString) : WebSocketMessage
}

/** Thrown by [WebSocketConnection.receive] when the connection was closed. */
public class WebSocketCloseException(public val code: Int, public val reason: String? = null) :
    Exception("The connection was closed with code $code.")

/**
 * Thrown by [WebSocketTransport.connect] when the connection could not be opened.
 *
 * @property statusCode The HTTP status the server answered with, when it answered at all.
 * @property retryAfter The `Retry-After` header of the answer, when there was one.
 */
public class WebSocketHandshakeException(
    public val statusCode: Int?,
    public val retryAfter: Duration? = null,
    cause: Throwable? = null,
) : Exception("The handshake failed (${statusCode ?: "no response"}).", cause) {
    public companion object {
        private val longestRetryAfter = 1.days

        /**
         * Reads a `Retry-After` header, which is either a whole number of seconds or an HTTP date.
         *
         * Anything else is ignored. A wait of more than a day is returned as one day.
         */
        public fun retryAfter(fromHeader: String?, now: Instant = Instant.now()): Duration? {
            val value = fromHeader?.trim(' ', '\t')?.takeIf { it.isNotEmpty() } ?: return null
            // RFC 9110 allows digits only. `toDouble` on its own also reads "NaN", "1e30" and "1d".
            if (value.all { it in '0'..'9' }) {
                val seconds = value.toDouble()
                return if (seconds < longestRetryAfter.inWholeSeconds) seconds.seconds else longestRetryAfter
            }
            val date = try {
                ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant()
            } catch (_: DateTimeParseException) {
                return null
            }
            return (date.toEpochMilli() - now.toEpochMilli()).milliseconds.coerceIn(Duration.ZERO, longestRetryAfter)
        }
    }
}

/** Opens WebSocket connections. The default is [OkHttpWebSocketTransport]; tests can supply their own. */
public fun interface WebSocketTransport {
    /**
     * Opens a connection and returns once the handshake has completed. Gives the attempt up when
     * the coroutine is cancelled.
     *
     * @param pingInterval How often the connection pings the server. A connection that gets no pong
     *   back has to fail. `null` asks for no pings.
     * @throws WebSocketHandshakeException when the server refuses the upgrade.
     */
    public suspend fun connect(request: Request, pingInterval: Duration?): WebSocketConnection
}

/** One open WebSocket connection. */
public interface WebSocketConnection {
    /**
     * Queues a message. Messages go out in the order they were queued. A failure surfaces as an
     * exception from [receive].
     */
    public fun send(message: WebSocketMessage)

    /**
     * Waits for the next message.
     *
     * @throws WebSocketCloseException when the connection was closed. Any other exception means that
     *   it broke.
     */
    public suspend fun receive(): WebSocketMessage

    /** Closes the connection. A pending [receive] ends with a [WebSocketCloseException]. */
    public fun close(code: Int, reason: String?)
}
