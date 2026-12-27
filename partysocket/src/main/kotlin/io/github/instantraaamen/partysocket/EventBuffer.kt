package io.github.instantraaamen.partysocket

import kotlinx.coroutines.channels.Channel
import okio.utf8Size

/**
 * The connection was closed because a collector of [ReconnectingWebSocket.events] had fallen too far
 * behind. See [ReconnectionOptions.maxUnreadBytes].
 */
public class UnreadMessagesException : Exception("A collector of the events has too many unread messages.")

/** The events one collector has not read yet. */
internal class EventBuffer {
    private val events = ArrayDeque<WebSocketEvent>()
    private var unreadBytes = 0L
    private val wakeUp = Channel<Unit>(Channel.CONFLATED)

    /**
     * Adds an event.
     *
     * @return `false` when a message did not fit. The messages that were waiting are thrown away
     *   with it, which frees their memory, and the other events are kept.
     */
    fun append(event: WebSocketEvent, limit: Long): Boolean {
        synchronized(events) {
            val size = sizeOf(event)
            if (size > 0 && unreadBytes > 0 && size > limit - unreadBytes) {
                events.removeAll { it is WebSocketEvent.Message }
                unreadBytes = 0
                return false
            }
            events.addLast(event)
            unreadBytes += size
        }
        wakeUp.trySend(Unit)
        return true
    }

    /** Waits for the next event. For one reader at a time. */
    suspend fun next(): WebSocketEvent {
        while (true) {
            synchronized(events) { events.removeFirstOrNull()?.also { unreadBytes -= sizeOf(it) } }?.let { return it }
            wakeUp.receive()
        }
    }

    private companion object {
        /**
         * What a message counts for: its content and roughly what it takes to keep it. The other
         * events are few and count for nothing.
         */
        fun sizeOf(event: WebSocketEvent): Long = when (event) {
            is WebSocketEvent.Message -> 64 + when (val message = event.message) {
                is WebSocketMessage.Text -> message.text.utf8Size()
                is WebSocketMessage.Binary -> message.bytes.size.toLong()
            }
            is WebSocketEvent.Open, is WebSocketEvent.Disconnected -> 0
        }
    }
}
