package io.github.instantraaamen.partysocket

import io.github.instantraaamen.partysocket.FakeTransport.Outcome
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest

/** Work of an old connection, or of a socket that was stopped, must not reach anyone. */
class ReconnectingWebSocketIsolationTests {
    private val patient = ReconnectionOptions(
        minReconnectionDelay = 2.seconds, maxReconnectionDelay = 10.seconds, reconnectionDelayGrowFactor = 2.0,
        connectionTimeout = 10.seconds, startClosed = true, enqueuesOnlyWhileConnecting = true,
    )

    /** A socket that really waits, in virtual time. */
    private fun TestScope.timedSocket(
        transport: FakeTransport,
        options: ReconnectionOptions = patient,
        random: (ClosedFloatingPointRange<Double>) -> Double = { it.start },
    ): Pair<ReconnectingWebSocket, EventLog> {
        val socket = ReconnectingWebSocket(
            backgroundScope, options, transport, { ReconnectionDecision.Reconnect }, random = random,
            makeRequest = { AddressedRequest(exampleRequest, 0) },
        )
        return socket to EventLog(socket, backgroundScope)
    }

    @Test fun `nothing from the old connection arrives after a reconnection`() = runTest {
        val first = FakeConnection()
        val second = FakeConnection()
        val (socket, _, log) = makeSocket(FakeTransport(Outcome.Open(first), Outcome.Open(second)))
        socket.connect()
        runCurrent()

        socket.reconnect()
        // Late, on the connection that was given up.
        first.deliver("stale")
        first.breakConnection()
        runCurrent()
        second.deliver("fresh")
        runCurrent()
        assertEquals(listOf("open", "disconnected:closed(1000):stop", "open", "message:fresh"), log.entries)
    }

    @Test fun `a message that arrived before the close is delivered and a later one is not`() = runTest {
        val first = FakeConnection()
        val (socket, _, log) = makeSocket(FakeTransport(Outcome.Open(first)))
        socket.connect()
        runCurrent()

        first.deliver("before")
        socket.close(code = 1001)
        runCurrent()
        first.deliver("after")
        runCurrent()
        assertEquals(listOf("open", "message:before", "disconnected:closed(1001):stop"), log.entries)
        assertEquals(1001, first.closeCode)
    }

    @Test fun `a connection that opens after close is closed`() = runTest {
        val late = FakeConnection()
        val transport = FakeTransport(Outcome.OpenAfterCancellation(late))
        val (socket, log) = timedSocket(transport)
        socket.connect()
        runCurrent()
        assertEquals(ReconnectingWebSocket.ReadyState.CONNECTING, socket.readyState)

        socket.close(code = 1001)
        runCurrent()
        assertEquals(1000, late.closeCode, "nobody closed it")
        assertEquals(ReconnectingWebSocket.ReadyState.CLOSED, socket.readyState)
        advanceTimeBy(3600.seconds)
        assertEquals(1, transport.requests.size)
        assertEquals(emptyList(), log.entries)
    }

    @Test fun `close while waiting to retry stops for good`() = runTest {
        val transport = FakeTransport(Outcome.Refuse(503), Outcome.Open())
        val (socket, log) = timedSocket(transport)
        socket.connect()
        runCurrent()
        assertEquals(listOf("disconnected:handshake(503):retry"), log.entries)

        advanceTimeBy(1.seconds)
        socket.close()
        advanceTimeBy(3600.seconds)
        assertEquals(1, transport.requests.size)
        assertEquals(listOf("disconnected:handshake(503):retry"), log.entries)
        assertEquals(ReconnectingWebSocket.ReadyState.CLOSED, socket.readyState)
    }

    @Test fun `a decision that arrives after close is not used`() = runTest {
        val transport = FakeTransport(Outcome.Refuse(401), Outcome.Open())
        var decided = 0
        val socket = ReconnectingWebSocket(
            options = patient, transport = transport, scope = backgroundScope, request = { exampleRequest },
            shouldReconnect = {
                delay(5.seconds) // Stands in for refreshing a token.
                decided += 1
                ReconnectionDecision.Reconnect
            },
        )
        val log = EventLog(socket, backgroundScope)
        socket.connect()
        runCurrent()
        advanceTimeBy(1.seconds)
        socket.close()
        advanceTimeBy(3600.seconds)
        assertEquals(0, decided)
        assertEquals(1, transport.requests.size)
        assertEquals(emptyList(), log.entries)
    }

    @Test fun `cancelling the scope closes the connection and drops what is sent`() = runTest {
        val scope = CoroutineScope(backgroundScope.coroutineContext + Job())
        val connection = FakeConnection()
        val transport = FakeTransport(Outcome.Open(connection), Outcome.Open())
        val socket = ReconnectingWebSocket(options = patient, transport = transport, scope = scope, request = { exampleRequest })
        socket.connect()
        runCurrent()
        assertEquals(ReconnectingWebSocket.ReadyState.OPEN, socket.readyState)

        scope.cancel()
        runCurrent()
        assertEquals(1000, connection.closeCode)
        assertEquals(ReconnectingWebSocket.ReadyState.CLOSED, socket.readyState)
        advanceTimeBy(3600.seconds)
        assertEquals(1, transport.requests.size)
        assertEquals(SendOutcome.DROPPED, socket.sendReportingOutcome(WebSocketMessage.Text("late")))
        assertEquals(emptyList(), socket.drainQueuedMessages())
    }

    @Test fun `a flow receives what happened before it was collected`() = runTest {
        val connection = FakeConnection()
        val socket = ReconnectingWebSocket(
            options = patient, transport = FakeTransport(Outcome.Open(connection)), scope = backgroundScope,
            request = { exampleRequest },
        )
        val events = socket.events
        socket.connect()
        runCurrent()
        connection.deliver("one")
        runCurrent()
        val seen = ArrayList<String>()
        val job = backgroundScope.launch { events.collect { seen.add(EventLog.describe(it)) } }
        runCurrent()
        assertEquals(listOf("open", "message:one"), seen)
        job.cancel()
    }

    @Test fun `delays are 2 4 8 10 seconds and the first connection is immediate`() = runTest {
        val transport = FakeTransport(*Array(6) { Outcome.Refuse(503) })
        val (socket, log) = timedSocket(transport)
        val times = ArrayList<Long>()
        socket.connect()
        var seen = 0
        while (seen < 6) {
            runCurrent()
            if (transport.requests.size > seen) {
                seen = transport.requests.size
                times.add(currentTime)
            }
            advanceTimeBy(100.milliseconds)
        }
        assertEquals(listOf(0L, 2_000L, 6_000L, 14_000L, 24_000L, 34_000L), times)
        assertEquals(6, log.entries.size)
        socket.close()
    }

    @Test fun `an attempt that hangs is given up after the time limit`() = runTest {
        val (socket, log) = timedSocket(FakeTransport())
        socket.connect()
        advanceTimeBy(9_999.milliseconds)
        assertEquals(emptyList(), log.entries)
        advanceTimeBy(1.milliseconds)
        runCurrent()
        assertEquals(listOf("disconnected:timeout:retry"), log.entries)
        socket.close()
    }

    @Test fun `a connection that lasted starts over at the shortest delay`() = runTest {
        val first = FakeConnection()
        val second = FakeConnection()
        val transport = FakeTransport(
            Outcome.Refuse(503), Outcome.Refuse(503), Outcome.Open(first), Outcome.Open(second), Outcome.Open(),
        )
        val (socket, log) = timedSocket(transport, options = patient.copy(pingInterval = null))
        socket.connect()
        advanceTimeBy(6.seconds)
        runCurrent()
        assertEquals(2, socket.retryCount)
        // Just short of 5 seconds: the count goes on, and the next delay is 8 seconds.
        advanceTimeBy(4_999.milliseconds)
        first.breakConnection()
        runCurrent()
        advanceTimeBy(7_999.milliseconds)
        assertEquals(3, transport.requests.size)
        advanceTimeBy(1.milliseconds)
        runCurrent()
        assertEquals(4, transport.requests.size)
        // It lasted for 5 seconds: the count starts over, and the next delay is 2 seconds.
        advanceTimeBy(5.seconds)
        runCurrent()
        assertEquals(0, socket.retryCount)
        second.breakConnection()
        runCurrent()
        advanceTimeBy(2.seconds)
        runCurrent()
        assertEquals(5, transport.requests.size)
        assertEquals(3, log.entries.count { it == "open" })
        socket.close()
    }

    @Test fun `jitter applies to the backoff and not to a chosen delay`() = runTest {
        val transport = FakeTransport(Outcome.Refuse(503), Outcome.Refuse(403), Outcome.Open())
        val socket = ReconnectingWebSocket(
            options = patient.copy(jitter = 1.0..1.2), transport = transport, scope = backgroundScope, random = { it.endInclusive },
            shouldReconnect = { ReconnectionDecision.ReconnectAfter(60.seconds).takeIf { transport.requests.size == 2 } ?: ReconnectionDecision.Reconnect },
            makeRequest = { AddressedRequest(exampleRequest, 0) },
        )
        socket.connect()
        advanceTimeBy(2_399.milliseconds)
        assertEquals(1, transport.requests.size)
        advanceTimeBy(1.milliseconds)
        runCurrent()
        assertEquals(2, transport.requests.size)
        advanceTimeBy(59_999.milliseconds)
        assertEquals(2, transport.requests.size)
        advanceTimeBy(1.milliseconds)
        runCurrent()
        assertEquals(3, transport.requests.size)
        socket.close()
    }
}
