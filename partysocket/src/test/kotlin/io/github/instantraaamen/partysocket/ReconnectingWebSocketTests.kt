package io.github.instantraaamen.partysocket

import io.github.instantraaamen.partysocket.FakeTransport.Outcome
import kotlin.math.abs
import kotlin.math.roundToLong
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.DurationUnit
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest

class ReconnectingWebSocketTests {
    private fun backoff(sleeper: FakeSleeper): List<Double> =
        sleeper.delays.filter { it != timeout && it != uptime }.map { (it.toDouble(DurationUnit.SECONDS) * 1000).roundToLong() / 1000.0 }

    @Test fun opensAndDeliversMessages() = runTest {
        val connection = FakeConnection()
        val (socket, _, log) = makeSocket(FakeTransport(Outcome.Open(connection)))
        socket.connect()
        runCurrent()
        assertEquals(listOf("open"), log.entries)
        assertEquals(ReconnectingWebSocket.ReadyState.OPEN, socket.readyState)

        connection.deliver("hello")
        runCurrent()
        assertEquals(listOf("open", "message:hello"), log.entries)

        socket.send("hi")
        runCurrent()
        assertEquals(texts("hi"), connection.sent)
    }

    @Test fun backsOffLikePartySocket() = runTest {
        val connection = FakeConnection()
        val transport = FakeTransport(*Array(4) { Outcome.Refuse() }, Outcome.Open(connection))
        val (socket, sleeper, log) = makeSocket(transport)
        socket.connect()
        runCurrent()
        assertEquals("open", log.entries.last())

        // The first attempt and the time limits are not backoff delays.
        val backoff = sleeper.delays.filter { it != timeout && it != uptime }.map { it.toDouble(DurationUnit.SECONDS) }
        val expected = listOf(3.0, 3.9, 5.07, 6.591)
        assertEquals(expected.size, backoff.size)
        for ((actual, wanted) in backoff.zip(expected)) assertTrue(abs(actual - wanted) < 0.0001, "$actual != $wanted")
        assertEquals(4, socket.retryCount)
    }

    @Test fun delayIsCappedAndStartsAtZero() {
        val options = ReconnectionOptions()
        assertEquals(Duration.ZERO, options.delay(forAttempt = 0))
        assertEquals(3.seconds, options.delay(forAttempt = 1))
        assertEquals(10.seconds, options.delay(forAttempt = 50))
        // A count that makes no sense does no harm.
        assertEquals(Duration.ZERO, options.delay(forAttempt = -5))
        assertEquals(10.seconds, options.delay(forAttempt = Int.MAX_VALUE))
        assertEquals(10.seconds, ReconnectionOptions(minReconnectionDelay = Duration.ZERO).delay(forAttempt = Int.MAX_VALUE))
    }

    @Test fun reconnectsAfterTheServerCloses() = runTest {
        val first = FakeConnection()
        val second = FakeConnection()
        val transport = FakeTransport(Outcome.Open(first), Outcome.Open(second))
        val (socket, _, log) = makeSocket(transport)
        socket.connect()
        runCurrent()
        assertEquals(listOf("open"), log.entries)

        first.serverClose(code = 1012)
        runCurrent()
        assertEquals(listOf("open", "disconnected:closed(1012):retry", "open"), log.entries)
        assertEquals(2, transport.requests.size)

        // Nothing from the first connection can reach the socket any more.
        second.deliver("fresh")
        runCurrent()
        assertEquals("message:fresh", log.entries.last())
    }

    @Test fun shortLivedConnectionsKeepBackingOff() = runTest {
        val first = FakeConnection()
        val transport = FakeTransport(Outcome.Refuse(), Outcome.Refuse(), Outcome.Open(first), Outcome.Open())
        // minUptime never elapses, so the open does not reset the retry count.
        val (socket, sleeper, log) = makeSocket(transport)
        socket.connect()
        runCurrent()
        assertEquals("open", log.entries.last())
        first.breakConnection()
        runCurrent()
        assertEquals(2, log.entries.count { it == "open" })
        assertEquals(listOf(3.0, 3.9, 5.07), backoff(sleeper))
    }

    @Test fun stableConnectionsStartOverAtTheMinimumDelay() = runTest {
        val first = FakeConnection()
        val transport = FakeTransport(Outcome.Refuse(), Outcome.Refuse(), Outcome.Open(first), Outcome.Open())
        val (socket, sleeper, log) = makeSocket(transport, hanging = setOf(timeout))
        socket.connect()
        runCurrent()
        assertEquals("open", log.entries.last())
        assertEquals(0, socket.retryCount)
        first.breakConnection()
        runCurrent()
        assertEquals(2, log.entries.count { it == "open" })
        assertEquals(listOf(3.0, 3.9, 3.0), backoff(sleeper))
    }

    @Test fun policyCanStop() = runTest {
        val transport = FakeTransport(Outcome.Refuse(404), Outcome.Open())
        val (socket, _, log) = makeSocket(transport, shouldReconnect = { disconnection ->
            if (disconnection is Disconnection.HandshakeFailed && disconnection.statusCode == 404) ReconnectionDecision.Stop
            else ReconnectionDecision.Reconnect
        })
        socket.connect()
        runCurrent()
        assertEquals(listOf("disconnected:handshake(404):stop"), log.entries)
        advanceTimeBy(3600.seconds)
        assertEquals(1, transport.requests.size)
        assertEquals(ReconnectingWebSocket.ReadyState.CLOSED, socket.readyState)

        // The socket can be started again by hand.
        socket.connect()
        runCurrent()
        assertEquals("open", log.entries.last())
    }

    @Test fun policyCanChooseTheDelay() = runTest {
        val transport = FakeTransport(Outcome.Refuse(403), Outcome.Open())
        val (socket, sleeper, log) = makeSocket(transport, shouldReconnect = { disconnection ->
            if (disconnection is Disconnection.HandshakeFailed && disconnection.statusCode == 403) ReconnectionDecision.ReconnectAfter(60.seconds)
            else ReconnectionDecision.Reconnect
        })
        socket.connect()
        runCurrent()
        assertEquals("open", log.entries.last())
        assertEquals(listOf(60.seconds), sleeper.delays.filter { it != timeout && it != uptime })
    }

    @Test fun policyCanSuspendBeforeDeciding() = runTest {
        val transport = FakeTransport(Outcome.Refuse(401), Outcome.Open())
        val (socket, sleeper, log) = makeSocket(transport, shouldReconnect = { disconnection ->
            // Stands in for refreshing a token.
            delay(20.milliseconds)
            if (disconnection is Disconnection.HandshakeFailed && disconnection.statusCode == 401) ReconnectionDecision.Reconnect
            else ReconnectionDecision.Stop
        })
        socket.connect()
        runCurrent()
        assertEquals(emptyList(), log.entries, "reported before the decision")
        advanceTimeBy(20.milliseconds)
        runCurrent()
        assertEquals(listOf("disconnected:handshake(401):retry", "open"), log.entries)
        assertTrue(3.seconds in sleeper.delays)
    }

    @Test fun handshakeTimesOut() = runTest {
        // The transport hangs, and the time limit is the only delay that elapses.
        val (socket, _, log) = makeSocket(FakeTransport(), hanging = setOf(uptime, 3.seconds))
        socket.connect()
        runCurrent()
        assertEquals(listOf("disconnected:timeout:retry"), log.entries)
        socket.close()
        runCurrent()
    }

    @Test fun givesUpAfterMaxRetries() = runTest {
        val transport = FakeTransport(*Array(3) { Outcome.Refuse() })
        val (socket, _, log) = makeSocket(transport, options = startClosed.copy(maxRetries = 1))
        socket.connect()
        runCurrent()
        assertEquals(listOf("disconnected:handshake(null):retry", "disconnected:handshake(null):stop"), log.entries)
        advanceTimeBy(3600.seconds)
        assertEquals(2, transport.requests.size)
        assertEquals(ReconnectingWebSocket.ReadyState.CLOSED, socket.readyState)
    }

    @Test fun queuesMessagesUntilOpen() = runTest {
        val connection = FakeConnection()
        val (socket, _, log) = makeSocket(FakeTransport(Outcome.Open(connection)))
        socket.send("a")
        socket.send("b")
        socket.connect()
        runCurrent()
        assertEquals(listOf("open"), log.entries)
        assertEquals(texts("a", "b"), connection.sent)
    }

    @Test fun dropsMessagesWhenQueueingIsOff() = runTest {
        val connection = FakeConnection()
        val (socket, _, log) = makeSocket(
            FakeTransport(Outcome.Open(connection)), options = startClosed.copy(maxEnqueuedMessages = 0),
        )
        socket.send("stale")
        socket.connect()
        runCurrent()
        assertEquals(listOf("open"), log.entries)
        assertTrue(connection.sent.isEmpty())
    }

    @Test fun keepsOnlyMessagesSentDuringAHandshake() = runTest {
        val connection = FakeConnection()
        // The first attempt is refused, and the delay before the second never elapses until the test
        // lets the socket reconnect by hand.
        val transport = FakeTransport(Outcome.Refuse(), Outcome.Open(connection))
        val (socket, _, log) = makeSocket(
            transport, hanging = setOf(timeout, uptime, 3.seconds), options = startClosed.copy(enqueuesOnlyWhileConnecting = true),
        )
        socket.send("before connect")
        socket.connect()
        runCurrent()
        assertEquals(listOf("disconnected:handshake(null):retry"), log.entries)
        socket.send("while waiting to retry")

        socket.reconnect()
        socket.send("during the handshake")
        runCurrent()
        assertEquals("open", log.entries.last())
        assertEquals(texts("during the handshake"), connection.sent)
    }

    @Test fun controlsApplyInCallOrder() = runTest {
        val connection = FakeConnection()
        val (socket, _, log) = makeSocket(FakeTransport(Outcome.Open(connection)))
        socket.connect()
        runCurrent()
        assertEquals(listOf("open"), log.entries)
        for (index in 0 until 200) socket.send("$index")
        runCurrent()
        assertEquals((0 until 200).map { WebSocketMessage.Text("$it") }, connection.sent.toList())
    }

    @Test fun closeStopsEverything() = runTest {
        val connection = FakeConnection()
        val transport = FakeTransport(Outcome.Open(connection), Outcome.Open())
        val (socket, _, log) = makeSocket(transport)
        socket.connect()
        runCurrent()
        assertEquals(listOf("open"), log.entries)

        socket.close(code = 1000, reason = "bye")
        runCurrent()
        assertEquals(listOf("open", "disconnected:closed(1000):stop"), log.entries)
        advanceTimeBy(3600.seconds)
        assertEquals(1000, connection.closeCode)
        assertEquals(1, transport.requests.size)
        assertEquals(2, log.entries.size)
    }

    @Test fun reconnectReplacesTheConnection() = runTest {
        val first = FakeConnection()
        val second = FakeConnection()
        val (socket, _, log) = makeSocket(FakeTransport(Outcome.Open(first), Outcome.Open(second)))
        socket.connect()
        runCurrent()
        assertEquals(listOf("open"), log.entries)

        socket.reconnect()
        runCurrent()
        assertEquals(listOf("open", "disconnected:closed(1000):stop", "open"), log.entries)
        assertEquals(1000, first.closeCode)
        socket.send("to the new one")
        runCurrent()
        assertEquals(texts("to the new one"), second.sent)
        assertTrue(first.sent.isEmpty())
    }
}
