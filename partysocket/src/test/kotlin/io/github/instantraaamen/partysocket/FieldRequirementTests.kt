package io.github.instantraaamen.partysocket

import io.github.instantraaamen.partysocket.FakeTransport.Outcome
import java.io.IOException
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.DurationUnit
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout

/** Requirements that came from running a real-time app on phones, each tied to an incident. */
class FieldRequirementTests {
    /**
     * State that the server sends once has to be fetched again after a reconnection, but not on the
     * first connection, and never for an attempt that did not get through.
     */
    @Test fun openSaysWhetherItIsAReconnection() = runTest {
        val first = FakeConnection()
        val (socket, _, log) = makeSocket(FakeTransport(Outcome.Open(first), Outcome.Refuse(503), Outcome.Open()))
        socket.connect()
        runCurrent()
        assertEquals(listOf(false), log.openIsReconnection)

        first.breakConnection()
        runCurrent()
        assertEquals(listOf(false, true), log.openIsReconnection)
        assertEquals(listOf("open", "disconnected:failed:retry", "disconnected:handshake(503):retry", "open"), log.entries)
    }

    private val followRetryAfter: ReconnectionPolicy = { disconnection ->
        val wait = (disconnection as? Disconnection.HandshakeFailed)?.retryAfter
        if (wait != null) ReconnectionDecision.ReconnectAfter(wait) else ReconnectionDecision.Reconnect
    }

    /** A server that asks clients to slow down should be obeyed instead of retried on a guess. */
    @Test fun policyCanFollowRetryAfter() = runTest {
        val transport = FakeTransport(Outcome.Refuse(429, 42.seconds), Outcome.Open())
        val (socket, sleeper, log) = makeSocket(transport, shouldReconnect = followRetryAfter)
        socket.connect()
        runCurrent()
        assertEquals("open", log.entries.last())
        assertEquals(listOf(42.seconds), sleeper.backoff)
    }

    /** `Retry-After: 0`, followed as the README shows, asked the server again without a pause. */
    @Test fun aDelayOfZeroIsHonouredOnce() = runTest {
        val transport = FakeTransport(*Array(3) { Outcome.Refuse(429, Duration.ZERO) }, Outcome.Open())
        val (socket, sleeper, log) = makeSocket(transport, shouldReconnect = followRetryAfter)
        socket.connect()
        runCurrent()
        assertEquals("open", log.entries.last())
        assertEquals(2, sleeper.backoff.size)
        assertTrue(sleeper.backoff.all { it >= 3.seconds })
    }

    @Test fun readsRetryAfterAsSecondsOrAsADate() {
        fun read(value: String?, now: Instant = Instant.now()) = WebSocketHandshakeException.retryAfter(value, now)
        assertEquals(120.seconds, read("120"))
        assertEquals(120.seconds, read(" 120 "))
        val now = Instant.ofEpochSecond(1_800_000_000) // Fri, 15 Jan 2027 08:00:00 GMT
        assertEquals(90.seconds, read("Fri, 15 Jan 2027 08:01:30 GMT", now))
        assertEquals(Duration.ZERO, read("Fri, 15 Jan 2027 07:00:00 GMT", now))
        for (value in listOf(null, "", "soon", "inf", "NaN", "Infinity", "1e30", "-1", "+1", "1.5", "0x10", "12f", "\u0661\u0662")) {
            assertNull(read(value), value)
        }
        // The header comes from the server, so it does not decide to keep the app away for a year.
        for (value in listOf("86400", "86401", "9".repeat(400))) assertEquals(1.days, read(value))
        assertEquals(1.days, read("Fri, 31 Dec 9999 23:59:59 GMT", now))
    }

    @Test fun aDelayThatIsNotFiniteBecomesTheLongestDelay() {
        // 0 * infinity is not a number, and neither is anything grown by one.
        val fromZero = ReconnectionOptions(minReconnectionDelay = Duration.ZERO)
        assertEquals(Duration.ZERO, fromZero.delay(forAttempt = 2))
        assertEquals(10.seconds, fromZero.delay(forAttempt = 10_000))
        for (factor in listOf(Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NaN)) {
            assertEquals(10.seconds, ReconnectionOptions(reconnectionDelayGrowFactor = factor).delay(forAttempt = 2))
        }
        assertEquals(Duration.ZERO, ReconnectionOptions(reconnectionDelayGrowFactor = -2.0).delay(forAttempt = 100))
    }

    /**
     * A message sent after `close()` must not bring the connection back. A late send after the user
     * left a room once reconnected to it and kept them listed as a participant.
     */
    @Test fun aSendAfterCloseDoesNotReconnect() = runTest {
        val transport = FakeTransport(Outcome.Open())
        val (socket, _, log) = makeSocket(transport)
        socket.connect()
        runCurrent()
        assertEquals(listOf("open"), log.entries)
        socket.close()
        assertEquals(SendOutcome.ENQUEUED, socket.sendReportingOutcome(WebSocketMessage.Text("late")))
        advanceTimeBy(3600.seconds)
        assertEquals(1, transport.requests.size)
        assertEquals(ReconnectingWebSocket.ReadyState.CLOSED, socket.readyState)
    }

    /** A policy may do anything, also fail. That must not take the caller's scope down. */
    @Test fun aPolicyThatThrowsStopsTheSocket() = runTest {
        val policies = listOf<ReconnectionPolicy>(
            { error("no token") },
            { withTimeout(1.milliseconds) { delay(1.seconds); ReconnectionDecision.Reconnect } },
        )
        for (policy in policies) {
            val (socket, _, log) = makeSocket(FakeTransport(Outcome.Refuse(401), Outcome.Open()), shouldReconnect = policy)
            socket.connect()
            runCurrent()
            advanceTimeBy(1.seconds)
            assertEquals(listOf("disconnected:handshake(401):stop"), log.entries)
            assertEquals(ReconnectingWebSocket.ReadyState.CLOSED, socket.readyState)
            socket.connect()
            runCurrent()
            assertEquals("open", log.entries.last())
        }
    }

    /** A request that cannot be built, because a token could not be refreshed for example, is tried again. */
    @Test fun aRequestThatCannotBeBuiltIsAFailedAttempt() = runTest {
        var attempts = 0
        val socket = ReconnectingWebSocket(backgroundScope, startClosed, FakeTransport(Outcome.Open())) {
            attempts += 1
            if (attempts == 1) throw IOException("offline")
            exampleRequest
        }
        val log = EventLog(socket, backgroundScope)
        socket.connect()
        advanceTimeBy(4.seconds)
        assertEquals(listOf("disconnected:failed:retry", "open"), log.entries)
    }
}

class UnreadMessagesTests {
    /**
     * A collector that does not read must not fill the memory. It loses its messages, and the socket
     * reconnects so that everyone knows to fetch what was missed.
     */
    @Test fun disconnectsWhenACollectorFallsBehind() = runTest {
        val first = FakeConnection()
        val transport = FakeTransport(Outcome.Open(first), Outcome.Open())
        val (socket, _, log) = makeSocket(transport, options = startClosed.copy(maxUnreadBytes = 1000))
        val slow = socket.events
        socket.connect()
        runCurrent()
        repeat(20) {
            first.deliver("x".repeat(100))
            runCurrent()
        }
        assertEquals(listOf(false, true), log.openIsReconnection)
        assertEquals(1001, first.closeCode)
        assertTrue("disconnected:failed:retry" in log.entries)
        assertEquals(listOf("open", "disconnected:failed:retry", "open"), slow.take(3).toList().map(EventLog::describe))
    }

    /** Neither a collector that has stopped nor one that never started may hold the others back. */
    @Test fun aCollectorThatIsGoneDoesNotCount() = runTest {
        val connection = FakeConnection()
        val (socket, _, log) = makeSocket(FakeTransport(Outcome.Open(connection)), options = startClosed.copy(maxUnreadBytes = 1000))
        val stopped = socket.events
        socket.connect()
        stopped.take(1).toList()
        repeat(50) {
            connection.deliver("x".repeat(100))
            runCurrent()
        }
        assertNull(connection.closeCode)
        assertEquals(51, log.entries.size)
    }

    @Test fun aFlowIsCollectedOnce() = runTest {
        val (socket, _, _) = makeSocket(FakeTransport(Outcome.Open()))
        val events = socket.events
        socket.connect()
        events.take(1).toList()
        assertTrue(runCatching { events.take(1).toList() }.exceptionOrNull() is IllegalStateException)
    }

    @Test fun readsInOrder() = runTest {
        val buffer = EventBuffer()
        fun message(text: String) = WebSocketEvent.Message(WebSocketMessage.Text(text))
        // Never refused for its size alone.
        assertTrue(buffer.append(message("large"), limit = 1))
        assertFalse(buffer.append(message("more"), limit = 1))
        for (index in 0 until 5) assertTrue(buffer.append(message("$index"), limit = 1000))
        for (index in 0 until 5) assertEquals(message("$index"), buffer.next())
    }
}

/** What is printed must not repeat the URL of a request: a token may be in its query. */
class LogTests {
    @Test fun aNetworkingErrorIsReducedToItsClass() = runTest {
        val error = IOException("The connection to wss://party.example.com/parties/main/lobby?token=s3cret was lost.")
        val event = WebSocketEvent.Disconnected(Disconnection.Failed(error), willReconnect = true)
        assertEquals("Disconnected(disconnection=Failed(IOException), willReconnect=true)", event.toString())
        assertEquals("The handshake failed (401).", WebSocketHandshakeException(401, cause = error).message)
    }

    @Test fun theOtherDisconnectionsKeepWhatTheServerSaid() {
        assertEquals("HandshakeFailed(401)", Disconnection.HandshakeFailed(401).toString())
        assertEquals("HandshakeFailed(429, retryAfter: 30s)", Disconnection.HandshakeFailed(429, 30.seconds).toString())
        assertEquals("HandshakeFailed(no response)", Disconnection.HandshakeFailed(null).toString())
        assertEquals("ConnectionTimedOut", Disconnection.ConnectionTimedOut.toString())
        assertEquals("Closed(1000, ended)", Disconnection.Closed(1000, "ended").toString())
        assertEquals("Closed(1006)", Disconnection.Closed(1006).toString())
    }

    @Test fun theDelayIsAReadableNumber() {
        assertEquals(3.9, ReconnectionOptions().delay(forAttempt = 2).toDouble(DurationUnit.SECONDS), 0.0001)
    }
}
