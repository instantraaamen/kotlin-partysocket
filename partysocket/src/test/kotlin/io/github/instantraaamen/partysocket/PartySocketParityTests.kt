package io.github.instantraaamen.partysocket

import io.github.instantraaamen.partysocket.FakeTransport.Outcome
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlin.time.DurationUnit
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest

/** Behaviour that is checked against PartySocket for JavaScript, option by option. */
class PartySocketParityTests {
    @Test fun defaultsMatchTheJavaScriptClient() {
        val options = ReconnectionOptions()
        assertEquals(3.seconds, options.minReconnectionDelay)
        assertEquals(10.seconds, options.maxReconnectionDelay)
        assertEquals(1.3, options.reconnectionDelayGrowFactor)
        assertEquals(5.seconds, options.minUptime)
        assertEquals(4.seconds, options.connectionTimeout)
        assertEquals(Int.MAX_VALUE, options.maxRetries)
        assertEquals(Int.MAX_VALUE, options.maxEnqueuedMessages)
        assertFalse(options.startClosed)
        // The additions change nothing unless they are asked for, except the keep-alive ping.
        assertFalse(options.enqueuesOnlyWhileConnecting)
        assertNull(options.jitter)
        assertNull(options.debugLogger)
        assertEquals(30.seconds, options.pingInterval)
    }

    @Test fun delaysFollowTheJavaScriptFormula() {
        // min * grow^(retry - 1), capped at max. Retry 0 is the first connection.
        for ((attempt, seconds) in listOf(0.0, 3.0, 3.9, 5.07, 6.591, 8.5683, 10.0, 10.0).withIndex()) {
            assertEquals(seconds, ReconnectionOptions().delay(forAttempt = attempt).toDouble(DurationUnit.SECONDS), 0.0001)
        }
    }

    @Test fun rejectsAPathThatStartsWithASlash() {
        assertFailsWith<IllegalArgumentException> { options(path = "/extra").roomUrl() }
    }

    @Test fun offersSubprotocols() = runTest {
        val request = PartySocketOptions(host = "app.example.dev", room = "lobby", protocols = { listOf("v2", "v1") }).makeRequest()
        assertEquals("v2, v1", request.header("Sec-WebSocket-Protocol"))
        assertNull(options().makeRequest().header("Sec-WebSocket-Protocol"))
    }

    @Test fun warnsAboutSlashesInNames() {
        assertTrue(options().nameWarnings.isEmpty())
        assertEquals(1, options(room = "a/b").nameWarnings.size)
        assertEquals(2, options(room = "a/b", party = "c/d").nameWarnings.size)
        assertTrue(options(room = "a/b").copy(disableNameValidation = true).nameWarnings.isEmpty())
    }

    @Test fun fetchAddressesThePartyOverHttp() = runTest {
        val remote = PartyFetchOptions(
            host = "app.example.dev", room = "lobby", party = "chat", path = "state", query = { mapOf("since" to "42") },
        ).makeRequest()
        assertEquals("https://app.example.dev/parties/chat/lobby/state?since=42", remote.url.toString())
        val local = PartyFetchOptions(host = "localhost:8787", room = "lobby").makeRequest()
        assertEquals("http://localhost:8787/parties/main/lobby", local.url.toString())
    }

    private fun options(room: String = "lobby", party: String = "main", path: String? = null) =
        PartySocketOptions(host = "app.example.dev", room = room, party = party, path = path, id = "client-1", reconnection = startClosed)

    private fun TestScope.socket(vararg outcomes: Outcome): Triple<PartySocket, FakeTransport, EventLog> {
        val transport = FakeTransport(*outcomes)
        val socket = PartySocket(options(), backgroundScope, transport)
        return Triple(socket, transport, EventLog(socket.socket, backgroundScope))
    }

    @Test fun updatePropertiesMovesTheNextConnection() = runTest {
        val (socket, transport, log) = socket(Outcome.Open(), Outcome.Open())
        socket.connect()
        runCurrent()
        assertEquals("wss://app.example.dev/parties/main/lobby", socket.roomUrl)

        socket.updateProperties { it.copy(room = "garden") }
        assertEquals("garden", socket.room)
        socket.reconnect()
        runCurrent()
        assertEquals(2, log.entries.count { it == "open" })
        assertEquals(
            listOf(
                "https://app.example.dev/parties/main/lobby?_pk=client-1",
                "https://app.example.dev/parties/main/garden?_pk=client-1",
            ),
            transport.requests.map { it.url.toString() },
        )
    }

    /** PartySocket for JavaScript sends what was waiting for one room to the next one. */
    @Test fun aWaitingMessageDoesNotFollowToAnotherRoom() = runTest {
        val connection = FakeConnection()
        val (socket, _, _) = socket(Outcome.Open(connection))
        socket.send("for the lobby")
        socket.updateProperties { it.copy(room = "garden") }
        socket.send("for the garden")
        // A fresh token does not change who receives a message.
        socket.updateProperties { it.copy(query = { mapOf("token" to "fresh") }) }
        socket.connect()
        runCurrent()
        assertEquals(texts("for the garden"), connection.sent)
    }

    @Test fun aMessageSentDuringTheHandshakeDoesNotFollowEither() = runTest {
        val connection = FakeConnection()
        val (socket, _, _) = socket(Outcome.Hang, Outcome.Open(connection))
        socket.connect()
        runCurrent()
        socket.send("for the lobby")
        socket.updateProperties { it.copy(room = "garden") }
        socket.reconnect()
        socket.send("for the garden")
        runCurrent()
        assertEquals(texts("for the garden"), connection.sent)
    }

    /** Between the change and the reconnection the old connection is still open. */
    @Test fun aMessageForTheNextRoomDoesNotGoToThisOne() = runTest {
        val first = FakeConnection()
        val second = FakeConnection()
        val (socket, _, _) = socket(Outcome.Open(first), Outcome.Open(second))
        socket.connect()
        runCurrent()
        socket.updateProperties { it.copy(room = "garden") }
        assertEquals(SendOutcome.ENQUEUED, socket.socket.sendReportingOutcome(WebSocketMessage.Text("for the garden")))
        socket.reconnect()
        runCurrent()
        assertEquals(texts("for the garden"), second.sent)
        assertTrue(first.sent.isEmpty())
    }

    @Test fun drainsMessagesThatNeverLeft() = runTest {
        val (socket, _, _) = socket()
        socket.send("one")
        socket.send("two")
        assertEquals(texts("one", "two"), socket.drainQueuedMessages())
        assertTrue(socket.drainQueuedMessages().isEmpty())
    }

    @Test fun debugLoggerSeesTheStepsAndTheTransportThePingInterval() = runTest {
        val lines = CopyOnWriteArrayList<String>()
        val transport = FakeTransport(Outcome.Open())
        val (socket, _, _) = makeSocket(transport, options = startClosed.copy(debugLogger = { lines.add(it) }))
        socket.connect()
        runCurrent()
        assertEquals(listOf("connect 0, delay 0s", "open"), lines)
        assertEquals(listOf(30.seconds), transport.pingIntervals.toList())
    }

    @Test fun sendReportsWhatBecameOfTheMessage() = runTest {
        val connection = FakeConnection()
        val (socket, _, _) = makeSocket(FakeTransport(Outcome.Open(connection)), options = startClosed.copy(maxEnqueuedMessages = 1))
        assertEquals(SendOutcome.ENQUEUED, socket.sendReportingOutcome(WebSocketMessage.Text("one")))
        assertEquals(SendOutcome.DROPPED, socket.sendReportingOutcome(WebSocketMessage.Text("two")))
        socket.connect()
        runCurrent()
        assertEquals(SendOutcome.SENT, socket.sendReportingOutcome(WebSocketMessage.Text("three")))
        assertEquals(texts("one", "three"), connection.sent)
    }
}

class PartySocketOptionsTests {
    private fun url(host: String, scheme: String? = null) = PartySocketOptions(host = host, room = "r", scheme = scheme).roomUrl()

    @Test fun buildsThePartyUrl() {
        assertEquals("wss://app.example.dev/parties/main/lobby", PartySocketOptions(host = "app.example.dev", room = "lobby").roomUrl())
        assertEquals(
            "wss://app.example.dev/parties/chat/lobby/extra",
            PartySocketOptions(host = "https://app.example.dev/", room = "lobby", party = "chat", path = "extra").roomUrl(),
        )
        assertEquals(
            "wss://app.example.dev/ws/lobby",
            PartySocketOptions(host = "app.example.dev", room = "lobby", basePath = "ws/lobby").roomUrl(),
        )
    }

    @Test fun usesPlainWebSocketsLocally() {
        for (host in listOf("localhost:8787", "127.0.0.1:8787", "192.168.1.5:8787", "10.0.0.2", "172.16.0.9", "http://10.0.0.2")) {
            assertTrue(url(host).startsWith("ws://"), host)
        }
        // Names that only begin like a private address.
        for (host in listOf("172.32.0.1", "10.example.com", "192.168.example.com", "172.16.example.com", "10.0.0.2.example.com")) {
            assertTrue(url(host).startsWith("wss://"), host)
        }
        // TLS that was asked for is not taken away.
        for (host in listOf("wss://10.0.0.2", "https://localhost:8787")) assertTrue(url(host).startsWith("wss://"), host)
        assertTrue(url("localhost:8787", scheme = "wss").startsWith("wss://"))
        assertFailsWith<IllegalArgumentException> { url("h.example", scheme = "ftp") }
        for (host in listOf("", "https://", "/", "//evil.example", "\\\\evil.example")) {
            assertFailsWith<IllegalArgumentException>(host) { url(host) }
        }
    }

    @Test fun aPlusInTheQueryStaysAPlus() = runTest {
        val request = PartySocketOptions(host = "h.example", room = "r", id = "1", query = { mapOf("token" to "a+b/c=&d") }).makeRequest()
        assertEquals("https://h.example/parties/main/r?_pk=1&token=a%2Bb%2Fc%3D%26d", request.url.toString())
        assertEquals("a+b/c=&d", request.url.queryParameter("token"))
    }

    /** A room name may come from a link that someone else wrote. */
    @Test fun aNameCannotClimbOutOfItsPath() {
        val names = listOf(
            "..", ".", "../admin", "a/../../admin", "%2e%2e/admin", "%252e%252e/admin", "%zz/%2E%2e/admin", "..%2Fadmin",
            "..\\admin", "a/..",
        )
        for (name in names) {
            assertFailsWith<IllegalArgumentException>(name) { PartySocketOptions(host = "h.example", room = name).roomUrl() }
            assertFailsWith<IllegalArgumentException>(name) { PartySocketOptions(host = "h.example", room = "r", party = name).roomUrl() }
        }
        // OkHttp leaves these characters out, and what is left would be "..".
        for (name in listOf(".\t./admin", ".\n.", "\r..", ".\u000C.")) {
            val url = PartySocketOptions(host = "h.example", room = name).roomUrl()
            assertTrue(url.startsWith("wss://h.example/parties/main/") && "%0" in url, url)
        }
    }

    @Test fun aNameCannotCutThePathOff() {
        assertEquals(
            "wss://h.example/parties/main/what%3F%231/extra",
            PartySocketOptions(host = "h.example", room = "what?#1", path = "extra").roomUrl(),
        )
        assertEquals("wss://h.example/parties/main/a%5Cb", PartySocketOptions(host = "h.example", room = "a\\b").roomUrl())
        // Slashes, escapes and dots inside a name stay as they are.
        for (name in listOf("a/b", "a%20b", "v1.2", "...", "a..b")) {
            assertEquals("wss://h.example/parties/main/$name", PartySocketOptions(host = "h.example", room = name).roomUrl())
        }
    }

    @Test fun requestCarriesIdQueryAndHeaders() = runTest {
        val request = PartySocketOptions(
            host = "app.example.dev", room = "lobby", id = "client-1",
            query = { mapOf("token" to "abc") }, headers = { mapOf("Authorization" to "Bearer xyz") },
        ).makeRequest()
        assertEquals("https://app.example.dev/parties/main/lobby?_pk=client-1&token=abc", request.url.toString())
        assertEquals("Bearer xyz", request.header("Authorization"))
    }
}
