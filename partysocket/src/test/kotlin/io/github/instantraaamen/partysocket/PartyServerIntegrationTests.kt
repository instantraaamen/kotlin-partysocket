package io.github.instantraaamen.partysocket

import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import okhttp3.RequestBody.Companion.toRequestBody
import org.junit.Assume.assumeTrue

/**
 * Talks to a real PartyServer room. Run `scripts/integration-test.sh`, which starts the server and
 * sets `PARTYSOCKET_INTEGRATION_HOST`; without it these tests are skipped.
 */
class PartyServerIntegrationTests {
    private val host = System.getenv("PARTYSOCKET_INTEGRATION_HOST").orEmpty()
    private val scope = CoroutineScope(Dispatchers.Default + Job())

    @BeforeTest fun needsAServer() = assumeTrue("Set PARTYSOCKET_INTEGRATION_HOST.", host.isNotEmpty())

    @AfterTest fun stop() = scope.cancel()

    private fun hello(id: String, room: String) = """message:{"type":"hello","id":"$id","room":"$room"}"""

    private fun socket(room: String, id: String, party: String = "main", policy: ReconnectionPolicy = { ReconnectionDecision.Reconnect }): Pair<PartySocket, EventLog> {
        val reconnection = ReconnectionOptions(minReconnectionDelay = 100.milliseconds, minUptime = 50.milliseconds, startClosed = true)
        val socket = PartySocket(
            PartySocketOptions(host = host, room = room, party = party, id = id, reconnection = reconnection),
            scope, shouldReconnect = policy,
        )
        val log = EventLog(socket.socket, scope)
        socket.connect()
        return socket to log
    }

    @Test fun echoesMessagesSentBeforeAndAfterTheConnectionOpens() = runBlocking {
        val (socket, log) = socket(room = "echo", id = "client-1")
        socket.send("early")
        eventually { "message:early" in log.entries }
        assertTrue(hello("client-1", "echo") in log.entries)
        socket.send("late")
        eventually { log.entries.last() == "message:late" }
    }

    @Test fun reconnectsWithTheSameIdAfterTheServerClosesTheConnection() = runBlocking {
        val (socket, log) = socket(room = "flaky", id = "client-2")
        eventually { hello("client-2", "flaky") in log.entries }
        socket.send("close")
        eventually { log.entries.count { it == hello("client-2", "flaky") } == 2 }
        assertTrue("disconnected:closed(4000):retry" in log.entries)
    }

    @Test fun updatePropertiesMovesTheSocketToAnotherRoom() = runBlocking {
        val (socket, log) = socket(room = "first", id = "client-3")
        eventually { hello("client-3", "first") in log.entries }
        socket.updateProperties { it.copy(room = "second") }
        socket.reconnect()
        eventually { hello("client-3", "second") in log.entries }
    }

    @Test fun fetchReachesTheSameRoomOverHttp() = runBlocking {
        PartySocket.fetch(PartyFetchOptions(host = host, room = "over-http")) { post("".toRequestBody()) }.use { response ->
            assertEquals(200, response.code)
            assertEquals("""{"room":"over-http","method":"POST"}""", response.body.string())
        }
    }

    @Test fun aPartyThatDoesNotExistRefusesTheHandshake() = runBlocking {
        val (_, log) = socket(room = "lobby", id = "client-4", party = "missing") { ReconnectionDecision.Stop }
        // PartyServer answers 400 for a party it has no binding for.
        eventually { log.entries == listOf("disconnected:handshake(400):stop") }
    }
}
