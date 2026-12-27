package io.github.instantraaamen.partysocket

import java.io.IOException
import java.net.ServerSocket
import java.net.Socket
import java.security.MessageDigest
import java.util.Base64
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.concurrent.thread
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import mockwebserver3.MockResponse
import mockwebserver3.MockWebServer
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.ByteString.Companion.encodeUtf8

/** Sends everything back. "close" makes it close the connection with code 4000. */
private class Echo : WebSocketListener() {
    val closes = CopyOnWriteArrayList<Int>()
    @Volatile var isGone = false

    override fun onMessage(webSocket: WebSocket, text: String) {
        if (text == "close") webSocket.close(4000, "asked to close") else webSocket.send(text)
    }

    override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
        webSocket.send(bytes)
    }

    override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
        closes.add(code)
        webSocket.close(1000, null)
    }

    override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
        isGone = true
    }
}

/** These use a real network on this machine and a real clock. */
class OkHttpWebSocketTransportTests {
    private val scope = CoroutineScope(Dispatchers.Default + Job())
    private val transport = OkHttpWebSocketTransport()
    private val server = MockWebServer().also { it.start() }

    @AfterTest fun stop() {
        scope.cancel()
        server.close()
    }

    private val request: Request get() = Request.Builder().url(server.url("/parties/main/lobby")).build()

    private fun upgrade(listener: WebSocketListener = Echo()) = MockResponse.Builder().webSocketUpgrade(listener).build()

    private fun socket(url: String, options: ReconnectionOptions = ReconnectionOptions(), policy: ReconnectionPolicy = { ReconnectionDecision.Reconnect }): Pair<ReconnectingWebSocket, EventLog> {
        val quick = options.copy(minReconnectionDelay = 50.milliseconds, maxReconnectionDelay = 200.milliseconds, startClosed = true)
        val socket = ReconnectingWebSocket(scope, quick, transport, policy) { Request.Builder().url(url).build() }
        return socket to EventLog(socket, scope)
    }

    @Test fun carriesTextAndBytesAndTheReasonOfAClose() = runBlocking {
        server.enqueue(upgrade())
        val connection = transport.connect(request, pingInterval = null)
        connection.send(WebSocketMessage.Text("héllo"))
        connection.send(WebSocketMessage.Binary("bytes".encodeUtf8()))
        assertEquals(WebSocketMessage.Text("héllo"), connection.receive())
        assertEquals(WebSocketMessage.Binary("bytes".encodeUtf8()), connection.receive())
        connection.send(WebSocketMessage.Text("close"))
        val closed = assertFailsWith<WebSocketCloseException> { connection.receive() }
        assertEquals(4000 to "asked to close", closed.code to closed.reason)
    }

    @Test fun closesWithTheCodeThatWasGiven() = runBlocking {
        val echo = Echo()
        server.enqueue(upgrade(echo))
        val connection = transport.connect(request, pingInterval = null)
        connection.close(1001, null)
        assertEquals(1001, assertFailsWith<WebSocketCloseException> { connection.receive() }.code)
        eventually { echo.closes.toList() == listOf(1001) }
        // Neither the code nor the reason may be sent.
        connection.close(1006, "x".repeat(200))
    }

    @Test fun reportsWhyTheHandshakeFailed() = runBlocking {
        server.enqueue(MockResponse.Builder().code(429).addHeader("Retry-After", "7").build())
        val limited = assertFailsWith<WebSocketHandshakeException> { transport.connect(request, null) }
        assertEquals(429 to 7.seconds, limited.statusCode to limited.retryAfter)

        val request = request
        server.close()
        assertNull(assertFailsWith<WebSocketHandshakeException> { transport.connect(request, null) }.statusCode)
    }

    /** The header fields and the messages must not go to a host the app did not choose. */
    @Test fun doesNotFollowARedirect() = runBlocking {
        MockWebServer().use { target ->
            target.start()
            server.enqueue(MockResponse.Builder().code(302).addHeader("Location", target.url("/elsewhere")).build())
            val following = OkHttpWebSocketTransport(OkHttpClient.Builder().followRedirects(true).build())
            val refused = assertFailsWith<WebSocketHandshakeException> { following.connect(request, null) }
            assertEquals(302, refused.statusCode)
            assertEquals(0, target.requestCount)
        }
    }

    @Test fun echoesReconnectsAndPings() = runBlocking {
        val echo = Echo()
        repeat(3) { server.enqueue(upgrade(echo)) }
        val (socket, log) = socket(server.url("/").toString(), ReconnectionOptions(pingInterval = 100.milliseconds))
        socket.connect()
        socket.send("hello")
        eventually { log.entries == listOf("open", "message:hello") }
        // A connection that survives several pings is being answered.
        delay(350.milliseconds)
        assertEquals(listOf("open", "message:hello"), log.entries)

        socket.send("close")
        eventually { log.entries.count { it == "open" } == 2 }
        assertTrue("disconnected:closed(4000):retry" in log.entries)
        socket.send("again")
        eventually { log.entries.last() == "message:again" }

        socket.close()
        eventually { log.entries.last() == "disconnected:closed(1000):stop" }
        delay(300.milliseconds)
        assertEquals(2, server.requestCount)
    }

    /** What a phone sees after it changed networks: the handshake was fine, and then nothing. */
    @Test fun reconnectsWhenTheServerGoesSilent() = runBlocking {
        ServerSocket(0).use { silent ->
            val accepted = CopyOnWriteArrayList<Socket>()
            thread(isDaemon = true) {
                try {
                    while (true) accepted.add(silent.accept().also(::shakeHands))
                } catch (_: IOException) {
                    // The test has ended.
                }
            }
            val (socket, log) = socket("http://127.0.0.1:${silent.localPort}", ReconnectionOptions(pingInterval = 100.milliseconds))
            socket.connect()
            eventually { log.openIsReconnection.size >= 2 }
            assertTrue("disconnected:failed:retry" in log.entries)
            accepted.forEach(Socket::close)
        }
    }

    /** Answers the handshake. Nothing is read or written after it. */
    private fun shakeHands(socket: Socket) {
        val key = socket.getInputStream().bufferedReader().lineSequence().takeWhile { it.isNotEmpty() }
            .first { it.startsWith("Sec-WebSocket-Key:", ignoreCase = true) }.substringAfter(":").trim()
        val digest = MessageDigest.getInstance("SHA-1").digest("${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11".toByteArray())
        val answer = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
            "Sec-WebSocket-Accept: ${Base64.getEncoder().encodeToString(digest)}\r\n\r\n"
        socket.getOutputStream().write(answer.toByteArray())
    }

    @Test fun cancellingTheScopeEndsTheConnection() = runBlocking {
        val echo = Echo()
        server.enqueue(upgrade(echo))
        val (socket, log) = socket(server.url("/").toString())
        socket.connect()
        eventually { log.entries == listOf("open") }
        scope.cancel()
        eventually { echo.isGone || echo.closes.isNotEmpty() }
    }
}
