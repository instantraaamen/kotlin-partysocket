# kotlin-partysocket

A reconnecting WebSocket client for Kotlin, with the options of [PartySocket](https://docs.partykit.io/reference/partysocket-api/). For Android and the JVM.

[日本語](README.ja.md)

[PartyKit](https://github.com/cloudflare/partykit) and PartyServer make real-time rooms on Cloudflare Durable Objects easy to write, and PartySocket is the client that keeps a browser connected to them. OkHttp opens a WebSocket but does not bring it back, so an Android app ends up writing its own backoff, send queue and "is this callback from the old connection?" checks. This library is that part, written once and tested. It is the counterpart of [swift-partysocket](https://github.com/instantraaamen/swift-partysocket).

It is an unofficial client and is not affiliated with Cloudflare. It speaks plain WebSocket, so it works with any server.

This is what the [example](example/src/main/kotlin/Main.kt) prints when its server is stopped for about twenty seconds and started again. The socket keeps trying, a little more slowly each time, and says so when it is back:

```
20:41:17.264 Open(isReconnection=false)
20:41:17.265 Message(message=Text(text={"type":"hello","id":"d789c01b-…","room":"lobby"}))
20:41:21.052 Disconnected(disconnection=Failed(EOFException), willReconnect=true)
20:41:24.124 Disconnected(disconnection=HandshakeFailed(no response), willReconnect=true)
20:41:28.071 Disconnected(disconnection=HandshakeFailed(no response), willReconnect=true)
20:41:33.186 Disconnected(disconnection=HandshakeFailed(no response), willReconnect=true)
20:41:39.847 Disconnected(disconnection=HandshakeFailed(no response), willReconnect=true)
20:41:48.483 Open(isReconnection=true)
20:41:48.483 Message(message=Text(text={"type":"hello","id":"d789c01b-…","room":"lobby"}))
```

## Installation

Not published yet. Until it is, build it into your local Maven repository with `./gradlew publishToMavenLocal`:

```kotlin
repositories { mavenLocal() }
dependencies { implementation("io.github.instantraaamen:partysocket:0.1.0-SNAPSHOT") }
```

It needs Java 11 bytecode, and brings OkHttp 5 and kotlinx-coroutines with it. It does not use the Android SDK.

## Usage

```kotlin
import io.github.instantraaamen.partysocket.*

val socket = PartySocket(PartySocketOptions(host = "party.example.com", room = "lobby"), scope)

scope.launch {
  socket.events.collect { event ->
    when (event) {
      is WebSocketEvent.Open -> println(if (event.isReconnection) "reconnected" else "connected")
      is WebSocketEvent.Message -> when (val message = event.message) {
        is WebSocketMessage.Text -> println("received ${message.text}")
        is WebSocketMessage.Binary -> Unit
      }
      is WebSocketEvent.Disconnected -> println("disconnected ${event.disconnection} ${event.willReconnect}")
    }
  }
}

socket.send("hello")
```

The socket connects to `wss://party.example.com/parties/main/lobby?_pk=<id>`, like PartySocket does. `party`, `prefix`, `basePath`, `path` and `id` are there too.

The connection lives as long as `scope`, for example a `viewModelScope`. Call `close()` to end it sooner. Each read of `events` is a new flow that can be collected once; it has every event from the moment it was read.

### Authentication

`query` and `headers` run before every attempt, so a token that expired while the app was in the background is refreshed on the way back:

```kotlin
PartySocketOptions(
  host = "party.example.com",
  room = "lobby",
  headers = { mapOf("Authorization" to "Bearer ${session.token()}") },
)
```

### Names from a link

A room name often comes from an invitation. A name that would climb to another path of the server, such as `../admin`, is refused with an `IllegalArgumentException`, but a slash is allowed: `lobby/admin` is a path below the room. Check the name yourself if your server has paths there. `basePath`, `path` and `prefix` are used as they are and must not come from someone else.

### Reconnection

`ReconnectionOptions` has the names and defaults of PartySocket for JavaScript:

| Option | Default |
|---|---|
| `minReconnectionDelay` | 3 s |
| `maxReconnectionDelay` | 10 s |
| `reconnectionDelayGrowFactor` | 1.3 |
| `minUptime` | 5 s |
| `connectionTimeout` | 4 s |
| `maxRetries` | unlimited |
| `maxEnqueuedMessages` | unlimited |
| `startClosed` | `false` |

and these additions:

| Option | Default | |
|---|---|---|
| `pingInterval` | 30 s | A connection that went silent when the network changed is given up when no pong has come back by the time the next ping is due. |
| `jitter` | none | A random factor on each delay, so that clients dropped together do not return together. |
| `enqueuesOnlyWhileConnecting` | `false` | Keeps only the messages sent during a handshake. |
| `maxUnreadBytes` | 64 MiB | A collector of `events` that falls further behind loses its unread messages, and the socket reconnects. |

Messages sent while disconnected are kept and sent on the next connection. If your server sends the full state on connect, set `enqueuesOnlyWhileConnecting`, or `maxEnqueuedMessages` to `0` to keep none.

`connect()`, `send()`, `close()` and `reconnect()` return at once, can be called from any thread, and take effect in call order.

### Deciding whether to reconnect

Some disconnections should not be retried, and some should be retried slowly:

```kotlin
val socket = PartySocket(options, scope, shouldReconnect = { disconnection ->
  when {
    disconnection !is Disconnection.HandshakeFailed -> ReconnectionDecision.Reconnect
    disconnection.statusCode == 404 -> ReconnectionDecision.Stop // nothing to connect to
    disconnection.statusCode == 429 -> // asked to slow down
      ReconnectionDecision.ReconnectAfter(disconnection.retryAfter ?: 60.seconds)
    else -> ReconnectionDecision.Reconnect
  }
})
```

The function can suspend, so it can refresh a token after a 401 before the next attempt.

### After a reconnection

`Open` with `isReconnection` is the moment to fetch whatever was missed. WebSocket messages are not sent again, so anything the server broadcast while the phone was offline is gone.

### Your own OkHttpClient

Pass it to the transport to share its threads, proxy and certificate pinner. Redirects are not followed, whatever the client says, because the header fields and the messages would go to a host the app did not choose.

```kotlin
PartySocket(options, scope, transport = OkHttpWebSocketTransport(client))
```

### Other servers

`ReconnectingWebSocket` takes a function that builds the request, and nothing else about the URL:

```kotlin
val socket = ReconnectingWebSocket(scope) {
  Request.Builder().url("https://example.com/socket").header("Authorization", "Bearer $token").build()
}
```

### Testing

Connections are opened through the `WebSocketTransport` interface. Pass your own implementation to drive a socket from a test without a network. Delays follow the clock of the scope, so `runTest` skips them.

## Coming from PartySocket for JavaScript

| JavaScript | Kotlin | |
|---|---|---|
| `host`, `room`, `party`, `prefix`, `basePath`, `path`, `id`, `protocols`, `disableNameValidation` | the same names on `PartySocketOptions` | |
| `protocol` | `scheme` | |
| `query` | `query` | A function that may suspend and may throw. |
| `shouldReconnectOnClose` | the `shouldReconnect` policy | Sees failed handshakes and timeouts as well, and can pick the delay. |
| `debug`, `debugLogger` | `debugLogger` | Logging is on when a logger is set. |
| `WebSocket` | the `transport` parameter | |
| – | `headers` | Addition. Browsers cannot set headers on a WebSocket. |
| `send(data)` returning a boolean | `send()`, or `sendReportingOutcome()` | The outcome is `SENT`, `ENQUEUED` or `DROPPED`. |
| `close(code, reason)`, `reconnect(code, reason)` | the same | |
| `updateProperties(options)` | `updateProperties { it.copy(room = "…") }` | Applies to the next attempt. Messages still waiting for the old address or id are not sent to the new one; take them out with `drainQueuedMessages()` first. Reconnection options are fixed at creation. |
| `drainQueuedMessages()` | `drainQueuedMessages()` | |
| `PartySocket.fetch(options, init)` | `PartySocket.fetch(options) { … }` | Returns an OkHttp `Response`. Close it. |
| `roomUrl`, `id`, `room`, `name` | `roomUrl`, `id`, `room`, `party` | |
| `readyState`, `retryCount` | `socket.socket.readyState`, `retryCount` | There is no `closing` state. |
| `addEventListener(…)` | `socket.events.collect { … }` | |
| `binaryType`, `bufferedAmount`, `extensions`, `protocol`, `url` | – | Not provided. |

The behaviour that is the same is pinned by `PartySocketParityTests`, and `scripts/integration-test.sh` runs the client against a real PartyServer room.

### Different from swift-partysocket

There is no `verifyConnection()` and no `pongTimeout`. OkHttp sends its own pings at a fixed interval and has no way to ask for one now. A dead connection is noticed one to two `pingInterval`s after it died. Call `reconnect()` when you know the network has changed.

## License

MIT. See [LICENSE](LICENSE).
