# kotlin-partysocket

Android と JVM のための、再接続つきの WebSocket クライアントです。オプションは [PartySocket](https://docs.partykit.io/reference/partysocket-api/) に合わせています。

[English](README.md)

OkHttp は WebSocket を開けますが、切れてもつなぎ直しません。バックオフ、送信の列、「このコールバックは古い接続のものか」の判定は、アプリが自分で書くことになります。このライブラリはその部分です。[swift-partysocket](https://github.com/instantraaamen/swift-partysocket) の Kotlin 版です。

非公式のクライアントで、Cloudflare とは関係ありません。素の WebSocket を話すので、どのサーバにも使えます。

## 使い方

まだ公開していません。`./gradlew publishToMavenLocal` で手元の Maven リポジトリに入れて使います。

```kotlin
val socket = PartySocket(PartySocketOptions(host = "party.example.com", room = "lobby"), scope)

scope.launch {
  socket.events.collect { event ->
    if (event is WebSocketEvent.Message) println(event.message)
  }
}

socket.send("hello")
```

- 接続先は `wss://<host>/parties/main/<room>?_pk=<id>` です(PartySocket と同じ)。
- 接続は `scope` が続くあいだ生きます。先に終えるときは `close()` を呼びます。
- `query` と `headers` は接続のたびに呼ばれるので、トークンを取り直せます。
- 再接続のオプション名と既定値は JS 版と同じです(`minReconnectionDelay` 3 秒、`maxReconnectionDelay` 10 秒 など)。
- 切断中に送ったメッセージは溜めて、次の接続で送ります。サーバが接続時に全状態を送る設計なら、`maxEnqueuedMessages` を `0` にしてください。
- 切断の理由ごとに「やめる」「この時間だけ待つ」を決められます。サーバが `Retry-After` を返したら、その値が渡されます。
- `Open` の `isReconnection` で、最初の接続か再接続かが分かります。切れている間のメッセージは送り直されないので、再接続のときに状態を取り直してください。

swift-partysocket と違い、`verifyConnection()` と `pongTimeout` はありません。OkHttp に「今 ping する」方法が無いためです。黙ったままの接続には、`pingInterval` の 1〜2 倍の時間で気づきます。

PartyKit 以外のサーバには `ReconnectingWebSocket` を使います。JS 版との対応表を含め、詳しくは [README.md](README.md) を見てください。

## テスト

`./gradlew build` で単体テストが走ります。`scripts/integration-test.sh` は、本物の PartyServer を `wrangler dev` で立てて、そこへつなぐテストを走らせます(Node.js が要ります)。

## ライセンス

MIT
