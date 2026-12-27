package io.github.instantraaamen.partysocket

import java.util.UUID
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.Request

/** Where a party lives and how to reach it. The names match PartySocket for JavaScript. */
public data class PartySocketOptions(
    /** The host of the server, with or without a scheme, such as `party.example.com`. */
    val host: String,
    /** The room to connect to. */
    val room: String,
    /** The party to connect to. */
    val party: String = "main",
    /** The first path component. */
    val prefix: String = "parties",
    /** Replaces `<prefix>/<party>/<room>` entirely when set. */
    val basePath: String? = null,
    /** Extra path after the room, without a leading slash. */
    val path: String? = null,
    /**
     * `ws` or `wss`. Defaults to `ws` for localhost and private addresses and `wss` otherwise. A host
     * given with `wss://` or `https://` always gets `wss`. Called `protocol` in PartySocket for
     * JavaScript.
     */
    val scheme: String? = null,
    /**
     * The connection id, sent as `_pk`. Reconnections keep it, so the server can recognise a
     * returning client.
     */
    val id: String = UUID.randomUUID().toString(),
    /** Query items for each attempt, for example a fresh token. */
    val query: suspend () -> Map<String, String> = { emptyMap() },
    /** The subprotocols to offer for each attempt, sent as `Sec-WebSocket-Protocol`. */
    val protocols: suspend () -> List<String> = { emptyList() },
    /** Whether to skip the warning for a party or room name that contains a slash. */
    val disableNameValidation: Boolean = false,
    /**
     * Addition: header fields for each attempt, for example `Authorization`. Browsers cannot set
     * headers on a WebSocket, native clients can.
     */
    val headers: suspend () -> Map<String, String> = { emptyMap() },
    /** How to reconnect. PartySocket for JavaScript takes these options at the top level. */
    val reconnection: ReconnectionOptions = ReconnectionOptions(),
) {
    private val address get() = PartyAddress(host, room, party, prefix, basePath, path, scheme)

    /**
     * The URL of the room, without a query.
     *
     * @throws IllegalArgumentException when [path] starts with a slash, when the parts do not form a
     *   URL, or when the party or room name has a `.` or `..` between its slashes, which would lead to
     *   another path of the server.
     */
    public fun roomUrl(): String = address.url(secure = "wss", plain = "ws")

    /** Builds the request for one attempt. */
    public suspend fun makeRequest(): Request {
        val url = address.httpUrl().appending(listOf("_pk" to id), query())
        val request = Request.Builder().url(url)
        for ((field, value) in headers()) request.header(field, value)
        val protocols = protocols()
        if (protocols.isNotEmpty()) request.header("Sec-WebSocket-Protocol", protocols.joinToString(", "))
        return request.build()
    }

    /** What decides who receives a message: the address and the connection id. */
    internal val destination: List<Any?> get() = listOf(address, id)

    /** What PartySocket for JavaScript warns about on the console. */
    internal val nameWarnings: List<String>
        get() = if (disableNameValidation) emptyList() else listOf("party" to party, "room" to room)
            .filter { (_, name) -> "/" in name }
            .map { (kind, _) ->
                "PartySocket: the $kind name contains a forward slash, which may cause routing issues. " +
                    "Use a name without slashes, or set disableNameValidation to silence this warning."
            }
}

/**
 * Where to send an HTTP request to a party. The names match `PartyFetchOptions` in PartySocket for
 * JavaScript.
 */
public data class PartyFetchOptions(
    /** The host of the server, with or without a scheme. */
    val host: String,
    /** The room to address. */
    val room: String,
    /** The party to address. */
    val party: String = "main",
    /** The first path component. */
    val prefix: String = "parties",
    /** Replaces `<prefix>/<party>/<room>` entirely when set. */
    val basePath: String? = null,
    /** Extra path after the room, without a leading slash. */
    val path: String? = null,
    /**
     * `http` or `https`. Defaults to `http` for localhost and private addresses and `https`
     * otherwise. A host given with `https://` or `wss://` always gets `https`. Called `protocol` in
     * PartySocket for JavaScript.
     */
    val scheme: String? = null,
    /** Query items for the request. */
    val query: suspend () -> Map<String, String> = { emptyMap() },
) {
    /** Builds the request. */
    public suspend fun makeRequest(): Request {
        val address = PartyAddress(host, room, party, prefix, basePath, path, scheme)
        return Request.Builder().url(address.httpUrl().appending(emptyList(), query())).build()
    }
}

/** The address rules shared by sockets and HTTP requests. */
internal data class PartyAddress(
    val host: String,
    val room: String,
    val party: String,
    val prefix: String,
    val basePath: String?,
    val path: String?,
    val scheme: String?,
) {
    fun url(secure: String, plain: String): String {
        val url = httpUrl()
        return (if (url.isHttps) secure else plain) + url.toString().removePrefix(url.scheme)
    }

    /** The address as OkHttp wants it, with `http` for `ws` and `https` for `wss`. */
    fun httpUrl(): HttpUrl {
        require(path?.startsWith("/") != true) { "The path must not start with a slash." }
        var host = host
        var asksForTls = false
        for (scheme in listOf("https://", "http://", "wss://", "ws://")) {
            if (!host.startsWith(scheme)) continue
            host = host.removePrefix(scheme)
            asksForTls = asksForTls || scheme == "https://" || scheme == "wss://"
        }
        host = host.removeSuffix("/")
        // OkHttp skips extra slashes, so the first part of the path would become the host.
        require(host.isNotEmpty() && !host.startsWith("/") && !host.startsWith("\\")) { "The host is empty." }

        val scheme = when (scheme) {
            null -> if (!asksForTls && isLocal(host)) "http" else "https"
            "ws", "http" -> "http"
            "wss", "https" -> "https"
            else -> throw IllegalArgumentException("The scheme is not one of ws, wss, http and https.")
        }
        val base = basePath?.ifEmpty { null } ?: "${prefix.ifEmpty { "parties" }}/${pathName(party)}/${pathName(room)}"
        val extra = path?.ifEmpty { null }?.let { "/$it" } ?: ""
        return requireNotNull("$scheme://$host/$base$extra".toHttpUrlOrNull()) {
            "The host, party, room and path do not form a URL."
        }
    }

    companion object {
        private val escapes = listOf("%25" to "%", "%2E" to ".", "%2F" to "/", "%5C" to "\\")

        /**
         * A party or room name as it goes into the path.
         *
         * The name may come from a link that someone else wrote. Slashes and escapes stay as they are,
         * as in PartySocket for JavaScript, but the name cannot climb out of its place in the path or
         * cut the rest of it off.
         */
        fun pathName(name: String): String {
            // OkHttp leaves tabs and line breaks out of a URL, which would turn ".\t." into "..", and
            // reads a backslash as a slash.
            val escaped = buildString {
                for (character in name) {
                    if (character < ' ' || character == '\u007F' || character in "?#\\") {
                        append('%').append(character.code.toString(16).uppercase().padStart(2, '0'))
                    } else {
                        append(character)
                    }
                }
            }
            // Servers differ in when they undo escapes, so look at the name with all of them undone.
            var decoded = escaped
            do {
                val previous = decoded
                for ((escape, character) in escapes) decoded = decoded.replace(escape, character, ignoreCase = true)
            } while (decoded != previous)
            require(decoded.split('/', '\\').none { it == "." || it == ".." }) {
                "A party or room name must not have a . or .. between its slashes."
            }
            return escaped
        }

        /**
         * Whether the host is this machine or an address of a private network. A name such as
         * `10.example.com` is neither.
         */
        fun isLocal(host: String): Boolean {
            if (listOf("localhost:", "127.0.0.1:", "[::ffff:7f00:1]:").any { host.startsWith(it) }) return true
            val parts = host.takeWhile { it != ':' && it != '/' }.split('.').map { part ->
                part.takeIf { it.isNotEmpty() && it.all { digit -> digit in '0'..'9' } }?.toIntOrNull()?.takeIf { it <= 255 }
            }
            if (parts.size != 4 || null in parts) return false
            val second = parts[1] ?: return false
            return when (parts[0]) {
                10 -> true
                172 -> second in 16..31
                192 -> second == 168
                else -> false
            }
        }
    }
}

/** Appends `defaults` and then `query`, sorted by name so that the URL is stable. */
private fun HttpUrl.appending(defaults: List<Pair<String, String>>, query: Map<String, String>): HttpUrl {
    val builder = newBuilder()
    for ((name, value) in defaults + query.toList().sortedBy { it.first }) builder.addQueryParameter(name, value)
    return builder.build()
}
