import io.github.instantraaamen.partysocket.PartySocket
import io.github.instantraaamen.partysocket.PartySocketOptions
import java.time.LocalTime
import java.time.temporal.ChronoUnit
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking

/**
 * Prints what happens to a connection. Stop the server and start it again to see it come back.
 *
 *     ./gradlew :example:run --args="localhost:8799 lobby"
 */
fun main(arguments: Array<String>): Unit = runBlocking {
    val host = arguments.getOrElse(0) { "localhost:8799" }
    val room = arguments.getOrElse(1) { "lobby" }
    val socket = PartySocket(PartySocketOptions(host = host, room = room), scope = this)
    launch {
        socket.events.collect { println("${LocalTime.now().truncatedTo(ChronoUnit.MILLIS)} $it") }
    }
    socket.send("hello")
}
