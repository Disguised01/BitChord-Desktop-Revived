package com.music.bitchord.desktop.connect

import java.net.URI
import java.net.http.HttpClient
import java.net.http.WebSocket
import java.nio.ByteBuffer
import java.security.interfaces.ECPublicKey
import java.time.Duration
import java.util.Base64
import java.util.concurrent.CompletionStage
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.ClosedReceiveChannelException
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.channels.Channel as Inbox

/**
 * One connection to a phone, from this side: the desktop dials, the phone listens — the same split
 * as `desktop/src/connect/link.ts` in TeamBitChord/BitChord-PC, and the handshake in
 * [ConnectProtocol]'s own words. The handshake is read as a sequence of frames, so it is written
 * as one: [ConnectSocket.next] waits for the next frame.
 */
internal data class Own(
    val id: String,
    val name: String,
    val platform: String,
    val form: String,
    val app: String,
)

internal class HandshakeException(val code: Code, message: String? = null) : Exception(message ?: code.name.lowercase()) {
    enum class Code { UNREACHABLE, TIMEOUT, PROTOCOL, VERSION, UNPAIRED, DECLINED, BUSY, CLOSED }
}

internal sealed interface Incoming {
    class Text(val text: String) : Incoming
    class Bytes(val bytes: ByteArray) : Incoming
    class Closed(val reason: String) : Incoming
}

/** A WebSocket as a queue of frames, so the handshake can be written top to bottom. */
internal class ConnectSocket private constructor() {
    private val inbox = Inbox<Incoming>(Inbox.UNLIMITED)
    private val sendLock = Mutex()
    private lateinit var ws: WebSocket

    @Volatile
    var closed = false
        private set

    private fun finish(reason: String) {
        if (closed) return
        closed = true
        inbox.trySend(Incoming.Closed(reason))
        inbox.close()
    }

    private inner class Listener : WebSocket.Listener {
        private val text = StringBuilder()
        private val bytes = java.io.ByteArrayOutputStream()

        override fun onOpen(webSocket: WebSocket) {
            webSocket.request(1)
        }

        override fun onText(webSocket: WebSocket, data: CharSequence, last: Boolean): CompletionStage<*>? {
            text.append(data)
            if (last) {
                inbox.trySend(Incoming.Text(text.toString()))
                text.setLength(0)
            }
            webSocket.request(1)
            return null
        }

        override fun onBinary(webSocket: WebSocket, data: ByteBuffer, last: Boolean): CompletionStage<*>? {
            val part = ByteArray(data.remaining())
            data.get(part)
            bytes.write(part)
            if (last) {
                inbox.trySend(Incoming.Bytes(bytes.toByteArray()))
                bytes.reset()
            }
            webSocket.request(1)
            return null
        }

        override fun onClose(webSocket: WebSocket, statusCode: Int, reason: String): CompletionStage<*>? {
            finish(reason.ifEmpty { statusCode.toString() })
            return null
        }

        override fun onError(webSocket: WebSocket, error: Throwable) {
            finish("error")
        }
    }

    /** The next frame; the handshake's timeouts are [HandshakeException]s. */
    suspend fun next(timeoutMs: Long): Incoming {
        val item = try {
            withTimeoutOrNull(timeoutMs) { inbox.receive() }
        } catch (_: ClosedReceiveChannelException) {
            return Incoming.Closed("closed")
        }
        return item ?: throw HandshakeException(HandshakeException.Code.TIMEOUT)
    }

    /** After the handshake, everything else is read off this. */
    val frames: Inbox<Incoming> get() = inbox

    suspend fun sendText(text: String) {
        sendLock.withLock { ws.sendText(text, true).await() }
    }

    /** [frame] is built under the lock, so the counter in a sealed frame is the order it is sent in. */
    suspend fun sendBinary(frame: () -> ByteArray) {
        sendLock.withLock { ws.sendBinary(ByteBuffer.wrap(frame()), true).await() }
    }

    fun close(reason: String = "bye") {
        runCatching { ws.sendClose(WebSocket.NORMAL_CLOSURE, reason.take(100)) }
        // A peer that never answers the close must not hold the session open.
        finish(reason)
    }

    companion object {
        private val client: HttpClient by lazy { HttpClient.newBuilder().build() }

        suspend fun open(host: String, port: Int, timeoutMs: Long): ConnectSocket {
            val socket = ConnectSocket()
            val uri = URI("ws://${if (host.contains(':')) "[$host]" else host}:$port${ConnectProtocol.PATH}")
            val opened = try {
                withTimeoutOrNull(timeoutMs + 500) {
                    client.newWebSocketBuilder()
                        .connectTimeout(Duration.ofMillis(timeoutMs))
                        .buildAsync(uri, socket.Listener())
                        .await()
                }
            } catch (error: CancellationException) {
                throw error
            } catch (error: Exception) {
                throw HandshakeException(HandshakeException.Code.UNREACHABLE, error.message)
            } ?: throw HandshakeException(HandshakeException.Code.UNREACHABLE, "timed out")
            socket.ws = opened
            return socket
        }
    }
}

private fun encode(message: ConnectMessage): String = ConnectProtocol.json.encodeToString(ConnectMessage.serializer(), message)

private fun decode(text: String): ConnectMessage? =
    runCatching { ConnectProtocol.json.decodeFromString(ConnectMessage.serializer(), text) }.getOrNull()

private fun parse(item: Incoming): ConnectMessage? = (item as? Incoming.Text)?.let { decode(it.text) }

private fun failFrom(item: Incoming): Nothing {
    if (item is Incoming.Closed) throw HandshakeException(HandshakeException.Code.CLOSED, item.reason)
    val message = parse(item)
    if (message is ConnectError) {
        val code = when (message.code) {
            "version" -> HandshakeException.Code.VERSION
            "unpaired" -> HandshakeException.Code.UNPAIRED
            "declined" -> HandshakeException.Code.DECLINED
            "busy" -> HandshakeException.Code.BUSY
            else -> HandshakeException.Code.PROTOCOL
        }
        throw HandshakeException(code, message.message)
    }
    throw HandshakeException(HandshakeException.Code.PROTOCOL)
}

/** A phone's answer to hello: who it is, and whether it still holds a key for us. */
internal class Greeting(
    val socket: ConnectSocket,
    val hello: Hello,
    val clientNonce: ByteArray,
    val serverNonce: ByteArray,
)

/** Dials and says hello; the phone's hello back. */
internal suspend fun greet(host: String, port: Int, own: Own, timeoutMs: Long = 3000): Greeting {
    val socket = ConnectSocket.open(host, port, timeoutMs)
    try {
        val clientNonce = ConnectCrypto.nonce()
        socket.sendText(
            encode(
                Hello(
                    id = own.id, name = own.name, platform = own.platform, form = own.form, app = own.app,
                    nonce = Base64.getEncoder().encodeToString(clientNonce),
                ),
            ),
        )
        val answer = socket.next(timeoutMs)
        val back = parse(answer) as? Hello ?: failFrom(answer)
        if (back.v != ConnectProtocol.VERSION) {
            throw HandshakeException(HandshakeException.Code.VERSION, "The phone speaks Connect v${back.v}")
        }
        return Greeting(socket, back, clientNonce, Base64.getDecoder().decode(back.nonce))
    } catch (error: Throwable) {
        socket.close()
        throw error
    }
}

/** A live, sealed session with one phone. */
internal class Link private constructor(
    private val socket: ConnectSocket,
    private val channel: ConnectCrypto.Channel,
    val peer: Hello,
    scope: CoroutineScope,
    onMessage: (ConnectMessage) -> Unit,
) {
    private val closedReason = CompletableDeferred<String>()

    init {
        scope.launch {
            for (item in socket.frames) {
                when (item) {
                    is Incoming.Closed -> closedReason.complete(item.reason)
                    is Incoming.Bytes -> {
                        val plain = channel.open(item.bytes) ?: continue
                        // Unreadable or unknown: skipped, as the other side's newer messages should be.
                        val message = decode(plain.decodeToString()) ?: continue
                        runCatching { onMessage(message) }
                    }
                    is Incoming.Text -> Unit
                }
            }
            closedReason.complete("closed")
        }
    }

    /** Returns when the session ends, with the reason the socket gave. */
    suspend fun awaitClosed(): String = closedReason.await()

    suspend fun send(message: ConnectMessage): Boolean {
        if (socket.closed) return false
        return try {
            socket.sendBinary { channel.seal(encode(message).toByteArray()) }
            true
        } catch (_: Exception) {
            false
        }
    }

    fun close(reason: String = "bye") = socket.close(reason)

    companion object {
        private fun ready(channel: ConnectCrypto.Channel, own: Own): ByteArray = channel.seal(encode(Ready(own.name)).toByteArray())

        private fun isReady(channel: ConnectCrypto.Channel, frame: ByteArray): Boolean {
            val plain = channel.open(frame) ?: return false
            return decode(plain.decodeToString()) is Ready
        }

        /** A known phone: both sides prove the key with a sealed Ready. */
        suspend fun resume(greeting: Greeting, key: ByteArray, own: Own, scope: CoroutineScope, onMessage: (ConnectMessage) -> Unit): Link {
            val socket = greeting.socket
            try {
                if (greeting.hello.known != true) throw HandshakeException(HandshakeException.Code.UNPAIRED)
                val (c2s, s2c) = ConnectCrypto.sessionKeys(key, greeting.clientNonce, greeting.serverNonce)
                val channel = ConnectCrypto.Channel(c2s, s2c)
                socket.sendBinary { ready(channel, own) }
                val answer = socket.next(5000)
                if (answer !is Incoming.Bytes) failFrom(answer)
                if (!isReady(channel, answer.bytes)) throw HandshakeException(HandshakeException.Code.UNPAIRED)
                return Link(socket, channel, greeting.hello, scope, onMessage)
            } catch (error: Throwable) {
                socket.close()
                throw error
            }
        }

        /**
         * A new phone: the code comparison. [onCode] is called once both sides can show it; the
         * phone's listener then has 90 seconds to accept. The pairing key is handed to [onPaired]
         * to keep before the session starts.
         */
        suspend fun pair(
            greeting: Greeting,
            own: Own,
            scope: CoroutineScope,
            onCode: (String) -> Unit,
            onPaired: (ByteArray) -> Unit,
            onMessage: (ConnectMessage) -> Unit,
        ): Link {
            val socket = greeting.socket
            try {
                val mine = ConnectCrypto.generateKeyPair()
                val minePublic = mine.public as ECPublicKey
                val minePub = ConnectCrypto.encodePublic(minePublic)
                socket.sendText(encode(PairOffer(Base64.getEncoder().encodeToString(minePub))))
                val offered = socket.next(5000)
                val theirs = parse(offered) as? PairOffer ?: failFrom(offered)
                val serverPub = Base64.getDecoder().decode(theirs.pub)
                val shared = ConnectCrypto.agree(mine, ConnectCrypto.decodePublic(serverPub, minePublic))
                val script = ConnectCrypto.transcript(own.id, greeting.hello.id, greeting.clientNonce, greeting.serverNonce, minePub, serverPub)
                onCode(ConnectCrypto.pairingCode(shared, script))

                val decided = socket.next(95_000)
                if (decided !is Incoming.Bytes) failFrom(decided)
                val key = ConnectCrypto.pairingKey(shared, script)
                val (c2s, s2c) = ConnectCrypto.sessionKeys(key, greeting.clientNonce, greeting.serverNonce)
                val channel = ConnectCrypto.Channel(c2s, s2c)
                if (!isReady(channel, decided.bytes)) throw HandshakeException(HandshakeException.Code.PROTOCOL)
                onPaired(key)
                socket.sendBinary { ready(channel, own) }
                return Link(socket, channel, greeting.hello, scope, onMessage)
            } catch (error: Throwable) {
                socket.close()
                throw error
            }
        }
    }
}
