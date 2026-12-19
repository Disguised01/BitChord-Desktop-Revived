package com.music.bitchord.desktop.connect

import com.music.bitchord.desktop.DesktopPersistence
import com.music.bitchord.desktop.DesktopTrackLog
import java.net.InetAddress
import java.util.Base64
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.Json

/** A phone this computer knows of: paired, found on the network, or both. */
internal data class ConnectDevice(
    val id: String,
    val name: String,
    val platform: String,
    val form: String,
    val paired: Boolean,
    /** A session is up right now. */
    val connected: Boolean,
    /** What it last said it is playing; null until it says. */
    val state: State?,
    /** [System.currentTimeMillis] when [state] arrived, to run its playhead on from. */
    val stateAt: Long,
    val queue: Queue?,
)

/** A pairing in progress, started from this desktop. */
internal data class ConnectPairing(
    val deviceId: String,
    val name: String,
    /** Six digits once both sides have their keys; null while connecting. */
    val code: String?,
    val status: Status,
    val message: String? = null,
) {
    enum class Status { CONNECTING, WAITING, PAIRED, DECLINED, FAILED }
}

internal data class ConnectSnapshot(
    val enabled: Boolean = true,
    /** This computer's own name, as phones list it. */
    val name: String = "",
    val devices: List<ConnectDevice> = emptyList(),
    val pairing: ConnectPairing? = null,
)

@Serializable
private data class PairedPhone(
    val id: String,
    val name: String,
    val platform: String,
    val form: String,
    /** Base64 pairing key. */
    val key: String,
    val pairedAt: Long,
    /** Where it was last reached: tried first, never relied on. */
    val host: String? = null,
    val port: Int? = null,
)

/**
 * BitChord Connect on the desktop: keeps every paired phone on this network connected, and tells
 * the rest of the app what they are doing. The same job as `desktop/src/connect/manager.ts` in
 * TeamBitChord/BitChord-PC, which is where its reasoning lives; its rules are kept:
 *
 * A pairing is an identity and a key, never an address. The phone's address is looked up again
 * each time — by its id over mDNS, at the last address it had, and at the default gateway (a
 * hotspot or USB tether) — so a phone that got a new IP, a computer that restarted, or both moving
 * to another network together, all reconnect by themselves without asking anybody anything.
 *
 * It looks every [SCAN_MS] while a paired phone is missing, at once when the computer's networks
 * change, and never while Connect is off.
 *
 * Everything here runs on one thread, so none of its state needs a lock.
 */
@OptIn(ExperimentalCoroutinesApi::class)
internal class ConnectManager(private val persistence: DesktopPersistence) {

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default.limitedParallelism(1))
    private val json = Json { ignoreUnknownKeys = true }

    private class Live {
        var found: Found? = null
        var link: Link? = null
        var hello: Hello? = null
        var state: State? = null
        var stateAt: Long = 0
        var queue: Queue? = null
    }

    private var phones: List<PairedPhone> = emptyList()
    private val live = LinkedHashMap<String, Live>()
    private var pairing: ConnectPairing? = null
    private var pairingCancel: (() -> Unit)? = null
    private var scanning: Job? = null
    private var scanTimer: Job? = null
    private var netTimer: Job? = null
    private var lastNetwork = ""
    private val dialling = HashSet<String>()
    private var deviceId = ""
    private var started = false

    /** The live links, as an immutable copy for other threads to send through; [live] itself is this thread's. */
    @Volatile private var links: Map<String, Link> = emptyMap()

    /** Asking the network for the host name can take seconds; it does not change while running. */
    private val hostName: String by lazy { defaultName() }

    private val _snapshot = MutableStateFlow(ConnectSnapshot())
    val snapshot: StateFlow<ConnectSnapshot> = _snapshot.asStateFlow()

    private val _messages = MutableSharedFlow<Pair<String, ConnectMessage>>(extraBufferCapacity = 256, onBufferOverflow = BufferOverflow.DROP_OLDEST)

    /** Every session message from a phone, with its id. */
    val messages: SharedFlow<Pair<String, ConnectMessage>> = _messages.asSharedFlow()

    val enabled: Boolean get() = persistence.boolean(KEY_ENABLED, true)

    // ---- Lifecycle ------------------------------------------------------------------------------

    fun start() {
        scope.launch {
            if (started) return@launch
            started = true
            load()
            publish()
            if (enabled) run()
        }
    }

    fun close() {
        scope.launch { halt() }.invokeOnCompletion { scope.cancel() }
    }

    private fun run() {
        lastNetwork = ConnectDiscovery.networkSignature()
        scanSoon()
        scanTimer = scanTimer ?: scope.launch {
            while (true) {
                delay(SCAN_MS)
                if (phones.any { live[it.id]?.link == null }) scanSoon()
            }
        }
        netTimer = netTimer ?: scope.launch {
            while (true) {
                delay(NETWORK_POLL_MS)
                val now = ConnectDiscovery.networkSignature()
                if (now != lastNetwork) {
                    lastNetwork = now
                    // A new network: every address learnt on the old one is stale.
                    live.entries.removeAll { it.value.link == null }
                    scanSoon()
                }
            }
        }
    }

    private fun halt() {
        scanTimer?.cancel()
        netTimer?.cancel()
        scanTimer = null
        netTimer = null
        live.values.forEach { it.link?.close("off") }
        live.clear()
        pairingCancel?.invoke()
        publish()
    }

    // ---- What the app asks ----------------------------------------------------------------------

    fun setEnabled(value: Boolean) {
        scope.launch {
            if (value == enabled) return@launch
            persistence.saveBoolean(KEY_ENABLED, value)
            if (value) run() else halt()
            publish()
        }
    }

    /** A blank name goes back to the computer's own. */
    fun setName(value: String?) {
        scope.launch {
            persistence.saveString(KEY_NAME, value?.trim().orEmpty().take(60))
            val own = own()
            live.values.forEach { entry -> entry.link?.let { link -> scope.launch { link.send(DeviceInfo(own.name)) } } }
            publish()
        }
    }

    suspend fun send(id: String, message: ConnectMessage): Boolean = links[id]?.send(message) ?: false

    fun connectedIds(): List<String> = _snapshot.value.devices.filter { it.connected }.map { it.id }

    fun forget(id: String) {
        scope.launch {
            phones = phones.filterNot { it.id == id }
            savePhones()
            live.remove(id)?.link?.close("forgotten")
            publish()
        }
    }

    fun rescan() = scanSoon()

    /** Starts pairing with a phone found on the network: its listener accepts the code there. */
    fun pair(id: String) {
        scope.launch {
            val entry = live[id] ?: return@launch
            val found = entry.found ?: return@launch
            val current = pairing
            if (current?.status == ConnectPairing.Status.WAITING || current?.status == ConnectPairing.Status.CONNECTING) return@launch
            val name = entry.hello?.name ?: found.name ?: "Phone"
            pairing = ConnectPairing(id, name, null, ConnectPairing.Status.CONNECTING)
            publish()
            var cancelled = false
            try {
                val greeting = greet(found.host, found.port, own())
                pairingCancel = {
                    cancelled = true
                    greeting.socket.close("cancelled")
                }
                val link = Link.pair(
                    greeting, own(), scope,
                    onCode = { code ->
                        pairing = ConnectPairing(id, name, code, ConnectPairing.Status.WAITING)
                        publish()
                    },
                    onPaired = { key ->
                        phones = phones.filterNot { it.id == greeting.hello.id } + PairedPhone(
                            id = greeting.hello.id, name = greeting.hello.name, platform = greeting.hello.platform,
                            form = greeting.hello.form, key = Base64.getEncoder().encodeToString(key),
                            pairedAt = System.currentTimeMillis(), host = found.host, port = found.port,
                        )
                        savePhones()
                    },
                    onMessage = { onMessage(greeting.hello.id, it) },
                )
                attach(greeting.hello.id, link, found)
                pairing = ConnectPairing(id, name, pairing?.code, ConnectPairing.Status.PAIRED)
            } catch (error: Exception) {
                val code = (error as? HandshakeException)?.code
                pairing = if (cancelled) null else ConnectPairing(
                    id, name, null,
                    if (code == HandshakeException.Code.DECLINED) ConnectPairing.Status.DECLINED else ConnectPairing.Status.FAILED,
                    error.message,
                )
            } finally {
                pairingCancel = null
                publish()
            }
        }
    }

    fun cancelPairing() {
        scope.launch {
            pairingCancel?.invoke()
            pairing = null
            publish()
        }
    }

    // ---- Finding and dialling ----------------------------------------------------------------------

    private fun scanSoon() {
        scope.launch {
            if (!enabled || scanning?.isActive == true) return@launch
            scanning = launch {
                runCatching { scan() }.onFailure { DesktopTrackLog.log("connect scan failed: ${it.javaClass.simpleName}") }
            }
        }
    }

    private suspend fun scan() {
        val mdnsAsync = scope.async { runCatching { ConnectDiscovery.browse() }.getOrDefault(emptyList()) }
        val gatewaysAsync = scope.async { runCatching { ConnectDiscovery.gateways() }.getOrDefault(emptyList()) }
        val candidates = ArrayList(mdnsAsync.await())
        // Where each paired phone was last, then the gateways: both are guesses until the phone's hello says who it is.
        for (phone in phones) {
            if (phone.host != null && candidates.none { it.id == phone.id }) {
                candidates.add(Found(phone.id, phone.name, phone.host, phone.port ?: ConnectProtocol.DEFAULT_PORT, Found.Via.REMEMBERED))
            }
        }
        for (host in gatewaysAsync.await()) {
            if (candidates.none { it.host == host }) candidates.add(Found(null, null, host, ConnectProtocol.DEFAULT_PORT, Found.Via.GATEWAY))
        }
        candidates.map { scope.async { consider(it) } }.awaitAll()
        publish()
    }

    /** Says hello to one candidate; resumes the session when it is a paired phone, lists it when not. */
    private suspend fun consider(candidate: Found) {
        if (candidate.id != null && live[candidate.id]?.link != null) return
        val address = "${candidate.host}:${candidate.port}"
        if (!dialling.add(address)) return
        try {
            val greeting = greet(candidate.host, candidate.port, own(), if (candidate.via == Found.Via.MDNS) 3000 else 1500)
            val id = greeting.hello.id
            val found = candidate.copy(id = id, name = greeting.hello.name)
            val entry = live.getOrPut(id) { Live() }
            entry.found = found
            entry.hello = greeting.hello
            if (entry.link != null) {
                greeting.socket.close("duplicate")
                return
            }
            val phone = phones.firstOrNull { it.id == id }
            if (phone == null) {
                // Not ours (yet): listed, so the app can offer to pair with it.
                greeting.socket.close("later")
                return
            }
            if (greeting.hello.known != true) {
                // The phone forgot this computer: the key here is no use any more.
                greeting.socket.close("unpaired")
                phones = phones.filterNot { it.id == id }
                savePhones()
                return
            }
            val link = Link.resume(greeting, Base64.getDecoder().decode(phone.key), own(), scope) { onMessage(id, it) }
            attach(id, link, found)
        } catch (error: CancellationException) {
            throw error
        } catch (error: HandshakeException) {
            if (error.code == HandshakeException.Code.UNPAIRED && candidate.id != null) {
                phones = phones.filterNot { it.id == candidate.id }
                savePhones()
            }
        } catch (_: Exception) {
            // Nothing there, or not a phone: the next scan tries again.
        } finally {
            dialling.remove(address)
        }
    }

    private fun attach(id: String, link: Link, found: Found) {
        val entry = live.getOrPut(id) { Live() }
        entry.link?.close("replaced")
        entry.link = link
        entry.found = found
        val index = phones.indexOfFirst { it.id == id }
        if (index >= 0) {
            val phone = phones[index]
            if (phone.host != found.host || phone.port != found.port || phone.name != link.peer.name) {
                phones = phones.toMutableList().also { it[index] = phone.copy(host = found.host, port = found.port, name = link.peer.name) }
                savePhones()
            }
        }
        scope.launch {
            link.awaitClosed()
            if (entry.link !== link) return@launch
            entry.link = null
            entry.state = null
            entry.queue = null
            publish()
            // Straight back, in case it was a blip; the timer covers the rest.
            delay(2000)
            scanSoon()
        }
        publish()
    }

    private fun onMessage(id: String, message: ConnectMessage) {
        val entry = live.getOrPut(id) { Live() }
        when (message) {
            is State -> {
                entry.state = message
                entry.stateAt = System.currentTimeMillis()
            }
            is Queue -> entry.queue = message
            is DeviceInfo -> {
                val index = phones.indexOfFirst { it.id == id }
                if (index >= 0) {
                    phones = phones.toMutableList().also { it[index] = it[index].copy(name = message.name) }
                    savePhones()
                }
            }
            is Ping -> {
                entry.link?.let { link -> scope.launch { link.send(Pong(message.at)) } }
                return
            }
            else -> Unit
        }
        _messages.tryEmit(id to message)
        publish()
    }

    // ---- Who this computer is ------------------------------------------------------------------------

    private fun own(): Own = Own(
        id = deviceId,
        name = persistence.string(KEY_NAME).ifBlank { hostName },
        platform = if (System.getProperty("os.name").orEmpty().contains("Windows", ignoreCase = true)) "windows" else "linux",
        form = "desktop",
        app = System.getProperty("bitchord.version") ?: "1.8-beta1",
    )

    // ---- Storage ----------------------------------------------------------------------------------------

    private fun load() {
        deviceId = persistence.string(KEY_DEVICE_ID).ifBlank {
            ConnectCrypto.randomId().also { persistence.saveString(KEY_DEVICE_ID, it) }
        }
        phones = runCatching {
            json.decodeFromString(ListSerializer(PairedPhone.serializer()), persistence.string(KEY_PHONES, "[]"))
        }.getOrDefault(emptyList())
    }

    private fun savePhones() {
        persistence.saveString(KEY_PHONES, json.encodeToString(ListSerializer(PairedPhone.serializer()), phones))
    }

    // ---- Telling the app ---------------------------------------------------------------------------------

    private fun publish() {
        val ids = LinkedHashSet<String>().apply {
            phones.forEach { add(it.id) }
            addAll(live.keys)
        }
        val devices = ids.map { id ->
            val paired = phones.firstOrNull { it.id == id }
            val entry = live[id]
            ConnectDevice(
                id = id,
                name = paired?.name ?: entry?.hello?.name ?: entry?.found?.name ?: "Phone",
                platform = paired?.platform ?: entry?.hello?.platform ?: "android",
                form = paired?.form ?: entry?.hello?.form ?: "phone",
                paired = paired != null,
                connected = entry?.link != null,
                state = entry?.state,
                stateAt = entry?.stateAt ?: 0,
                queue = entry?.queue,
            )
        }
        links = live.mapNotNull { (id, entry) -> entry.link?.let { id to it } }.toMap()
        _snapshot.value = ConnectSnapshot(enabled, own().name, devices, pairing)
    }

    private companion object {
        const val SCAN_MS = 12_000L
        const val NETWORK_POLL_MS = 4_000L
        const val KEY_ENABLED = "connect_enabled"
        const val KEY_NAME = "connect_name"
        const val KEY_DEVICE_ID = "connect_device_id"
        const val KEY_PHONES = "connect_phones"

        /** The host name, which is what this computer is called on the network. */
        fun defaultName(): String =
            runCatching { InetAddress.getLocalHost().hostName }.getOrNull()?.takeIf { it.isNotBlank() }
                ?: System.getenv("COMPUTERNAME")?.takeIf { it.isNotBlank() }
                ?: System.getenv("HOSTNAME")?.takeIf { it.isNotBlank() }
                ?: "BitChord PC"
    }
}
