package com.music.bitchord.desktop.connect

import java.net.DatagramPacket
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.MulticastSocket
import java.net.NetworkInterface
import java.net.SocketTimeoutException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withContext

/**
 * Finding phones running BitChord on this computer's networks — the desktop half of
 * `desktop/src/connect/discovery.ts` in TeamBitChord/BitChord-PC, kept to the same rules.
 *
 * **mDNS, one-shot.** A query for `_bitchord._tcp.local` goes out from an ephemeral port on every
 * IPv4 interface. RFC 6762 §6.7 has a responder answer such a query by unicast, straight back to
 * that port, which matters on Windows twice over: its own mDNS service already holds port 5353,
 * and its firewall drops unsolicited inbound UDP on a "Public" network (a phone hotspot or a USB
 * tether usually is one). A reply to a packet this computer just sent is not unsolicited.
 *
 * **The gateway.** On a hotspot or tether the phone *is* the default gateway, and mDNS over those
 * links is the least dependable of all, so the gateway is always a candidate to dial as well.
 *
 * Nothing here trusts what it finds: a candidate is only an address to dial, and who answers is
 * settled by the handshake's keys.
 */
internal data class Found(
    /** The phone's Connect id (its TXT `id`); null from a gateway guess until it says hello. */
    val id: String?,
    val name: String?,
    val host: String,
    val port: Int,
    val via: Via,
) {
    enum class Via { MDNS, GATEWAY, REMEMBERED }
}

internal object ConnectDiscovery {
    private const val MDNS_GROUP = "224.0.0.251"
    private const val MDNS_PORT = 5353
    private val SERVICE = "${ConnectProtocol.SERVICE_TYPE}.local"

    private const val TYPE_A = 1
    private const val TYPE_PTR = 12
    private const val TYPE_TXT = 16
    private const val TYPE_SRV = 33

    /** The QU bit: "answer me by unicast". */
    private const val UNICAST_RESPONSE = 0x8000

    /** Asks every interface at once; what answers within [waitMs]. */
    suspend fun browse(waitMs: Long = 1500): List<Found> = withContext(Dispatchers.IO) {
        val found = ConcurrentHashMap<String, Found>()
        val query = encodeQuery(SERVICE)
        coroutineScope {
            ipv4Interfaces().map { address ->
                async { runCatching { queryOn(address, query, waitMs) { found.putIfAbsent(it.id ?: "${it.host}:${it.port}", it) } } }
            }.awaitAll()
        }
        found.values.toList()
    }

    private fun queryOn(address: String, query: ByteArray, waitMs: Long, onFound: (Found) -> Unit) {
        val local = InetAddress.getByName(address)
        MulticastSocket(InetSocketAddress(local, 0)).use { socket ->
            runCatching { socket.networkInterface = NetworkInterface.getByInetAddress(local) }
            socket.timeToLive = 255
            val group = InetAddress.getByName(MDNS_GROUP)
            val send = { socket.send(DatagramPacket(query, query.size, group, MDNS_PORT)) }
            send()
            val started = System.nanoTime()
            var resent = false
            val buffer = ByteArray(9000)
            while (true) {
                val leftMs = waitMs - (System.nanoTime() - started) / 1_000_000
                if (leftMs <= 0) break
                // Twice: the first packet on a link that just came up is often lost.
                if (!resent && waitMs - leftMs >= 300) {
                    runCatching(send)
                    resent = true
                }
                socket.soTimeout = minOf(leftMs, 200L).toInt().coerceAtLeast(1)
                val packet = DatagramPacket(buffer, buffer.size)
                try {
                    socket.receive(packet)
                } catch (_: SocketTimeoutException) {
                    continue
                }
                parseResponse(packet.data.copyOf(packet.length), packet.address.hostAddress.orEmpty()).forEach(onFound)
            }
        }
    }

    /** This computer's IPv4 addresses, the loopback and link-local ones left out. */
    fun ipv4Interfaces(): List<String> = runCatching {
        NetworkInterface.getNetworkInterfaces().toList()
            .filter { runCatching { it.isUp && !it.isLoopback }.getOrDefault(false) }
            .flatMap { it.inetAddresses.toList() }
            .filterIsInstance<Inet4Address>()
            .filter { !it.isLoopbackAddress && !it.isLinkLocalAddress }
            .mapNotNull { it.hostAddress }
    }.getOrDefault(emptyList())

    /** A short fingerprint of the networks this computer is on, to notice when it moves. */
    fun networkSignature(): String = ipv4Interfaces().sorted().joinToString(",")

    /**
     * The default gateways, read off the routing table — the phone, on a hotspot or tether. Falls
     * back to each subnet's `.1`, which is where Android puts itself on most of them.
     */
    suspend fun gateways(): List<String> = withContext(Dispatchers.IO) {
        val table = runCatching { routeTable() }.getOrDefault("")
        val own = ipv4Interfaces()
        val out = LinkedHashSet<String>()
        for (match in IPV4.findAll(table)) {
            val ip = match.value
            if (isGatewayCandidate(ip, table)) out.add(ip)
        }
        for (address in own) {
            val parts = address.split('.')
            if (parts.size == 4) out.add("${parts[0]}.${parts[1]}.${parts[2]}.1")
        }
        out.removeAll(own.toSet())
        out.filter { !it.startsWith("0.") && !it.startsWith("255.") && !it.startsWith("127.") }
    }

    private val IPV4 = Regex("""\b\d{1,3}(?:\.\d{1,3}){3}\b""")
    private val windows = System.getProperty("os.name").orEmpty().contains("Windows", ignoreCase = true)

    private fun routeTable(): String {
        val command = if (windows) listOf("route", "print", "-4", "0.0.0.0") else listOf("ip", "-4", "route", "show", "default")
        val process = ProcessBuilder(command).redirectErrorStream(true).start()
        val text = process.inputStream.bufferedReader().readText()
        if (!process.waitFor(3, TimeUnit.SECONDS)) process.destroyForcibly()
        return text
    }

    /** Only the gateway column of default-route lines, as each platform prints them. */
    internal fun isGatewayCandidate(ip: String, table: String): Boolean {
        for (line in table.lineSequence()) {
            if (!line.contains(ip)) continue
            val cols = line.trim().split(Regex("\\s+"))
            if (windows && cols.size > 2 && cols[0] == "0.0.0.0" && cols[1] == "0.0.0.0" && cols[2] == ip) return true
            if (!windows && cols.size > 2 && cols[0] == "default" && cols[1] == "via" && cols[2] == ip) return true
        }
        return false
    }

    // ---- DNS, the little of it mDNS needs ------------------------------------------------------

    private fun encodeName(name: String): ByteArray {
        val out = java.io.ByteArrayOutputStream()
        for (part in name.split('.').filter { it.isNotEmpty() }) {
            val bytes = part.toByteArray(Charsets.UTF_8)
            out.write(bytes.size)
            out.write(bytes)
        }
        out.write(0)
        return out.toByteArray()
    }

    internal fun encodeQuery(name: String): ByteArray {
        val header = ByteArray(12)
        header[5] = 1 // one question
        val tail = byteArrayOf(0, TYPE_PTR.toByte(), ((UNICAST_RESPONSE or 1) shr 8).toByte(), 1)
        return header + encodeName(name) + tail
    }

    private fun u16(p: ByteArray, at: Int): Int = ((p[at].toInt() and 0xff) shl 8) or (p[at + 1].toInt() and 0xff)

    private fun readName(packet: ByteArray, offset: Int, depth: Int = 0): Pair<String, Int> {
        val labels = ArrayList<String>()
        var at = offset
        var end = -1
        while (at < packet.size) {
            val len = packet[at].toInt() and 0xff
            if (len == 0) {
                at += 1
                break
            }
            if ((len and 0xc0) == 0xc0) {
                require(depth <= 10 && at + 1 < packet.size) { "bad name" }
                val pointer = ((len and 0x3f) shl 8) or (packet[at + 1].toInt() and 0xff)
                if (end < 0) end = at + 2
                val rest = readName(packet, pointer, depth + 1).first
                if (rest.isNotEmpty()) labels.add(rest)
                at = -1
                break
            }
            labels.add(String(packet, at + 1, len, Charsets.UTF_8))
            at += 1 + len
        }
        return labels.joinToString(".") to (if (end >= 0) end else at)
    }

    private class DnsRecord(val name: String, val type: Int, val dataAt: Int, val length: Int)

    /** Every PTR/SRV/TXT/A record in a response, then the services they add up to. */
    internal fun parseResponse(packet: ByteArray, from: String): List<Found> = try {
        if (packet.size < 12 || (u16(packet, 2) and 0x8000) == 0) {
            emptyList()
        } else {
            val counts = intArrayOf(4, 6, 8, 10).map { u16(packet, it) }
            var at = 12
            repeat(counts[0]) { at = readName(packet, at).second + 4 }
            val records = ArrayList<DnsRecord>()
            val total = counts[1] + counts[2] + counts[3]
            var r = 0
            while (r < total && at < packet.size) {
                val (name, next) = readName(packet, at)
                val type = u16(packet, next)
                val len = u16(packet, next + 8)
                val dataAt = next + 10
                records.add(DnsRecord(name.lowercase(), type, dataAt, len))
                at = dataAt + len
                r++
            }
            val service = SERVICE.lowercase()
            records.filter { it.type == TYPE_PTR && it.name == service }
                .map { readName(packet, it.dataAt).first }
                .mapNotNull { instance ->
                    val key = instance.lowercase()
                    val srv = records.firstOrNull { it.type == TYPE_SRV && it.name == key } ?: return@mapNotNull null
                    val port = u16(packet, srv.dataAt + 4)
                    val target = readName(packet, srv.dataAt + 6).first.lowercase()
                    val a = records.firstOrNull { it.type == TYPE_A && it.name == target && it.length == 4 }
                    val host = a?.let { rec -> (0 until 4).joinToString(".") { (packet[rec.dataAt + it].toInt() and 0xff).toString() } } ?: from
                    val txt = records.firstOrNull { it.type == TYPE_TXT && it.name == key }
                    val attrs = txt?.let { parseTxt(packet, it.dataAt, it.length) }.orEmpty()
                    Found(
                        id = attrs["id"],
                        name = instance.dropLast(SERVICE.length + 1),
                        host = host,
                        port = port,
                        via = Found.Via.MDNS,
                    )
                }
        }
    } catch (_: Exception) {
        emptyList()
    }

    private fun parseTxt(packet: ByteArray, start: Int, length: Int): Map<String, String> {
        val out = HashMap<String, String>()
        var at = start
        val end = start + length
        while (at < end) {
            val len = packet[at].toInt() and 0xff
            val entry = String(packet, at + 1, len, Charsets.UTF_8)
            val eq = entry.indexOf('=')
            if (eq > 0) out[entry.substring(0, eq).lowercase()] = entry.substring(eq + 1)
            at += 1 + len
        }
        return out
    }
}
