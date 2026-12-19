package com.music.bitchord.desktop.connect

import com.music.bitchord.data.model.Song
import com.music.bitchord.desktop.DesktopPlaybackService
import com.music.bitchord.desktop.DesktopPlaybackState
import kotlin.math.max
import kotlin.math.min
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * What this computer does with a connected phone: plays what the phone sends it, and says what it
 * is playing. The speaker half of `app/src/connect/session.ts` in TeamBitChord/BitChord-PC.
 *
 * - **A phone sends its music here.** It arrives as a [Load]: this computer plays the queue from the
 *   phone's place and publishes its [State] and [Queue], which the phone shows as its own (the phone
 *   is then this computer's remote).
 * - **The phone drives it** with [Control]s, and its queue edits arrive as [Queue]s.
 *
 * Only YouTube tracks travel here: a phone's local file is not something this computer can open,
 * so those are left out of the queue it plays.
 *
 * Sending this computer's music *to* a phone, and being its remote, is not here yet.
 */
internal class DesktopConnectBridge(
    private val manager: ConnectManager,
    private val service: DesktopPlaybackService,
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val publishing = Mutex()

    /** The phone this computer plays for, when one sent its music here. */
    @Volatile private var servingFor: String? = null

    /** Where the last [Queue] published starts in the local queue. */
    @Volatile private var windowStart = 0

    private var lastSent: State? = null
    private var lastSentAt = 0L
    private var lastQueueRef: Any? = null
    private var lastQueueIndex = -1
    private var lastQueueKey = ""

    fun start() {
        scope.launch {
            manager.messages.collect { (from, message) -> runCatching { onMessage(from, message) } }
        }
        scope.launch {
            manager.snapshot.collect { snapshot ->
                val serving = servingFor
                // The phone left the network: the music stays where it is, and nothing waits on it.
                if (serving != null && snapshot.devices.none { it.id == serving && it.connected }) servingFor = null
            }
        }
        scope.launch {
            while (true) {
                delay(PUBLISH_TICK_MS)
                runCatching { publish(force = false) }
            }
        }
    }

    fun close() = scope.cancel()

    // ---- A phone sending its music here -------------------------------------------------------------

    private suspend fun onMessage(from: String, message: ConnectMessage) {
        when (message) {
            is Load -> onLoad(from, message)
            is Control -> onControl(message)
            is Queue -> onQueue(from, message)
            is Release -> if (servingFor == from) {
                servingFor = null
                service.pause()
            }
            is AddonsRequest -> manager.send(from, Addons(emptyList()))
            else -> Unit
        }
    }

    private suspend fun onLoad(from: String, load: Load) {
        val (tracks, index) = portable(load.tracks, load.index)
        if (index < 0) {
            manager.send(from, ConnectError("unplayable"))
            return
        }
        servingFor = from
        service.loopStatus(loopStatusOf(load.repeat))
        service.connectLoad(tracks.map { it.toSong() }, index, load.positionMs, load.playing)
        delay(150)
        publish(force = true)
    }

    private suspend fun onControl(control: Control) {
        when (control.action) {
            "play" -> service.play()
            "pause", "stop" -> service.pause()
            "seek" -> control.positionMs?.let { service.seek(it) }
            "next" -> service.next()
            "previous" -> service.previous()
            "jump" -> {
                val songs = service.liveQueue.value.songs
                val wanted = control.index?.let { windowStart + it } ?: -1
                val at = if (songs.getOrNull(wanted)?.videoId == control.id) wanted else songs.indexOfFirst { it.videoId == control.id }
                if (at >= 0) service.connectJump(at)
            }
            "volume" -> control.volume?.let { service.volume(it.toDouble()) }
            "repeat" -> control.repeat?.let { service.loopStatus(loopStatusOf(it)) }
            "shuffle" -> control.shuffle?.let { service.connectShuffleFlag(it) }
            // AutoPlay on this computer is its own setting; it is not driven from the phone.
            else -> Unit
        }
        // Soon after, so a seek lands on the other bar at once; the tick catches a slow one.
        delay(80)
        publish(force = true)
    }

    /** The phone's queue changed while this computer plays it: what comes next follows. */
    private fun onQueue(from: String, queue: Queue) {
        if (servingFor != from) return
        val playing = service.selectedSong.value?.videoId ?: return
        if (queue.tracks.getOrNull(queue.index)?.id != playing) return
        val upcoming = queue.tracks.drop(queue.index + 1).filter { isPortable(it.id) }
        service.connectUpcoming(upcoming.map { it.toSong() })
    }

    // ---- Publishing this computer's playback ----------------------------------------------------------

    private suspend fun publish(force: Boolean) = publishing.withLock {
        val peers = manager.connectedIds()
        if (peers.isEmpty()) return@withLock
        val now = System.currentTimeMillis()
        val state = snapshotState()
        val previous = lastSent
        val expected = previous?.let {
            if (it.playing && !it.buffering) it.positionMs + ((now - lastSentAt) * it.rate).toLong() else it.positionMs
        } ?: 0L
        val same = previous != null &&
            previous.copy(positionMs = 0) == state.copy(positionMs = 0) &&
            kotlin.math.abs(expected - state.positionMs) <= DRIFT_MS &&
            now - lastSentAt < 15_000
        if (force || !same) {
            lastSent = state
            lastSentAt = now
            peers.forEach { manager.send(it, state) }
        }
        val queue = service.liveQueue.value
        if (queue.songs.isEmpty()) return@withLock
        // Checked four times a second for the playhead; the queue only needs work when it moved.
        if (!force && queue === lastQueueRef && queue.index == lastQueueIndex) return@withLock
        lastQueueRef = queue
        lastQueueIndex = queue.index
        val start = max(0, queue.index - ConnectProtocol.QUEUE_BEHIND)
        val end = min(queue.songs.size, queue.index + ConnectProtocol.QUEUE_AHEAD + 1)
        val window = queue.songs.subList(start, end)
        val key = window.joinToString(",") { it.videoId } + "@${queue.index - start}"
        if (key != lastQueueKey || force) {
            lastQueueKey = key
            windowStart = start
            val message = Queue(window.map { it.toTrack() }, queue.index - start)
            peers.forEach { manager.send(it, message) }
        }
    }

    private fun snapshotState(): State {
        val engine = service.engine.state.value
        val song = engine.song
        val rate = service.rateState.value
        val buffering = engine.isLoading || engine.awaitingAudio
        val volume = if (service.engine.muted.value) 0f else engine.volume
        return State(
            active = song != null,
            playing = engine.isPlaying || engine.isLoading,
            buffering = buffering,
            ended = false,
            track = song?.toTrack(engine.durationMs),
            positionMs = positionNow(engine, rate, buffering),
            durationMs = engine.durationMs,
            volume = volume,
            repeat = when (service.repeatState.value) {
                "ONE" -> "one"
                "ALL" -> "all"
                else -> "off"
            },
            shuffle = service.shuffleState.value,
            rate = rate,
        )
    }

    /** The playhead as of now, not as of the last time the audio thread wrote it down. */
    private fun positionNow(engine: DesktopPlaybackState, rate: Float, buffering: Boolean): Long {
        if (!engine.isPlaying || buffering) return engine.positionMs
        val ran = ((System.nanoTime() - engine.positionSampledAtNanos) / 1_000_000L * rate).toLong().coerceAtLeast(0L)
        return if (engine.durationMs > 0) min(engine.positionMs + ran, engine.durationMs) else engine.positionMs + ran
    }

    private companion object {
        /** How often the playhead is compared with what the phone was last told, and how far it may stray. */
        const val PUBLISH_TICK_MS = 250L
        const val DRIFT_MS = 250L

        /** A YouTube video id: the only kind of track the desktop app can play. */
        val PORTABLE = Regex("^[A-Za-z0-9_-]{11}$")

        fun isPortable(id: String) = PORTABLE.matches(id)

        /** A queue's portable tracks and where [index] lands among them; -1 when it is itself left out. */
        fun portable(tracks: List<ConnectTrack>, index: Int): Pair<List<ConnectTrack>, Int> {
            val out = ArrayList<ConnectTrack>()
            var at = -1
            tracks.forEachIndexed { i, track ->
                if (!isPortable(track.id)) return@forEachIndexed
                if (i == index) at = out.size
                out.add(track)
            }
            return out to at
        }

        /** The names [DesktopPlaybackService.loopStatus] takes. */
        fun loopStatusOf(repeat: String?): String = when (repeat) {
            "one" -> "Track"
            "all" -> "Playlist"
            else -> "None"
        }

        fun ConnectTrack.toSong() = Song(
            videoId = id,
            title = title,
            artist = artist,
            thumbnailUrl = thumbnail,
            // Not cosmetic: a cross-source match is made on it, as on the phone.
            durationText = durationMs?.takeIf { it > 0 }?.let { durationText(it) },
            artistId = artistId,
            albumId = albumId,
            albumName = album,
            isVideo = video,
        )

        fun Song.toTrack(durationMs: Long? = null) = ConnectTrack(
            id = videoId,
            title = title,
            artist = artist,
            artistId = artistId,
            album = albumName,
            albumId = albumId,
            durationMs = (durationMs?.takeIf { it > 0 } ?: parseDurationMs(durationText)).takeIf { it > 0 },
            thumbnail = thumbnailUrl,
            video = isVideo,
        )

        fun durationText(ms: Long): String {
            val total = ms / 1000
            return if (total >= 3600) "%d:%02d:%02d".format(total / 3600, total / 60 % 60, total % 60)
            else "%d:%02d".format(total / 60, total % 60)
        }

        /** "3:45" or "1:02:03" as milliseconds; 0 for anything else. */
        fun parseDurationMs(text: String?): Long {
            val parts = text?.split(':')?.map { it.trim().toLongOrNull() ?: return 0L } ?: return 0L
            return when (parts.size) {
                2 -> (parts[0] * 60 + parts[1]) * 1000
                3 -> (parts[0] * 3600 + parts[1] * 60 + parts[2]) * 1000
                else -> 0L
            }
        }
    }
}
