package com.music.bitchord.desktop.connect

import com.music.bitchord.desktop.DesktopPersistence
import com.music.bitchord.desktop.DesktopPlaybackService

/** BitChord Connect for the process: one manager and one bridge, started once the app is interactive. */
internal object DesktopConnect {
    @Volatile
    var manager: ConnectManager? = null
        private set
    private var bridge: DesktopConnectBridge? = null

    @Synchronized
    fun start(service: DesktopPlaybackService) {
        if (manager != null) return
        val created = ConnectManager(DesktopPersistence())
        manager = created
        created.start()
        bridge = DesktopConnectBridge(created, service).also { it.start() }
    }

    @Synchronized
    fun close() {
        bridge?.close()
        manager?.close()
        bridge = null
        manager = null
    }
}
