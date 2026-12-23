package io.getstream.piccolo

import android.content.Context
import org.json.JSONArray
import org.json.JSONObject
import java.util.concurrent.CopyOnWriteArrayList

/** Simplified auth configuration for [PiccoloCall]. */
sealed class PiccoloAuth {
    data class Token(val token: String) : PiccoloAuth()

    data class Json(val fields: Map<String, Any?>) : PiccoloAuth()

    data class Provider(val fetch: () -> String) : PiccoloAuth()

    companion object {
        @JvmStatic fun token(token: String): PiccoloAuth = Token(token)

        @JvmStatic fun json(fields: Map<String, Any?>): PiccoloAuth = Json(fields)

        fun json(vararg fields: Pair<String, Any?>): PiccoloAuth = Json(linkedMapOf(*fields))

        @JvmStatic fun provider(fetch: () -> String): PiccoloAuth = Provider(fetch)
    }

    internal fun resolveInitial(): String? = when (this) {
        is Token -> token
        is Json -> toJsonObject(fields).toString()
        is Provider -> runCatching { fetch() }.getOrNull()
    }

    internal fun toProvider(): (() -> String)? = when (this) {
        is Token -> { { token } }
        is Json -> {
            val encoded = toJsonObject(fields).toString()
            val fn: () -> String = { encoded }
            fn
        }
        is Provider -> fetch
    }
}

private fun toJsonValue(value: Any?): Any? = when (value) {
    is Map<*, *> -> JSONObject().apply {
        for ((k, v) in value) {
            if (k != null) put(k.toString(), toJsonValue(v))
        }
    }
    is Iterable<*> -> JSONArray().apply {
        for (item in value) put(toJsonValue(item))
    }
    is Array<*> -> JSONArray().apply {
        for (item in value) put(toJsonValue(item))
    }
    else -> value
}

private fun toJsonObject(fields: Map<String, Any?>): JSONObject = JSONObject().apply {
    for ((k, v) in fields) put(k, toJsonValue(v))
}

/** Pluggable audio driver boundary for [PiccoloCall]. */
interface PiccoloAudioDriver {
    var inputMuted: Boolean
    var outputMuted: Boolean
    var speakerRoute: Boolean
    val levels: AudioLevels?

    fun start(): Boolean
    fun stop()
}

/** Default [PiccoloAudioDriver] backed by [DeviceAudio]. */
class DeviceAudioDriver @JvmOverloads constructor(
    context: Context,
    io: AudioIO,
    voiceProcessing: Boolean = true,
) : PiccoloAudioDriver {
    val deviceAudio = DeviceAudio(context, io, voiceProcessing)

    override var inputMuted: Boolean
        get() = deviceAudio.inputMuted
        set(value) { deviceAudio.inputMuted = value }

    override var outputMuted: Boolean
        get() = deviceAudio.outputMuted
        set(value) { deviceAudio.outputMuted = value }

    override var speakerRoute: Boolean
        get() = deviceAudio.speakerOn
        set(value) { deviceAudio.speakerOn = value }

    override val levels: AudioLevels
        get() = deviceAudio.levels

    override fun start(): Boolean = deviceAudio.start()
    override fun stop() = deviceAudio.stop()
}

/** Audio configuration for [PiccoloCall]; video config will join as a sibling later. */
data class PiccoloAudioConfig(
    val publish: Boolean = true,
    val bitrate: Int = 24_000,
    val startMuted: Boolean = false,
    val speakerEnabled: Boolean = true,
    val speakerRoute: Boolean = true,
    val voiceProcessing: Boolean = true,
    val driverFactory: ((AudioIO) -> PiccoloAudioDriver)? = null,
) {
    override fun equals(other: Any?): Boolean =
        this === other || (
            other is PiccoloAudioConfig &&
                publish == other.publish &&
                bitrate == other.bitrate &&
                startMuted == other.startMuted &&
                speakerEnabled == other.speakerEnabled &&
                speakerRoute == other.speakerRoute &&
                voiceProcessing == other.voiceProcessing &&
                driverFactory === other.driverFactory
            )

    override fun hashCode(): Int {
        var r = publish.hashCode()
        r = 31 * r + bitrate
        r = 31 * r + startMuted.hashCode()
        r = 31 * r + speakerEnabled.hashCode()
        r = 31 * r + speakerRoute.hashCode()
        r = 31 * r + voiceProcessing.hashCode()
        return r
    }
}

/** Configuration for [PiccoloCall]. */
data class PiccoloCallConfig(
    val url: String,
    val callCid: String,
    val auth: PiccoloAuth,
    val caPem: ByteArray = ByteArray(0),
    val includeMetadata: Boolean = true,
    val unifiedSessionId: String = "",
    val watchNetwork: Boolean = true,
    val audio: PiccoloAudioConfig = PiccoloAudioConfig(),
) {
    override fun equals(other: Any?): Boolean =
        this === other || (
            other is PiccoloCallConfig &&
                url == other.url &&
                callCid == other.callCid &&
                auth == other.auth &&
                caPem.contentEquals(other.caPem) &&
                includeMetadata == other.includeMetadata &&
                unifiedSessionId == other.unifiedSessionId &&
                watchNetwork == other.watchNetwork &&
                audio == other.audio
            )

    override fun hashCode(): Int {
        var r = url.hashCode()
        r = 31 * r + callCid.hashCode()
        r = 31 * r + auth.hashCode()
        r = 31 * r + caPem.contentHashCode()
        r = 31 * r + includeMetadata.hashCode()
        r = 31 * r + unifiedSessionId.hashCode()
        r = 31 * r + watchNetwork.hashCode()
        r = 31 * r + audio.hashCode()
        return r
    }
}

/**
 * Namespaced audio controller exposed at [PiccoloCall.audio].
 * Structured so a future `call.video` controller drops in as an exact sibling.
 */
class PiccoloAudioController internal constructor(
    private val client: PiccoloClient,
    private val config: PiccoloAudioConfig,
    val driver: PiccoloAudioDriver?,
) {
    @Volatile var canPublish: Boolean = false
        private set
    @Volatile var isMuted: Boolean = config.startMuted
        private set
    @Volatile var isSpeakerEnabled: Boolean = config.speakerEnabled
        private set
    @Volatile var isSpeakerRoute: Boolean = config.speakerRoute
        private set

    val levels: AudioLevels?
        get() = driver?.levels

    init {
        driver?.outputMuted = !config.speakerEnabled
        driver?.speakerRoute = config.speakerRoute
        driver?.inputMuted = config.startMuted
        client.setMuted(config.startMuted)
    }

    fun setMuted(muted: Boolean) {
        isMuted = muted
        driver?.inputMuted = muted || !canPublish
        client.setMuted(muted)
    }

    fun setSpeaker(enabled: Boolean) {
        isSpeakerEnabled = enabled
        driver?.outputMuted = !enabled
    }

    fun setSpeakerRoute(speaker: Boolean) {
        isSpeakerRoute = speaker
        driver?.speakerRoute = speaker
    }

    internal fun start() {
        driver?.start()
    }

    internal fun stop() {
        driver?.stop()
    }

    internal fun resetOnClosed() {
        canPublish = false
        driver?.inputMuted = true
        driver?.stop()
    }

    internal fun applyGrants(grants: CallGrants) {
        canPublish = grants.canPublishAudio
        driver?.inputMuted = isMuted || !canPublish
        if (!canPublish) client.setMuted(true)
    }

    internal fun applyRemoteMute(mute: RemoteMute) {
        if (mute.trackId == 1 || mute.trackId == 0) {
            isMuted = true
            driver?.inputMuted = true
            client.setMuted(true)
        }
    }
}

/**
 * High-level, audio-first, video-ready call facade over [PiccoloClient], [DeviceAudio], and
 * [NetworkWatcher].
 *
 * Keeps call lifecycle, identity/state, unified custom signaling (`send`, `onEvent`,
 * `onJsonEvent`, `onCallEvent`), and `networkChanged()` on [PiccoloCall], while scoping
 * all audio controls to [audio]. Full low-level access remains available via [client]
 * and [PiccoloAudioController.driver].
 */
class PiccoloCall @JvmOverloads constructor(
    private val config: PiccoloCallConfig,
    context: Context? = null,
) : AutoCloseable {
    val client: PiccoloClient = PiccoloClient(
        PiccoloConfig(
            url = config.url,
            callCid = config.callCid,
            initialToken = config.auth.resolveInitial(),
            tokenProvider = config.auth.toProvider(),
            caPem = config.caPem,
            includeMetadata = config.includeMetadata,
            publishAudio = config.audio.publish,
            bitrate = config.audio.bitrate,
            unifiedSessionId = config.unifiedSessionId,
        ),
    )

    val audio: PiccoloAudioController = PiccoloAudioController(
        client = client,
        config = config.audio,
        driver = config.audio.driverFactory?.invoke(client)
            ?: context?.let { DeviceAudioDriver(it, client, config.audio.voiceProcessing) },
    )

    private val watcher: NetworkWatcher? = if (config.watchNetwork && context != null) {
        NetworkWatcher(context, client)
    } else {
        null
    }

    private val callListeners = CopyOnWriteArrayList<(CallEvent) -> Unit>()
    private val eventHandlers = HashMap<String, CopyOnWriteArrayList<(ByteArray) -> Unit>>()
    private val eventLock = Any()

    @Volatile var state: String = "idle"
        private set
    @Volatile var sessionId: String = ""
        private set
    @Volatile var selfParticipantId: Int = 0
        private set
    @Volatile var generation: Int = 0
        private set
    @Volatile var transport: String = ""
        private set
    @Volatile var participants: List<Participant> = emptyList()
        private set

    init {
        client.listener = PiccoloClient.Listener(::handleEvent)
    }

    fun join() {
        audio.start()
        watcher?.start()
        client.join()
    }

    fun networkChanged() {
        client.networkChanged()
    }

    @JvmOverloads
    fun send(name: String, data: ByteArray = ByteArray(0), reliable: Boolean = true): Boolean {
        if (state == "closed") return false
        if (reliable) {
            client.sendEvent(name, data)
            return true
        }
        return client.sendUnreliableEvent(name, data)
    }

    @JvmOverloads
    fun send(name: String, json: JSONObject, reliable: Boolean = true): Boolean =
        send(name, json.toString().toByteArray(Charsets.UTF_8), reliable)

    @JvmOverloads
    fun send(name: String, json: Map<String, Any?>, reliable: Boolean = true): Boolean =
        send(name, toJsonObject(json), reliable)

    fun onCallEvent(handler: (CallEvent) -> Unit): () -> Unit {
        callListeners += handler
        return { callListeners.remove(handler) }
    }

    fun onEvent(name: String, handler: (ByteArray) -> Unit): () -> Unit {
        synchronized(eventLock) {
            eventHandlers.getOrPut(name) { CopyOnWriteArrayList() } += handler
        }
        return {
            synchronized(eventLock) {
                val list = eventHandlers[name]
                if (list != null) {
                    list.remove(handler)
                    if (list.isEmpty()) eventHandlers.remove(name)
                }
            }
        }
    }

    fun onJsonEvent(name: String, handler: (JSONObject) -> Unit): () -> Unit =
        onEvent(name) { raw ->
            val obj = runCatching { JSONObject(String(raw, Charsets.UTF_8)) }.getOrNull() ?: return@onEvent
            handler(obj)
        }

    fun leave() {
        watcher?.stop()
        audio.stop()
        client.close()
    }

    override fun close() = leave()

    private fun handleEvent(ev: CallEvent) {
        when (ev) {
            is CallEvent.StateChanged -> state = ev.to
            is CallEvent.Attached -> {
                state = "attached"
                sessionId = ev.sessionId
                selfParticipantId = ev.selfParticipantId
                generation = ev.generation
                transport = ev.transport
            }
            is CallEvent.StateUpdated -> {
                participants = ev.state.participants
            }
            is CallEvent.GrantsChanged -> audio.applyGrants(ev.grants)
            is CallEvent.RemoteMuted -> audio.applyRemoteMute(ev.mute)
            is CallEvent.CustomEvent -> {
                val list = synchronized(eventLock) { eventHandlers[ev.name] }
                list?.forEach { it(ev.data) }
            }
            is CallEvent.Closed -> {
                state = "closed"
                sessionId = ""
                selfParticipantId = 0
                participants = emptyList()
                watcher?.stop()
                audio.resetOnClosed()
            }
            is CallEvent.Error -> Unit
        }
        callListeners.forEach { it(ev) }
    }
}
