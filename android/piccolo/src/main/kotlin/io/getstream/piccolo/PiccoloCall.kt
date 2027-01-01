package io.getstream.piccolo

import android.content.Context
import android.os.Handler
import android.os.Looper
import org.json.JSONArray
import org.json.JSONObject
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong

/** Typed Signal v2 connection lifecycle state. */
enum class ConnectionState {
    IDLE,
    CONNECTING,
    ATTACHED,
    HANDOVER,
    RECONNECTING,
    CLOSED,
    ;

    companion object {
        @JvmStatic
        fun parse(raw: String): ConnectionState = when (raw.lowercase()) {
            "idle" -> IDLE
            "connecting" -> CONNECTING
            "attached" -> ATTACHED
            "handover" -> HANDOVER
            "reconnecting" -> RECONNECTING
            "closed", "closing" -> CLOSED
            else -> IDLE
        }
    }
}

/** Active media transport protocol. */
enum class TransportKind {
    QUIC,
    TCP,
    WS,
    ;

    companion object {
        @JvmStatic
        fun parseOrNull(raw: String): TransportKind? = when (raw.lowercase()) {
            "quic" -> QUIC
            "tcp" -> TCP
            "ws", "wss" -> WS
            else -> null
        }
    }
}

/** Qualitative connection status reported in [CallStats]. */
enum class ConnectionQuality {
    EXCELLENT,
    GOOD,
    FAIR,
    POOR,
    UNKNOWN,
}

/** Snapshot of call state, active transport, generation, and connection quality. */
data class CallStats(
    val state: ConnectionState,
    val transport: TransportKind?,
    val generation: Int,
    val quality: ConnectionQuality,
)

/** Immutable snapshot of [PiccoloAudioController] state. */
data class AudioState(
    val canPublish: Boolean,
    val isMuted: Boolean,
    val isOutputMuted: Boolean,
    val route: AudioRoute,
    val inputDevices: List<AudioDevice>,
    val outputDevices: List<AudioDevice>,
    val levels: AudioLevels?,
    val mutedParticipants: Set<String>,
)

/** Immutable snapshot of [PiccoloCall] state. */
data class PiccoloCallState(
    val connection: ConnectionState,
    val transport: TransportKind?,
    val sessionId: String,
    val selfParticipantId: Int,
    val generation: Int,
    val participants: List<Participant>,
    val grants: CallGrants?,
    val stats: CallStats,
    val audio: AudioState,
)

/** Policy governing which remote participants [PiccoloCall] auto-subscribes to. */
sealed class AutoSubscribePolicy {
    object All : AutoSubscribePolicy()
    object None : AutoSubscribePolicy()
    data class Filter(val predicate: (Participant) -> Boolean) : AutoSubscribePolicy()
}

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
        is Provider -> null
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
    var echoCancellation: Boolean
        get() = true
        set(_) {}
    var preferredRoute: AudioRoute
        get() = AudioRoute.SPEAKER
        set(_) {}
    val route: AudioRoute
        get() = preferredRoute
    val inputDevices: List<AudioDevice>
        get() = emptyList()
    val outputDevices: List<AudioDevice>
        get() = emptyList()
    val levels: AudioLevels?

    fun setInputDevice(id: String?) {}
    fun setOutputDevice(id: String?) {}
    fun setProcessor(processor: ((FloatArray, Int) -> Unit)?) {}
    fun start(): Boolean
    fun stop()
}

/** Default [PiccoloAudioDriver] backed by [DeviceAudio]. */
class DeviceAudioDriver @JvmOverloads constructor(
    context: Context,
    io: AudioIO,
    voiceProcessing: Boolean = true,
    manageAudioFocus: Boolean = true,
) : PiccoloAudioDriver {
    val deviceAudio = DeviceAudio(context, io, voiceProcessing, manageAudioFocus)

    internal var onError: ((String) -> Unit)? = null
    internal var onRouteChanged: ((AudioRoute) -> Unit)? = null

    init {
        deviceAudio.onEvent = { name, info ->
            when (name) {
                "error" -> onError?.invoke(info["error"]?.toString() ?: "audio error")
                "route" -> onRouteChanged?.invoke(deviceAudio.route)
            }
        }
    }

    override var inputMuted: Boolean
        get() = deviceAudio.inputMuted
        set(value) { deviceAudio.inputMuted = value }

    override var outputMuted: Boolean
        get() = deviceAudio.outputMuted
        set(value) { deviceAudio.outputMuted = value }

    override var echoCancellation: Boolean
        get() = deviceAudio.echoCancellation
        set(value) { deviceAudio.echoCancellation = value }

    override var preferredRoute: AudioRoute
        get() = deviceAudio.preferredRoute
        set(value) { deviceAudio.preferredRoute = value }

    override val route: AudioRoute
        get() = deviceAudio.route

    override val inputDevices: List<AudioDevice>
        get() = deviceAudio.inputDevices

    override val outputDevices: List<AudioDevice>
        get() = deviceAudio.outputDevices

    override val levels: AudioLevels
        get() = deviceAudio.levels

    override fun setInputDevice(id: String?) = deviceAudio.setInputDevice(id)
    override fun setOutputDevice(id: String?) = deviceAudio.setOutputDevice(id)
    override fun setProcessor(processor: ((FloatArray, Int) -> Unit)?) {
        deviceAudio.tap = processor?.let { fn ->
            AudioTap { render, pcm, n ->
                if (!render) {
                    if (n == pcm.size) {
                        fn(pcm, DeviceAudio.RATE)
                    } else if (n > 0) {
                        val slice = pcm.copyOf(n)
                        fn(slice, DeviceAudio.RATE)
                        System.arraycopy(slice, 0, pcm, 0, n)
                    }
                }
            }
        }
    }
    override fun start(): Boolean = deviceAudio.start()
    override fun stop() = deviceAudio.stop()
}

/** Audio configuration for [PiccoloCall]; video config will join as a sibling later. */
data class PiccoloAudioConfig(
    val publish: Boolean = true,
    val bitrate: Int = 32_000,
    val red: Boolean = true,
    val rtx: Boolean = true,
    val dtx: Boolean = true,
    val startMuted: Boolean = false,
    val startOutputMuted: Boolean = false,
    val defaultRoute: AudioRoute = AudioRoute.SPEAKER,
    val voiceProcessing: Boolean = true,
    val echoCancellation: Boolean = true,
    val manageAudioFocus: Boolean = true,
    val driverFactory: ((AudioIO) -> PiccoloAudioDriver)? = null,
)

/** Configuration for [PiccoloCall]. */
data class PiccoloCallConfig(
    val url: String,
    val callCid: String,
    val auth: PiccoloAuth,
    val caPem: ByteArray = ByteArray(0),
    val includeMetadata: Boolean = true,
    val unifiedSessionId: String = "",
    val watchNetwork: Boolean = true,
    val autoSubscribe: AutoSubscribePolicy = AutoSubscribePolicy.All,
    val audio: PiccoloAudioConfig = PiccoloAudioConfig(),
    /** Maximum reconnect/join retry attempts (`0` means unlimited until `leave()` or terminal close). */
    val maxRetries: Int = 0,
    val allowCrossHostMigrate: Boolean = false,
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
                autoSubscribe == other.autoSubscribe &&
                audio == other.audio &&
                maxRetries == other.maxRetries &&
                allowCrossHostMigrate == other.allowCrossHostMigrate
            )

    override fun hashCode(): Int {
        var r = url.hashCode()
        r = 31 * r + callCid.hashCode()
        r = 31 * r + auth.hashCode()
        r = 31 * r + caPem.contentHashCode()
        r = 31 * r + includeMetadata.hashCode()
        r = 31 * r + unifiedSessionId.hashCode()
        r = 31 * r + watchNetwork.hashCode()
        r = 31 * r + autoSubscribe.hashCode()
        r = 31 * r + audio.hashCode()
        r = 31 * r + maxRetries
        r = 31 * r + allowCrossHostMigrate.hashCode()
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
    private val onParticipantMuteChanged: (() -> Unit)? = null,
    private val onStateChange: (() -> Unit)? = null,
) {
    private val mutedParticipants: MutableSet<String> = ConcurrentHashMap.newKeySet()
    private val muteLock = Any()

    @Volatile var canPublish: Boolean = false
        private set
    @Volatile private var awaitingGrant: Boolean = config.publish && !config.startMuted
    @Volatile private var ignoresRevocation: Boolean = false
    @Volatile var isMuted: Boolean = config.startMuted
        private set
    @Volatile var isOutputMuted: Boolean = config.startOutputMuted
        private set
    @Volatile var isEchoCancellationEnabled: Boolean = config.echoCancellation
        private set
    @Volatile var preferredRoute: AudioRoute = config.defaultRoute
        private set
    @Volatile private var lastReportedRoute: AudioRoute = config.defaultRoute

    val route: AudioRoute
        get() = driver?.route ?: lastReportedRoute

    val inputDevices: List<AudioDevice>
        get() = driver?.inputDevices ?: emptyList()

    val outputDevices: List<AudioDevice>
        get() = driver?.outputDevices ?: emptyList()

    val levels: AudioLevels?
        get() = driver?.levels

    val state: AudioState
        get() = AudioState(
            canPublish = canPublish,
            isMuted = isMuted,
            isOutputMuted = isOutputMuted,
            route = route,
            inputDevices = inputDevices,
            outputDevices = outputDevices,
            levels = levels,
            mutedParticipants = mutedParticipants.toSet(),
        )

    init {
        driver?.outputMuted = config.startOutputMuted
        if (driver is DeviceAudioDriver) {
            driver.deviceAudio.setDefaultRoute(config.defaultRoute)
        } else {
            driver?.preferredRoute = config.defaultRoute
        }
        val initialEffectiveMuted = isMuted || !awaitingGrant
        driver?.inputMuted = initialEffectiveMuted
        driver?.echoCancellation = config.echoCancellation
        client.setMuted(initialEffectiveMuted)
    }

    fun setMuted(muted: Boolean) {
        val changed = synchronized(muteLock) {
            val didChange = isMuted != muted
            isMuted = muted
            if (muted) {
                awaitingGrant = false
                ignoresRevocation = false
            }
            val effectiveMuted = muted || (!canPublish && !awaitingGrant)
            driver?.inputMuted = effectiveMuted
            client.setMuted(effectiveMuted)
            didChange
        }
        if (changed) onStateChange?.invoke()
    }

    fun setEchoCancellation(enabled: Boolean) {
        isEchoCancellationEnabled = enabled
        driver?.echoCancellation = enabled
    }

    fun setProcessor(processor: ((FloatArray, Int) -> Unit)?) {
        driver?.setProcessor(processor)
    }

    fun setOutputMuted(muted: Boolean) {
        isOutputMuted = muted
        driver?.outputMuted = muted
        onStateChange?.invoke()
    }

    fun setInputDevice(id: String?) {
        driver?.setInputDevice(id)
        onStateChange?.invoke()
    }

    fun setOutputDevice(id: String?) {
        driver?.setOutputDevice(id)
        driver?.route?.let { lastReportedRoute = it }
        onStateChange?.invoke()
    }

    fun setRoute(route: AudioRoute) {
        preferredRoute = route
        lastReportedRoute = route
        driver?.preferredRoute = route
        onStateChange?.invoke()
    }

    fun setParticipantMuted(sessionId: String, muted: Boolean) {
        if (sessionId.isEmpty()) return
        val changed = synchronized(mutedParticipants) {
            check(!muted || sessionId in mutedParticipants || mutedParticipants.size < 10_000) {
                "too many muted participants"
            }
            if (muted) mutedParticipants.add(sessionId) else mutedParticipants.remove(sessionId)
        }
        client.setParticipantMuted(sessionId, muted)
        if (changed) {
            onParticipantMuteChanged?.invoke()
            onStateChange?.invoke()
        }
    }

    fun isParticipantMuted(sessionId: String): Boolean = sessionId in mutedParticipants

    internal fun updateRoute(route: AudioRoute) {
        val changed = lastReportedRoute != route
        lastReportedRoute = route
        if (changed) onStateChange?.invoke()
    }

    internal fun start(): Boolean = driver?.start() ?: true

    internal fun stop() {
        driver?.stop()
    }

    internal fun resetOnJoinFailed() {
        synchronized(muteLock) {
            awaitingGrant = false
            ignoresRevocation = false
            driver?.inputMuted = true
            client.setMuted(true)
        }
        driver?.stop()
    }

    internal fun resetOnClosed(notify: Boolean = true) {
        mutedParticipants.clear()
        synchronized(muteLock) {
            canPublish = false
            awaitingGrant = false
            ignoresRevocation = false
            driver?.inputMuted = true
            client.setMuted(true)
        }
        driver?.stop()
        if (notify) onStateChange?.invoke()
    }

    internal fun applyGrants(grants: CallGrants): Boolean {
        val changed = synchronized(muteLock) {
            val wasAwaiting = awaitingGrant
            awaitingGrant = false
            val didChange = canPublish != grants.canPublishAudio
            canPublish = grants.canPublishAudio
            if (grants.canPublishAudio) {
                ignoresRevocation = false
            } else if (wasAwaiting) {
                ignoresRevocation = true
            }
            val effectiveMuted = isMuted || !canPublish
            driver?.inputMuted = effectiveMuted
            client.setMuted(effectiveMuted)
            didChange
        }
        if (changed) onStateChange?.invoke()
        return changed
    }

    internal fun applyRemoteMute(mute: RemoteMute) {
        if (mute.trackId == 1 || mute.trackId == 0) {
            val ignored = synchronized(muteLock) {
                if (mute.reason == 2 && ignoresRevocation) {
                    ignoresRevocation = false
                    return@synchronized true
                }
                isMuted = true
                awaitingGrant = false
                ignoresRevocation = false
                driver?.inputMuted = true
                client.setMuted(true)
                false
            }
            if (!ignored) onStateChange?.invoke()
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
            red = config.audio.red,
            rtx = config.audio.rtx,
            dtx = config.audio.dtx,
            maxRetries = config.maxRetries,
            unifiedSessionId = config.unifiedSessionId,
            allowCrossHostMigrate = config.allowCrossHostMigrate,
        ),
    )

    val audio: PiccoloAudioController = try {
        PiccoloAudioController(
            client = client,
            config = config.audio,
            driver = config.audio.driverFactory?.invoke(client)
                ?: context?.let {
                    DeviceAudioDriver(it, client, config.audio.voiceProcessing, config.audio.manageAudioFocus)
                },
            onParticipantMuteChanged = { reconcileSubscriptions() },
            onStateChange = { notifyState() },
        )
    } catch (t: Throwable) {
        client.close()
        throw t
    }

    private val watcher: NetworkWatcher? = if (config.watchNetwork && context != null) {
        NetworkWatcher(context, client)
    } else {
        null
    }

    private val callListeners = CopyOnWriteArrayList<(CallEvent) -> Unit>()
    private val participantListeners = CopyOnWriteArrayList<(List<Participant>) -> Unit>()
    private val stateListeners = CopyOnWriteArrayList<(ConnectionState, ConnectionState) -> Unit>()
    private val fullStateListeners = CopyOnWriteArrayList<(PiccoloCallState) -> Unit>()
    private val errorListeners = CopyOnWriteArrayList<(CallEvent.Error) -> Unit>()
    private val pendingJoins = mutableListOf<CompletableFuture<CallEvent.Attached>>()
    private val eventHandlers = HashMap<String, CopyOnWriteArrayList<(ByteArray) -> Unit>>()
    private val eventLock = Any()
    private val subLock = Any()
    private val subGen = AtomicLong(0L)
    private val subExecutor = latestTaskExecutor("piccolo-subscribe")
    private val main = Handler(Looper.getMainLooper())
    private var pendingSubscribedTargets: List<SubscriptionTarget>? = null
    private var lastAttached: CallEvent.Attached? = null

    @Volatile private var closed = false
    @Volatile var connection: ConnectionState = ConnectionState.IDLE
        private set
    @Volatile var sessionId: String = ""
        private set
    @Volatile var selfParticipantId: Int = 0
        private set
    @Volatile var generation: Int = 0
        private set
    @Volatile var transport: TransportKind? = null
        private set
    @Volatile var participants: List<Participant> = emptyList()
        private set
    @Volatile var grants: CallGrants? = null
        private set

    private var lastSubscribedTargets: List<SubscriptionTarget>? = null

    private fun deriveQuality(conn: ConnectionState, trans: TransportKind?): ConnectionQuality = when {
        conn == ConnectionState.HANDOVER || conn == ConnectionState.RECONNECTING -> ConnectionQuality.POOR
        conn == ConnectionState.ATTACHED && trans != null -> ConnectionQuality.GOOD
        else -> ConnectionQuality.UNKNOWN
    }

    val stats: CallStats
        get() {
            val conn = connection
            val trans = transport
            return CallStats(
                state = conn,
                transport = trans,
                generation = generation,
                quality = deriveQuality(conn, trans),
            )
        }

    val state: PiccoloCallState
        get() {
            val currentStats = stats
            return PiccoloCallState(
                connection = currentStats.state,
                transport = currentStats.transport,
                sessionId = sessionId,
                selfParticipantId = selfParticipantId,
                generation = currentStats.generation,
                participants = participants,
                grants = grants,
                stats = currentStats,
                audio = audio.state,
            )
        }

    init {
        (audio.driver as? DeviceAudioDriver)?.let { d ->
            d.onError = { msg -> notifyError(CallEvent.Error("audio_error", msg, "")) }
            d.onRouteChanged = { r -> audio.updateRoute(r) }
        }
        client.listener = PiccoloClient.Listener(::handleEvent)
    }

    /** Warm the transport connection while idle so [join] skips handshake RTT. Non-blocking. */
    fun preconnect() {
        check(!closed && connection != ConnectionState.CLOSED) { "call is closed" }
        client.preconnect()
    }

    fun join() {
        check(!closed && connection != ConnectionState.CLOSED) { "call is closed" }
        if (!audio.start()) {
            runCatching { audio.resetOnJoinFailed() }
            if (!closed && connection != ConnectionState.CLOSED) {
                emitError(CallEvent.Error("audio_start_failed", "audio driver failed to start", ""))
            }
            return
        }
        if (closed || connection == ConnectionState.CLOSED) {
            runCatching { watcher?.stop() }
            runCatching { audio.resetOnJoinFailed() }
            return
        }
        try {
            watcher?.start()
            if (closed || connection == ConnectionState.CLOSED) {
                runCatching { watcher?.stop() }
                runCatching { audio.resetOnJoinFailed() }
                return
            }
            client.join()
        } catch (t: Throwable) {
            runCatching { watcher?.stop() }
            runCatching { audio.resetOnJoinFailed() }
            failPendingJoins(t)
            throw t
        }
    }

    fun joinAsync(): CompletableFuture<CallEvent.Attached> {
        val future = CompletableFuture<CallEvent.Attached>()
        synchronized(pendingJoins) {
            if (closed || connection == ConnectionState.CLOSED) {
                future.completeExceptionally(IllegalStateException("call is closed"))
                return future
            }
            val attached = lastAttached
            if (connection == ConnectionState.ATTACHED && attached != null) {
                future.complete(attached)
                return future
            }
            check(pendingJoins.size < 512) { "too many pending joins" }
            pendingJoins += future
        }
        try {
            join()
        } catch (t: Throwable) {
            synchronized(pendingJoins) {
                pendingJoins.remove(future)
            }
            future.completeExceptionally(t)
        }
        return future
    }

    fun networkChanged() {
        client.networkChanged()
    }

    @JvmOverloads
    fun send(name: String, data: ByteArray = ByteArray(0), reliable: Boolean = true): Boolean {
        if (connection == ConnectionState.CLOSED) return false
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

    fun onParticipants(handler: (List<Participant>) -> Unit): () -> Unit {
        participantListeners += handler
        return { participantListeners.remove(handler) }
    }

    fun onState(handler: (PiccoloCallState) -> Unit): () -> Unit {
        fullStateListeners += handler
        return { fullStateListeners.remove(handler) }
    }

    fun onStateChanged(handler: (ConnectionState, ConnectionState) -> Unit): () -> Unit {
        stateListeners += handler
        return { stateListeners.remove(handler) }
    }

    fun onError(handler: (CallEvent.Error) -> Unit): () -> Unit {
        errorListeners += handler
        return { errorListeners.remove(handler) }
    }

    /** Registers the single smoothed audio level handler (local + remote). Passing `null` disables metering. */
    @JvmOverloads
    fun setAudioLevelHandler(intervalMs: Int = 100, handler: ((List<ParticipantAudioLevel>) -> Unit)?) {
        if (handler == null) {
            client.setAudioLevelHandler(0, null)
            return
        }
        if (closed) return
        client.setAudioLevelHandler(intervalMs, handler)
    }

    fun onEvent(name: String, handler: (ByteArray) -> Unit): () -> Unit {
        synchronized(eventLock) {
            check(name in eventHandlers || eventHandlers.size < 1024) { "too many event names" }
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
        closed = true
        client.audioLevelListener = null
        client.setAudioLevelIntervalMs(0)
        synchronized(pendingJoins) { lastAttached = null }
        failPendingJoins(IllegalStateException("call closed before attach"))
        synchronized(subLock) {
            subGen.incrementAndGet()
            pendingSubscribedTargets = null
            subExecutor.shutdownNow()
        }
        try {
            watcher?.stop()
        } finally {
            try {
                audio.stop()
            } finally {
                client.close()
            }
        }
    }

    override fun close() = leave()

    private fun notifyError(ev: CallEvent.Error) {
        errorListeners.forEach { it(ev) }
        callListeners.forEach { it(ev) }
    }

    private fun emitError(ev: CallEvent.Error) {
        failPendingJoins(IllegalStateException("${ev.code}: ${ev.message}"))
        notifyError(ev)
    }

    private fun takePendingJoins() = synchronized(pendingJoins) {
        pendingJoins.toList().also { pendingJoins.clear() }
    }

    private fun failPendingJoins(cause: Throwable) {
        takePendingJoins().forEach { it.completeExceptionally(cause) }
    }

    private fun notifyState() {
        if (fullStateListeners.isEmpty()) return
        val snapshot = state
        fullStateListeners.forEach { it(snapshot) }
    }

    private fun computeDesiredSubscriptions(): List<SubscriptionTarget> {
        val currentParts = participants
        val selfId = selfParticipantId
        val selfSid = sessionId
        val policy = config.autoSubscribe
        if (policy == AutoSubscribePolicy.None) {
            return emptyList()
        }
        return currentParts.filter { p ->
            p.sessionId.isNotEmpty() &&
                !(selfId != 0 && p.participantId == selfId) &&
                !(selfSid.isNotEmpty() && p.sessionId == selfSid) &&
                !audio.isParticipantMuted(p.sessionId) &&
                (policy !is AutoSubscribePolicy.Filter || policy.predicate(p))
        }.map { p ->
            SubscriptionTarget.bySession(p.sessionId, trackType = "audio")
        }.sortedBy { it.sessionId }
            .take(MAX_SUBSCRIPTIONS)
    }

    private companion object {
        const val MAX_SUBSCRIPTIONS = 256
    }

    private fun reconcileSubscriptions() {
        if (config.autoSubscribe == AutoSubscribePolicy.None) return
        if (connection != ConnectionState.ATTACHED && connection != ConnectionState.HANDOVER) return
        synchronized(subLock) {
            if (subExecutor.isShutdown) return
            val desired = computeDesiredSubscriptions()
            val baseline = pendingSubscribedTargets ?: lastSubscribedTargets
            if (desired == baseline) return
            if (desired.isEmpty() && baseline == null) return
            pendingSubscribedTargets = desired
            val gen = subGen.incrementAndGet()
            subExecutor.execute {
                if (subGen.get() != gen || (connection != ConnectionState.ATTACHED && connection != ConnectionState.HANDOVER)) {
                    synchronized(subLock) {
                        if (subGen.get() == gen) pendingSubscribedTargets = null
                    }
                    return@execute
                }
                val ok = runCatching { client.subscribe(desired) }
                    .onFailure { err ->
                        if (subGen.get() != gen) return@onFailure
                        val ev = CallEvent.Error("subscribe_failed", err.message ?: "subscribe failed", "")
                        main.post {
                            if (closed || subGen.get() != gen) return@post
                            notifyError(ev)
                        }
                    }
                    .isSuccess
                synchronized(subLock) {
                    if (subGen.get() == gen) {
                        pendingSubscribedTargets = null
                        if (ok) {
                            lastSubscribedTargets = desired
                        }
                    }
                }
            }
        }
    }

    internal fun handleEvent(ev: CallEvent) {
        when (ev) {
            is CallEvent.StateChanged -> {
                val from = ConnectionState.parse(ev.from)
                val to = ConnectionState.parse(ev.to)
                connection = to
                if (to == ConnectionState.RECONNECTING) {
                    synchronized(subLock) {
                        subGen.incrementAndGet()
                        pendingSubscribedTargets = null
                    }
                }
                stateListeners.forEach { it(from, to) }
                notifyState()
            }
            is CallEvent.Attached -> {
                val prev = connection
                connection = ConnectionState.ATTACHED
                sessionId = ev.sessionId
                selfParticipantId = ev.selfParticipantId
                generation = ev.generation
                transport = TransportKind.parseOrNull(ev.transport)
                synchronized(pendingJoins) { lastAttached = ev }
                if (prev != ConnectionState.ATTACHED) stateListeners.forEach { it(prev, ConnectionState.ATTACHED) }
                notifyState()
                takePendingJoins().forEach { it.complete(ev) }
                if (participants.isNotEmpty()) reconcileSubscriptions()
            }
            is CallEvent.StateUpdated -> {
                val parts = ev.state.participants
                participants = parts
                participantListeners.forEach { it(parts) }
                notifyState()
                reconcileSubscriptions()
            }
            is CallEvent.GrantsChanged -> {
                grants = ev.grants
                if (!audio.applyGrants(ev.grants)) {
                    notifyState()
                }
            }
            is CallEvent.RemoteMuted -> audio.applyRemoteMute(ev.mute)
            is CallEvent.CustomEvent -> {
                val list = synchronized(eventLock) { eventHandlers[ev.name] }
                list?.forEach { it(ev.data) }
            }
            is CallEvent.Closed -> {
                closed = true
                client.setAudioLevelHandler(0, null)
                synchronized(pendingJoins) { lastAttached = null }
                val prev = connection
                connection = ConnectionState.CLOSED
                sessionId = ""
                selfParticipantId = 0
                generation = 0
                transport = null
                participants = emptyList()
                grants = null
                synchronized(subLock) {
                    subGen.incrementAndGet()
                    pendingSubscribedTargets = null
                    lastSubscribedTargets = null
                    subExecutor.shutdownNow()
                }
                watcher?.stop()
                audio.resetOnClosed(notify = false)
                if (prev != ConnectionState.CLOSED) stateListeners.forEach { it(prev, ConnectionState.CLOSED) }
                participantListeners.forEach { it(emptyList()) }
                notifyState()
                failPendingJoins(IllegalStateException("call closed before attach: ${ev.code}"))
            }
            is CallEvent.Error -> {
                emitError(ev)
                return
            }
        }
        try {
            callListeners.forEach { it(ev) }
        } finally {
            if (ev is CallEvent.Closed) {
                client.listener = null
                client.close()
            }
        }
    }
}
