package io.getstream.piccolo

import android.os.Handler
import android.os.Looper
import android.util.Base64
import org.json.JSONArray
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.security.KeyStore
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager

// Token requests and subscription snapshots both supersede older pending work.
internal fun latestTaskExecutor(name: String) = ThreadPoolExecutor(
    1, 1, 0L, TimeUnit.MILLISECONDS, ArrayBlockingQueue(1),
    { task -> Thread(task, name).apply { isDaemon = true } },
    ThreadPoolExecutor.DiscardOldestPolicy(),
)

/**
 * Configuration for [PiccoloClient].
 *
 * Security: TLS verification is always strict. When [caPem] is empty, platform CA roots are
 * exported from Android's default [X509TrustManager] (`TrustManagerFactory`) and passed to
 * native Rustls; native also checks `/apex/com.android.conscrypt/cacerts` and
 * `/system/etc/security/cacerts` and fails closed if no roots exist.
 *
 * Note: End-to-end media encryption (E2EE) is not yet supported by the Android audio host;
 * if an SFU reports `e2ee_enabled = true`, the client emits [CallEvent.Error] with code
 * `"e2ee_unsupported"` and closes immediately.
 */
data class PiccoloConfig(
    val url: String,
    val callCid: String,
    val initialToken: String? = null,
    /**
     * Optional provider invoked on a dedicated worker thread whenever Signal v2 requests
     * a join JWT. When null, requests without a pre-seeded [initialToken] fail closed.
     */
    val tokenProvider: (() -> String)? = null,
    /** Explicit pinned CA certificate(s) in PEM format. Empty uses Android system trust roots. */
    val caPem: ByteArray = ByteArray(0),
    val includeMetadata: Boolean = false,
    val publishAudio: Boolean = true,
    val bitrate: Int = 32_000,
    val red: Boolean = true,
    val rtx: Boolean = true,
    val dtx: Boolean = true,
    /** Maximum reconnect/join retry attempts (`0` means unlimited until `leave()` or terminal close). */
    val maxRetries: Int = 0,
    val unifiedSessionId: String = "",
    /**
     * Allow `Migrate` to target a different host than [url] (default `false`, enforcing the
     * same-host trust boundary). Plaintext `ws://` downgrades remain blocked regardless.
     */
    val allowCrossHostMigrate: Boolean = false,
)

/** Resolved inbound RTP/RTX track binding and codec classification. */
data class TrackRoute(
    val participantId: Int,
    val trackId: Int,
    val receiverId: Int,
    val layerIndex: Int,
    val isRtx: Boolean,
    val isRed: Boolean,
    val trackType: String,
    val codec: String,
    val payloadType: Int,
)

/** Declarative codec encoding descriptor for [TrackSpec]. */
data class TrackEncodingSpec(
    val codec: String = "opus",
    val payloadType: Int = 111,
    val rtxPayloadType: Int = 0,
    val redPayloadType: Int = 0,
    val clockRate: Int = 48_000,
    val channels: Int = 1,
    val dtx: Boolean = true,
    val fmtp: String = "minptime=10;useinbandfec=1",
) {
    internal fun toJsonObject(): JSONObject = JSONObject().apply {
        if (codec.isNotEmpty()) put("codec", codec)
        if (payloadType != 0) put("payload_type", payloadType)
        if (rtxPayloadType != 0) put("rtx_payload_type", rtxPayloadType)
        if (redPayloadType != 0) put("red_payload_type", redPayloadType)
        if (clockRate != 0) put("clock_rate", clockRate)
        if (channels != 0) put("channels", channels)
        put("dtx", dtx)
        if (fmtp.isNotEmpty()) put("fmtp", fmtp)
    }
}

/** Declarative RTP layer descriptor for [TrackSpec]. */
data class TrackLayerSpec(
    val ssrc: Int,
    val rtxSsrc: Int = 0,
    val rid: String = "",
    val width: Int = 0,
    val height: Int = 0,
    val fps: Int = 0,
    val maxBitrateBps: Int = 0,
    val inactive: Boolean = false,
) {
    internal fun toJsonObject(): JSONObject = JSONObject().apply {
        put("ssrc", ssrc.toLong() and 0xFFFF_FFFFL)
        if (rtxSsrc != 0) put("rtx_ssrc", rtxSsrc.toLong() and 0xFFFF_FFFFL)
        if (rid.isNotEmpty()) put("rid", rid)
        if (width != 0) put("width", width)
        if (height != 0) put("height", height)
        if (fps != 0) put("fps", fps)
        if (maxBitrateBps != 0) put("max_bitrate_bps", maxBitrateBps.toLong() and 0xFFFF_FFFFL)
        if (inactive) put("inactive", inactive)
    }
}

/**
 * Declarative published track descriptor for [PiccoloClient.publish].
 *
 * Matches the strict JSON schema enforced natively by `media-android`.
 */
data class TrackSpec(
    val trackId: Int,
    val trackType: String = "audio",
    val muted: Boolean = false,
    val paused: Boolean = false,
    val encodings: List<TrackEncodingSpec> = emptyList(),
    val layers: List<TrackLayerSpec> = emptyList(),
) {
    internal fun toJsonObject(): JSONObject = JSONObject().apply {
        put("track_id", trackId)
        if (trackType.isNotEmpty()) put("track_type", trackType)
        if (muted) put("muted", muted)
        if (paused) put("paused", paused)
        if (encodings.isNotEmpty()) {
            put("encodings", JSONArray().apply {
                for (enc in encodings) put(enc.toJsonObject())
            })
        }
        if (layers.isNotEmpty()) {
            put("layers", JSONArray().apply {
                for (layer in layers) put(layer.toJsonObject())
            })
        }
    }

    companion object {
        @JvmStatic
        @JvmOverloads
        fun opusAudio(
            ssrc: Int,
            trackId: Int = 1,
            payloadType: Int = 111,
            muted: Boolean = false,
            paused: Boolean = false,
            dtx: Boolean = true,
        ): TrackSpec = TrackSpec(
            trackId = trackId,
            trackType = "audio",
            muted = muted,
            paused = paused,
            encodings = listOf(
                TrackEncodingSpec(
                    codec = "opus",
                    payloadType = payloadType,
                    clockRate = 48_000,
                    channels = 1,
                    dtx = dtx,
                    fmtp = "minptime=10;useinbandfec=1",
                ),
            ),
            layers = listOf(TrackLayerSpec(ssrc = ssrc)),
        )
    }
}

/**
 * Declarative video or screen-share subscription intent.
 *
 * Audio tracks are subscribed automatically by active speaker in Signal v2; use
 * [SubscriptionTarget.bySession] for video / screen-share targets that survive cross-SFU
 * migration in 1-RTT (`Attach.subscribe`).
 */
data class SubscriptionTarget(
    val sessionId: String = "",
    val trackType: String = "video",
    val participantId: Int = 0,
    val trackId: Int = 0,
    val rid: String = "",
    val width: Int = 0,
    val height: Int = 0,
    val maxFps: Int = 0,
) {
    internal fun toJsonObject(): JSONObject = JSONObject().apply {
        if (sessionId.isNotEmpty()) put("session_id", sessionId)
        if (trackType.isNotEmpty()) put("track_type", trackType)
        if (participantId != 0) put("participant_id", participantId)
        if (trackId != 0) put("track_id", trackId)
        if (rid.isNotEmpty()) put("rid", rid)
        if (width != 0) put("width", width)
        if (height != 0) put("height", height)
        if (maxFps != 0) put("max_fps", maxFps)
    }

    companion object {
        @JvmStatic
        fun bySession(
            sessionId: String,
            trackType: String = "video",
            rid: String = "",
            width: Int = 0,
            height: Int = 0,
            maxFps: Int = 0,
        ): SubscriptionTarget = SubscriptionTarget(
            sessionId = sessionId,
            trackType = trackType,
            rid = rid,
            width = width,
            height = height,
            maxFps = maxFps,
        )
    }
}

/** Immutable snapshot of materialized Signal v2 call state. */
data class CallSnapshot(
    val epoch: Int,
    val version: Int,
    val truncated: Boolean,
    val total: Int,
    val anonymous: Int,
    val pins: List<Int>,
    val mediaCapable: Boolean,
    val participantsJson: String,
    val rawJson: String,
)

/** Typed codec encoding on a remote participant track. */
data class TrackEncoding(
    val codec: String,
    val payloadType: Int,
    val rtxPayloadType: Int,
    val redPayloadType: Int,
    val clockRate: Int,
    val channels: Int,
    val dtx: Boolean,
    val fmtp: String,
)

/** Typed RTP layer on a remote participant track. */
data class TrackLayer(
    val ssrc: Int,
    val rtxSsrc: Int,
    val rid: String,
    val width: Int,
    val height: Int,
    val fps: Int,
    val maxBitrateBps: Int,
    val inactive: Boolean,
)

/** Typed track description on a remote participant. */
data class Track(
    val trackId: Int,
    val trackType: String,
    val muted: Boolean,
    val paused: Boolean,
    val encodings: List<TrackEncoding>,
    val layers: List<TrackLayer>,
)

/** Typed metadata attached to a call participant. */
data class ParticipantMetadata(
    val name: String,
    val image: String,
    val roles: List<String>,
    val joinedAtOffsetSeconds: Int,
    val custom: ByteArray,
) {
    override fun equals(other: Any?): Boolean =
        this === other || (
            other is ParticipantMetadata &&
                name == other.name &&
                image == other.image &&
                roles == other.roles &&
                joinedAtOffsetSeconds == other.joinedAtOffsetSeconds &&
                custom.contentEquals(other.custom)
            )

    override fun hashCode(): Int =
        (((name.hashCode() * 31 + image.hashCode()) * 31 + roles.hashCode()) * 31 + joinedAtOffsetSeconds) * 31 +
            custom.contentHashCode()
}

/** Typed participant view inside [CallState]. */
data class Participant(
    val participantId: Int,
    val backstage: Boolean,
    val userId: String,
    val sessionId: String,
    val tracks: List<Track>,
    val metadata: ParticipantMetadata?,
)

/** Materialized Signal v2 call state. */
data class CallState(
    val epoch: Int,
    val version: Int,
    val truncated: Boolean,
    val total: Int,
    val anonymous: Int,
    val pins: List<Int>,
    val participants: List<Participant>,
)

/** Publish permission grants updated by the SFU. */
data class CallGrants(
    val canPublishAudio: Boolean,
    val canPublishVideo: Boolean,
    val canScreenshare: Boolean,
)

/** Server-initiated mute notification for a published track. */
data class RemoteMute(
    val trackId: Int,
    val reason: Int,
)

/** Smoothed per-participant/per-track audio level sample emitted by Rust. */
data class ParticipantAudioLevel(
    val participantId: Int,
    val userId: String,
    val sessionId: String,
    val trackId: Int,
    val ssrc: Int,
    val level: Float,
    val dbov: Int,
    val isSpeaking: Boolean,
    val isLocal: Boolean,
    val fromExtension: Boolean,
)

/** Typed events emitted by [PiccoloClient] on the main thread. */
sealed class CallEvent {
    data class StateChanged(val from: String, val to: String, val rawJson: String) : CallEvent()

    data class Attached(
        val sessionId: String,
        val selfParticipantId: Int,
        val epoch: Int,
        val startedAtUnix: Int,
        val e2eeEnabled: Boolean,
        val generation: Int,
        val url: String,
        val transport: String,
        val mediaCapable: Boolean,
        val rawJson: String,
    ) : CallEvent()

    data class StateUpdated(val state: CallState) : CallEvent()

    data class GrantsChanged(val grants: CallGrants) : CallEvent()

    data class RemoteMuted(val mute: RemoteMute) : CallEvent()

    data class CustomEvent(val name: String, val data: ByteArray, val rawJson: String) : CallEvent() {
        override fun equals(other: Any?): Boolean =
            this === other || (other is CustomEvent && name == other.name && data.contentEquals(other.data) && rawJson == other.rawJson)

        override fun hashCode(): Int =
            (31 * name.hashCode() + data.contentHashCode()) * 31 + rawJson.hashCode()
    }

    data class Error(val code: String, val message: String, val rawJson: String) : CallEvent()

    data class Closed(val code: String, val rawJson: String) : CallEvent()
}

/**
 * Piccolo (`stream.video.sfu.piccolo`) + QUIC media client powered by Rust `media-signal`
 * inside `libpiccolo.so`: Tokio + Quinn + strict Rustls TLS + Happy Eyeballs + WebSocket
 * fallback + make-before-break migration + 1-RTT `Attach.subscribe` + Flows 0/1/2/3 + QST1 stats.
 *
 * Implements [AudioIO] so [DeviceAudio] and [FileAudio] drive its 48 kHz mono float PCM rings
 * directly. Event polling runs on a background daemon thread; typed callbacks are dispatched
 * onto `Looper.getMainLooper()`, fenced by lifecycle generation so stale callbacks never run
 * after [close].
 *
 * Thread-safe; call [close] to release native resources.
 */
class PiccoloClient(private val config: PiccoloConfig) : AudioIO, AutoCloseable {
    fun interface Listener {
        fun onEvent(event: CallEvent)
    }

    private val resolvedCaPem: ByteArray = if (config.caPem.isNotEmpty()) {
        config.caPem
    } else {
        loadSystemCaPem()
    }

    @Volatile private var handle: Long = NativeBridge.nativeCreate(
        url = config.url,
        callCid = config.callCid,
        unifiedSessionId = config.unifiedSessionId,
        initialToken = config.initialToken,
        caPem = resolvedCaPem,
        includeMetadata = config.includeMetadata,
        publishAudio = config.publishAudio,
        bitrate = config.bitrate,
        red = config.red,
        rtx = config.rtx,
        dtx = config.dtx,
        maxRetries = config.maxRetries.coerceAtLeast(0),
        allowCrossHostMigrate = config.allowCrossHostMigrate,
    )

    @Volatile private var activeMediaCapable: Boolean = false
    @Volatile private var closeDeadlineNs: Long = 0L
    private val closing = AtomicBoolean(false)
    private val nativeCloseDone = AtomicBoolean(false)
    private val terminalSeen = AtomicBoolean(false)
    private val closeLock = Any()
    private val audioLevelLock = Any()
    private val pendingEvents = ArrayDeque<Pair<Long, CallEvent>>()
    private val pendingAudioLevels = LinkedHashMap<Triple<Boolean, Int, Int>, ParticipantAudioLevel>()
    private var pendingAudioLevelsGen = 0L
    private var criticalOverflowNoticeNeeded = false
    private var stateResyncNeeded = false
    private val drainScheduled = AtomicBoolean(false)
    private val lifecycleGen = AtomicLong(1L)
    private val latestTokenReqId = AtomicLong(0L)
    private val main = Handler(Looper.getMainLooper())
    private val tokenExecutor = latestTaskExecutor("piccolo-token")

    /** Typed callbacks delivered on the main thread. */
    @Volatile var listener: Listener? = null

    /** Single smoothed audio level callback delivered on the main thread. */
    @Volatile var audioLevelListener: ((List<ParticipantAudioLevel>) -> Unit)? = null

    /** True when the active link supports media flows (QUIC datagrams or TCP/WSS tunneling), and false when closed or blocked by E2EE. */
    val mediaCapable: Boolean
        get() {
            val h = handle
            return h != 0L && activeMediaCapable && NativeBridge.nativeMediaCapable(h)
        }

    private val events = Thread({
        while (true) {
            val h: Long
            val gen: Long
            synchronized(closeLock) {
                h = handle
                gen = lifecycleGen.get()
            }
            if (h == 0L) break
            // Sample before polling so events queued by a concurrent close are still drained.
            val closeDone = nativeCloseDone.get()
            val raw = NativeBridge.nativePollEvent(h, 200)
            if (raw == null) {
                if (terminalSeen.get()) break
                if (closing.get()) {
                    if (closeDone) break
                    val deadline = closeDeadlineNs
                    if (deadline != 0L && System.nanoTime() - deadline >= 0L) break
                }
                continue
            }
            dispatchEvent(h, gen, raw)
        }
    }, "piccolo-events").apply {
        isDaemon = true
        start()
    }

    internal fun dispatchEvent(h: Long, gen: Long, raw: String) {
        val obj = runCatching { JSONObject(raw) }.getOrNull() ?: return
        val type = obj.optString("type")

        if (type == "audio_levels") {
            val arr = obj.optJSONArray("levels") ?: return
            val levels = buildList(arr.length()) {
                for (i in 0 until arr.length()) {
                    val item = arr.optJSONObject(i) ?: continue
                    add(
                        ParticipantAudioLevel(
                            participantId = item.optInt("participant_id"),
                            userId = item.optString("user_id"),
                            sessionId = item.optString("session_id"),
                            trackId = item.optInt("track_id"),
                            ssrc = item.optLong("ssrc").toInt(),
                            level = item.optDouble("level", 0.0).toFloat(),
                            dbov = item.optInt("dbov", 127),
                            isSpeaking = item.optBoolean("is_speaking", false),
                            isLocal = item.optBoolean("is_local", false),
                            fromExtension = item.optBoolean("from_extension", false),
                        ),
                    )
                }
            }
            postAudioLevels(h, gen, levels)
            return
        }

        if (type == "token_required") {
            val reqId = obj.optLong("request_id", 0L)
            val accepted = synchronized(closeLock) {
                h != 0L && handle == h && lifecycleGen.get() == gen
            }
            if (!accepted) return
            latestTokenReqId.set(reqId)
            val provider = config.tokenProvider
            if (provider == null) {
                val stillValid = synchronized(closeLock) {
                    !closing.get() && h != 0L && handle == h && lifecycleGen.get() == gen && latestTokenReqId.get() == reqId
                }
                if (stillValid) {
                    NativeBridge.nativeSupplyToken(h, reqId, "")
                }
            } else if (!closing.get() && !tokenExecutor.isShutdown) {
                runCatching {
                    tokenExecutor.execute {
                        val jwt = runCatching { provider.invoke() }.getOrDefault("")
                        val stillValid = synchronized(closeLock) {
                            !closing.get() && h != 0L && handle == h && lifecycleGen.get() == gen && latestTokenReqId.get() == reqId
                        }
                        if (stillValid) {
                            NativeBridge.nativeSupplyToken(h, reqId, jwt)
                        }
                    }
                }
            }
            return
        }

        val event: CallEvent = when (type) {
            "state_changed" -> CallEvent.StateChanged(
                from = obj.optString("from"),
                to = obj.optString("to"),
                rawJson = raw,
            )
            "attached" -> {
                val cap = obj.optBoolean("media_capable", false)
                synchronized(closeLock) {
                    if (h != 0L && handle == h && lifecycleGen.get() == gen) {
                        activeMediaCapable = cap
                    }
                }
                CallEvent.Attached(
                    sessionId = obj.optString("session_id"),
                    selfParticipantId = obj.optInt("self_participant_id"),
                    epoch = obj.optInt("epoch"),
                    startedAtUnix = obj.optInt("started_at_unix"),
                    e2eeEnabled = obj.optBoolean("e2ee_enabled", false),
                    generation = obj.optInt("generation"),
                    url = obj.optString("url"),
                    transport = obj.optString("transport"),
                    mediaCapable = cap,
                    rawJson = raw,
                )
            }
            "state_delta" -> {
                // The delta JSON carries only `upserted`/`removed`; the materialized store is the source of truth.
                postEvent(h, gen, CallEvent.StateUpdated(parseCallState(snapshot().rawJson)))
                return
            }
            "session_update" -> {
                obj.optJSONObject("grants")?.let { g ->
                    postEvent(
                        h,
                        gen,
                        CallEvent.GrantsChanged(
                            CallGrants(
                                canPublishAudio = g.optBoolean("can_publish_audio", false),
                                canPublishVideo = g.optBoolean("can_publish_video", false),
                                canScreenshare = g.optBoolean("can_screenshare", false),
                            ),
                        ),
                    )
                }
                obj.optJSONArray("remote_mutes")?.let { arr ->
                    for (i in 0 until arr.length()) {
                        val m = arr.optJSONObject(i) ?: continue
                        postEvent(
                            h,
                            gen,
                            CallEvent.RemoteMuted(
                                RemoteMute(
                                    trackId = m.optInt("track_id"),
                                    reason = m.optInt("reason"),
                                ),
                            ),
                        )
                    }
                }
                return
            }
            "custom_event" -> {
                val b64 = obj.optString("data_b64")
                val data = if (b64.isEmpty()) {
                    ByteArray(0)
                } else {
                    runCatching { Base64.decode(b64, Base64.DEFAULT) }.getOrNull() ?: return
                }
                CallEvent.CustomEvent(
                    name = obj.optString("name"),
                    data = data,
                    rawJson = raw,
                )
            }
            "error" -> CallEvent.Error(
                code = obj.optString("code"),
                message = obj.optString("message"),
                rawJson = raw,
            )
            "closed" -> {
                var terminal = false
                synchronized(closeLock) {
                    if (h != 0L && handle == h && lifecycleGen.get() == gen) {
                        activeMediaCapable = false
                        terminalSeen.set(true)
                        terminal = true
                    }
                }
                if (terminal) {
                    tokenExecutor.shutdownNow()
                    synchronized(audioLevelLock) {
                        audioLevelListener = null
                        synchronized(pendingEvents) {
                            pendingAudioLevels.clear()
                        }
                        setAudioLevelIntervalMs(0)
                    }
                }
                CallEvent.Closed(
                    code = obj.optString("code"),
                    rawJson = raw,
                )
            }
            else -> return
        }
        postEvent(h, gen, event)
    }

    private fun isDroppable(event: CallEvent): Boolean =
        event is CallEvent.CustomEvent || event is CallEvent.StateUpdated

    private fun isReplaceable(event: CallEvent): Boolean =
        event is CallEvent.StateChanged || event is CallEvent.Error

    private fun postEvent(h: Long, gen: Long, event: CallEvent) {
        val scheduled = synchronized(closeLock) {
            if (h == 0L || handle != h || lifecycleGen.get() != gen) return
            synchronized(pendingEvents) {
                if (pendingEvents.size >= MAX_PENDING_EVENTS) {
                    val dropIdx = pendingEvents.indexOfFirst { it.second is CallEvent.CustomEvent }
                        .takeIf { it >= 0 }
                        ?: if (event is CallEvent.CustomEvent) {
                            return
                        } else {
                            pendingEvents.indexOfFirst { isDroppable(it.second) }.takeIf { it >= 0 }
                                ?: pendingEvents.indexOfFirst { isReplaceable(it.second) }
                        }
                    if (dropIdx >= 0) {
                        val dropped = pendingEvents.removeAt(dropIdx)
                        if (dropped.second is CallEvent.StateUpdated && event !is CallEvent.StateUpdated) {
                            if (pendingEvents.none { it.second is CallEvent.StateUpdated }) {
                                stateResyncNeeded = true
                            }
                        }
                    } else if (isDroppable(event) || isReplaceable(event)) {
                        if (event is CallEvent.StateUpdated) stateResyncNeeded = true
                        return
                    } else {
                        pendingEvents.removeFirst()
                        criticalOverflowNoticeNeeded = true
                    }
                }
                pendingEvents.addLast(gen to event)
            }
            drainScheduled.compareAndSet(false, true)
        }
        if (scheduled) {
            main.post(::drainPendingEvents)
        }
    }

    private fun postAudioLevels(h: Long, gen: Long, levels: List<ParticipantAudioLevel>) {
        if (levels.isEmpty()) return
        val scheduled = synchronized(closeLock) {
            if (h == 0L || handle != h || lifecycleGen.get() != gen) return
            synchronized(pendingEvents) {
                if (pendingAudioLevelsGen != gen) {
                    pendingAudioLevels.clear()
                    pendingAudioLevelsGen = gen
                }
                for (lv in levels) {
                    val key = Triple(lv.isLocal, lv.participantId, lv.trackId)
                    if (key in pendingAudioLevels || pendingAudioLevels.size < MAX_AUDIO_LEVEL_ENTRIES) {
                        pendingAudioLevels[key] = lv
                    }
                }
            }
            drainScheduled.compareAndSet(false, true)
        }
        if (scheduled) {
            main.post(::drainPendingEvents)
        }
    }

    private fun drainPendingEvents() {
        while (true) {
            var resyncGen = 0L
            var levelPair: Pair<Long, List<ParticipantAudioLevel>>? = null
            val next = synchronized(pendingEvents) {
                val item = pendingEvents.removeFirstOrNull()
                if (item != null) {
                    if (item.second is CallEvent.Closed) {
                        criticalOverflowNoticeNeeded = false
                        stateResyncNeeded = false
                        pendingAudioLevels.clear()
                    } else if (item.second is CallEvent.StateUpdated) {
                        stateResyncNeeded = false
                    }
                    item
                } else if (criticalOverflowNoticeNeeded) {
                    criticalOverflowNoticeNeeded = false
                    lifecycleGen.get() to CallEvent.Error(
                        code = "event_overflow",
                        message = "event queue overflowed; fetch snapshot to resync state",
                        rawJson = "",
                    )
                } else if (stateResyncNeeded) {
                    stateResyncNeeded = false
                    resyncGen = lifecycleGen.get()
                    null
                } else if (pendingAudioLevels.isNotEmpty()) {
                    val snapshot = pendingAudioLevels.values.sortedWith(
                        compareByDescending<ParticipantAudioLevel> { it.level }
                            .thenByDescending { it.isLocal }
                            .thenBy { it.participantId }
                            .thenBy { it.trackId }
                            .thenBy { it.ssrc },
                    )
                    levelPair = pendingAudioLevelsGen to snapshot
                    pendingAudioLevels.clear()
                    null
                } else {
                    drainScheduled.set(false)
                    null
                }
            }
            if (levelPair != null) {
                val (gen, levels) = levelPair
                if (lifecycleGen.get() != gen) continue
                try {
                    audioLevelListener?.invoke(levels)
                } catch (t: Throwable) {
                    synchronized(pendingEvents) {
                        if (pendingEvents.isEmpty() && !criticalOverflowNoticeNeeded && !stateResyncNeeded && pendingAudioLevels.isEmpty()) {
                            drainScheduled.set(false)
                        } else {
                            main.post(::drainPendingEvents)
                        }
                    }
                    throw t
                }
                continue
            }
            val eventPair = if (next != null) {
                next
            } else if (resyncGen != 0L) {
                if (handle == 0L || lifecycleGen.get() != resyncGen) continue
                resyncGen to CallEvent.StateUpdated(parseCallState(snapshot().rawJson))
            } else {
                break
            }
            val (gen, event) = eventPair
            if (lifecycleGen.get() != gen) continue
            try {
                listener?.onEvent(event)
            } catch (t: Throwable) {
                synchronized(pendingEvents) {
                    if (pendingEvents.isEmpty() && !criticalOverflowNoticeNeeded && !stateResyncNeeded && pendingAudioLevels.isEmpty()) {
                        drainScheduled.set(false)
                    } else {
                        main.post(::drainPendingEvents)
                    }
                }
                throw t
            }
        }
    }

    private fun finishClosedDrain(expectedGen: Long) {
        try {
            drainPendingEvents()
        } catch (t: Throwable) {
            val more = synchronized(pendingEvents) {
                pendingEvents.isNotEmpty() || criticalOverflowNoticeNeeded || stateResyncNeeded || pendingAudioLevels.isNotEmpty()
            }
            if (more) {
                main.post { finishClosedDrain(expectedGen) }
            } else {
                synchronized(closeLock) {
                    if (lifecycleGen.get() == expectedGen) {
                        lifecycleGen.incrementAndGet()
                    }
                    synchronized(pendingEvents) {
                        pendingEvents.clear()
                        pendingAudioLevels.clear()
                        criticalOverflowNoticeNeeded = false
                        stateResyncNeeded = false
                    }
                }
            }
            throw t
        }
        synchronized(closeLock) {
            if (lifecycleGen.get() == expectedGen) {
                lifecycleGen.incrementAndGet()
            }
            synchronized(pendingEvents) {
                pendingEvents.clear()
                pendingAudioLevels.clear()
                criticalOverflowNoticeNeeded = false
                stateResyncNeeded = false
            }
        }
    }

    /** Warm the transport connection while idle so [join] skips handshake RTT. Non-blocking. */
    fun preconnect() {
        val h = handle
        if (h != 0L) NativeBridge.nativePreconnect(h)
    }

    /** Start connecting (`Attach(Join)`). Non-blocking. */
    fun join() {
        val h = handle
        if (h != 0L) NativeBridge.nativeJoin(h)
    }

    private fun parseCallState(rawJson: String): CallState {
        val obj = runCatching { JSONObject(rawJson) }.getOrNull() ?: JSONObject()
        val pinsArr = obj.optJSONArray("pins")
        val pins = if (pinsArr != null) {
            List(pinsArr.length()) { i -> pinsArr.optInt(i) }
        } else {
            emptyList()
        }
        val partsArr = obj.optJSONArray("participants")
        val parts = if (partsArr != null) {
            buildList(partsArr.length()) {
                for (i in 0 until partsArr.length()) {
                    val p = partsArr.optJSONObject(i) ?: continue
                    val tracksArr = p.optJSONArray("tracks")
                    val tracks = if (tracksArr != null) {
                        buildList(tracksArr.length()) {
                            for (ti in 0 until tracksArr.length()) {
                                val t = tracksArr.optJSONObject(ti) ?: continue
                                val encArr = t.optJSONArray("encodings")
                                val encs = if (encArr != null) {
                                    buildList(encArr.length()) {
                                        for (ei in 0 until encArr.length()) {
                                            val e = encArr.optJSONObject(ei) ?: continue
                                            add(
                                                TrackEncoding(
                                                    codec = e.optString("codec"),
                                                    payloadType = e.optInt("payload_type"),
                                                    rtxPayloadType = e.optInt("rtx_payload_type"),
                                                    redPayloadType = e.optInt("red_payload_type"),
                                                    clockRate = e.optInt("clock_rate"),
                                                    channels = e.optInt("channels"),
                                                    dtx = e.optBoolean("dtx", false),
                                                    fmtp = e.optString("fmtp"),
                                                ),
                                            )
                                        }
                                    }
                                } else {
                                    emptyList()
                                }
                                val layerArr = t.optJSONArray("layers")
                                val layers = if (layerArr != null) {
                                    buildList(layerArr.length()) {
                                        for (li in 0 until layerArr.length()) {
                                            val l = layerArr.optJSONObject(li) ?: continue
                                            add(
                                                TrackLayer(
                                                    ssrc = l.optInt("ssrc"),
                                                    rtxSsrc = l.optInt("rtx_ssrc"),
                                                    rid = l.optString("rid"),
                                                    width = l.optInt("width"),
                                                    height = l.optInt("height"),
                                                    fps = l.optInt("fps"),
                                                    maxBitrateBps = l.optInt("max_bitrate_bps"),
                                                    inactive = l.optBoolean("inactive", false),
                                                ),
                                            )
                                        }
                                    }
                                } else {
                                    emptyList()
                                }
                                add(
                                    Track(
                                        trackId = t.optInt("track_id"),
                                        trackType = t.optString("track_type"),
                                        muted = t.optBoolean("muted", false),
                                        paused = t.optBoolean("paused", false),
                                        encodings = encs,
                                        layers = layers,
                                    ),
                                )
                            }
                        }
                    } else {
                        emptyList()
                    }
                    val mdObj = p.optJSONObject("metadata")
                    val md = if (mdObj != null) {
                        val rolesArr = mdObj.optJSONArray("roles")
                        val roles = if (rolesArr != null) {
                            List(rolesArr.length()) { ri -> rolesArr.optString(ri) }
                        } else {
                            emptyList()
                        }
                        val customBytes = runCatching {
                            Base64.decode(mdObj.optString("custom_b64"), Base64.DEFAULT)
                        }.getOrDefault(ByteArray(0))
                        ParticipantMetadata(
                            name = mdObj.optString("name"),
                            image = mdObj.optString("image"),
                            roles = roles,
                            joinedAtOffsetSeconds = mdObj.optInt("joined_at_offset_seconds"),
                            custom = customBytes,
                        )
                    } else {
                        null
                    }
                    add(
                        Participant(
                            participantId = p.optInt("participant_id"),
                            backstage = p.optBoolean("backstage", false),
                            userId = p.optString("user_id"),
                            sessionId = p.optString("session_id"),
                            tracks = tracks,
                            metadata = md,
                        ),
                    )
                }
            }
        } else {
            emptyList()
        }
        return CallState(
            epoch = obj.optInt("epoch"),
            version = obj.optInt("version"),
            truncated = obj.optBoolean("truncated", false),
            total = obj.optInt("total"),
            anonymous = obj.optInt("anonymous"),
            pins = pins,
            participants = parts,
        )
    }

    /** Declaratively replace published tracks using typed [TrackSpec]s. */
    fun publish(tracks: List<TrackSpec>) {
        val arr = JSONArray()
        for (t in tracks) arr.put(t.toJsonObject())
        publish(arr.toString())
    }

    /** Declaratively replace published tracks from a strict JSON array of track descriptors. */
    fun publish(tracksJson: String) {
        val h = handle
        if (h != 0L) NativeBridge.nativePublishJson(h, tracksJson)
    }

    /** Declaratively replace video / screen-share subscriptions using typed [SubscriptionTarget]s. */
    fun subscribe(targets: List<SubscriptionTarget>) {
        val arr = JSONArray()
        for (t in targets) arr.put(t.toJsonObject())
        subscribeJson(arr.toString())
    }

    /** Declaratively replace subscriptions from a strict JSON array of subscription descriptors. */
    fun subscribeJson(subsJson: String) {
        val h = handle
        if (h != 0L) NativeBridge.nativeSubscribeJson(h, subsJson)
    }

    /** Send a reliable custom event (`name`, `data`) on the ordered signaling stream. */
    fun sendEvent(name: String, data: ByteArray) {
        val h = handle
        if (h != 0L) NativeBridge.nativeSendEvent(h, name, data)
    }

    /** Send an unreliable custom event (`name`, `data`) on `FLOW_EPHEMERAL`; returns false if dropped. */
    fun sendUnreliableEvent(name: String, data: ByteArray): Boolean {
        val h = handle
        return h != 0L && NativeBridge.nativeSendUnreliableEvent(h, name, data)
    }

    /** The network may have changed: migrate, or redial whatever is in flight. */
    fun networkChanged() {
        val h = handle
        if (h != 0L) NativeBridge.nativeNetworkChanged(h)
    }

    /** Forward the OS's default network; the core decides what is a change. See [NetworkWatcher]. */
    internal fun networkPath(online: Boolean, network: String?, addresses: String?) {
        val h = handle
        if (h != 0L) NativeBridge.nativeNetworkPath(h, online, network, addresses)
    }

    /** Mute or unmute uplink Opus encoding (advances RTP timeline without sending silence). */
    fun setMuted(muted: Boolean) {
        val h = handle
        if (h != 0L) NativeBridge.nativeSetMuted(h, muted)
    }

    override fun setSoftwareAec(enabled: Boolean, delayMs: Int) {
        val h = handle
        if (h != 0L) NativeBridge.nativeSetSoftwareAec(h, enabled, delayMs)
    }

    /** Set native audio level reporting interval in ms (`0` disables; non-zero clamped to `20..2000`). */
    fun setAudioLevelIntervalMs(intervalMs: Int) {
        val h = handle
        if (h != 0L) NativeBridge.nativeSetAudioLevelIntervalMs(h, intervalMs.coerceAtLeast(0))
    }

    /** Atomically updates the single audio level handler and native reporting interval. */
    fun setAudioLevelHandler(intervalMs: Int, listener: ((List<ParticipantAudioLevel>) -> Unit)?) {
        synchronized(audioLevelLock) {
            if (listener == null) {
                audioLevelListener = null
                synchronized(pendingEvents) {
                    pendingAudioLevels.clear()
                }
                setAudioLevelIntervalMs(0)
                return
            }
            if (closing.get() || terminalSeen.get() || handle == 0L) {
                audioLevelListener = null
                return
            }
            val clamped = if (intervalMs <= 0) 100 else intervalMs.coerceIn(20, 2_000)
            audioLevelListener = listener
            setAudioLevelIntervalMs(clamped)
        }
    }

    /**
     * Locally mute or unmute a remote participant by [sessionId].
     * Drops inbound RTP packets and clears decoder state natively, surviving migration and
     * independent of `Subscribe` / `AutoSubscribePolicy`.
     */
    fun setParticipantMuted(sessionId: String, muted: Boolean) {
        val h = handle
        if (h != 0L && sessionId.isNotEmpty()) {
            NativeBridge.nativeSetParticipantMuted(h, sessionId, muted)
        }
    }

    override fun pushCapture(pcm: FloatArray, n: Int): Int {
        val h = handle
        if (h == 0L) {
            if (n < 0 || n > pcm.size) {
                throw IndexOutOfBoundsException("n=$n out of bounds for pcm.size=${pcm.size}")
            }
            return 0
        }
        return NativeBridge.nativePushCapture(h, pcm, n)
    }

    override fun pullRender(out: FloatArray, n: Int): Int {
        val h = handle
        if (h == 0L) {
            if (n < 0 || n > out.size) {
                throw IndexOutOfBoundsException("n=$n out of bounds for out.size=${out.size}")
            }
            out.fill(0f, 0, n)
            return 0
        }
        return NativeBridge.nativePullRender(h, out, n)
    }

    internal fun pushCaptureDirect(buf: ByteBuffer, n: Int): Int =
        NativeBridge.nativePushCaptureDirect(handle, buf, n)

    internal fun pullRenderDirect(buf: ByteBuffer, n: Int): Int =
        NativeBridge.nativePullRenderDirect(handle, buf, n)

    /** Send one raw RTP packet on Flow 0 (QUIC datagram or TCP/WSS tunnel). */
    fun sendRtp(pkt: ByteArray): Boolean {
        val h = handle
        return h != 0L && NativeBridge.nativeSendRtp(h, pkt)
    }

    /** Send one raw RTCP packet on Flow 1 (QUIC datagram or TCP/WSS tunnel). */
    fun sendRtcp(pkt: ByteArray): Boolean {
        val h = handle
        return h != 0L && NativeBridge.nativeSendRtcp(h, pkt)
    }

    /** Resolve an inbound RTP/RTX SSRC and payload type to a typed [TrackRoute], or null. */
    fun resolveSsrc(ssrc: Int, payloadType: Int = 111): TrackRoute? {
        val h = handle
        if (h == 0L || payloadType !in 0..127) return null
        val raw = NativeBridge.nativeResolveSsrcMediaJson(h, ssrc, payloadType) ?: return null
        if (raw == "null") return null
        val obj = runCatching { JSONObject(raw) }.getOrNull() ?: return null
        return TrackRoute(
            participantId = obj.optInt("participant_id"),
            trackId = obj.optInt("track_id"),
            receiverId = obj.optInt("receiver_id"),
            layerIndex = obj.optInt("layer_index"),
            isRtx = obj.optBoolean("is_rtx", false),
            isRed = obj.optBoolean("is_red", false),
            trackType = obj.optString("track_type"),
            codec = obj.optString("codec"),
            payloadType = obj.optInt("payload_type"),
        )
    }

    /** Immutable snapshot of the current materialized call state (non-blocking). */
    fun snapshot(): CallSnapshot {
        val h = handle
        val raw = if (h != 0L) NativeBridge.nativeSnapshotJson(h) ?: "{}" else "{}"
        val obj = runCatching { JSONObject(raw) }.getOrNull() ?: JSONObject()
        val pinsArr = obj.optJSONArray("pins")
        val pins = if (pinsArr != null) {
            List(pinsArr.length()) { i -> pinsArr.optInt(i) }
        } else {
            emptyList()
        }
        val participants = obj.optJSONArray("participants")?.toString() ?: "[]"
        return CallSnapshot(
            epoch = obj.optInt("epoch"),
            version = obj.optInt("version"),
            truncated = obj.optBoolean("truncated", false),
            total = obj.optInt("total"),
            anonymous = obj.optInt("anonymous"),
            pins = pins,
            mediaCapable = obj.optBoolean("media_capable", false),
            participantsJson = participants,
            rawJson = raw,
        )
    }

    /**
     * Gracefully sends final QST1 stats + `Close(LEAVE)` and terminates the host thread.
     * Idempotent; terminal [CallEvent.Closed] continues draining to [listener].
     */
    fun leave() {
        if (!closing.compareAndSet(false, true)) return
        synchronized(audioLevelLock) {
            audioLevelListener = null
            synchronized(pendingEvents) {
                pendingAudioLevels.clear()
            }
            setAudioLevelIntervalMs(0)
        }
        closeDeadlineNs = System.nanoTime() + CLOSE_WAIT_NS
        activeMediaCapable = false
        try {
            val h = handle
            if (h != 0L) NativeBridge.nativeLeave(h)
        } finally {
            nativeCloseDone.set(true)
        }
    }

    /** Leaves if needed, drains through terminal events, fences stale callbacks, and frees native resources. */
    override fun close() {
        var interrupted = false
        try {
            leave()
            tokenExecutor.shutdownNow()
            if (Thread.currentThread() !== events) {
                try {
                    events.join(CLOSE_JOIN_TIMEOUT_MS)
                } catch (_: InterruptedException) {
                    interrupted = true
                }
            }
            if (Looper.myLooper() == Looper.getMainLooper()) {
                drainPendingEvents()
            }
        } finally {
            val isMain = Looper.myLooper() == Looper.getMainLooper()
            var drainGen = 0L
            val h = synchronized(closeLock) {
                val cur = handle
                handle = 0L
                val hasPending = !isMain && synchronized(pendingEvents) {
                    drainScheduled.get() || pendingEvents.isNotEmpty() || criticalOverflowNoticeNeeded || stateResyncNeeded || pendingAudioLevels.isNotEmpty()
                }
                if (hasPending) {
                    // Fence further native/poll enqueues via handle == 0L while preserving
                    // already-queued events (including terminal StateChanged/Closed) until the
                    // main handler finishes draining them and invalidates lifecycleGen.
                    drainGen = lifecycleGen.get()
                } else {
                    lifecycleGen.incrementAndGet()
                    synchronized(pendingEvents) {
                        pendingEvents.clear()
                        pendingAudioLevels.clear()
                        criticalOverflowNoticeNeeded = false
                        stateResyncNeeded = false
                    }
                }
                cur
            }
            if (drainGen != 0L) {
                main.post { finishClosedDrain(drainGen) }
            }
            if (h != 0L) NativeBridge.nativeDestroy(h)
            if (interrupted) Thread.currentThread().interrupt()
        }
    }

    companion object {
        private const val MAX_PENDING_EVENTS = 256
        private const val MAX_AUDIO_LEVEL_ENTRIES = 64
        private const val CLOSE_WAIT_NS = 3_000_000_000L
        private const val CLOSE_JOIN_TIMEOUT_MS = 3_500L

        /**
         * Exports Android's system trust roots from the default [X509TrustManager] as PEM bytes.
         * Returns an empty array if no platform trust managers are available (native fails closed).
         */
        @JvmStatic
        fun loadSystemCaPem(): ByteArray {
            return runCatching {
                val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
                tmf.init(null as KeyStore?)
                val out = ByteArrayOutputStream()
                var count = 0
                for (tm in tmf.trustManagers) {
                    if (tm is X509TrustManager) {
                        for (cert in tm.acceptedIssuers) {
                            val b64 = Base64.encodeToString(cert.encoded, Base64.NO_WRAP)
                            out.write("-----BEGIN CERTIFICATE-----\n".toByteArray(Charsets.US_ASCII))
                            var i = 0
                            while (i < b64.length) {
                                val end = (i + 64).coerceAtMost(b64.length)
                                out.write(b64.substring(i, end).toByteArray(Charsets.US_ASCII))
                                out.write('\n'.code)
                                i = end
                            }
                            out.write("-----END CERTIFICATE-----\n".toByteArray(Charsets.US_ASCII))
                            count++
                        }
                    }
                }
                if (count > 0) out.toByteArray() else ByteArray(0)
            }.getOrDefault(ByteArray(0))
        }
    }
}
