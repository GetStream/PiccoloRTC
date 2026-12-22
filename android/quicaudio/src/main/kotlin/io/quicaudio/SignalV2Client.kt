package io.quicaudio

import android.os.Handler
import android.os.Looper
import android.util.Base64
import org.json.JSONArray
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.security.KeyStore
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager

/**
 * Configuration for [SignalV2Client].
 *
 * Security: TLS verification is always strict. When [caPem] is empty, platform CA roots are
 * exported from Android's default [X509TrustManager] (`TrustManagerFactory`) and passed to
 * native Rustls; native also checks `/apex/com.android.conscrypt/cacerts` and
 * `/system/etc/security/cacerts` and fails closed if no roots exist.
 *
 * Note: End-to-end media encryption (E2EE) is not yet supported by the Android audio host;
 * if an SFU reports `e2ee_enabled = true`, the client emits [SignalV2Event.Error] with code
 * `"e2ee_unsupported"` and closes immediately.
 */
data class SignalV2Config(
    val url: String,
    val callCid: String,
    val initialToken: String? = null,
    /**
     * Optional provider invoked on a dedicated worker thread whenever Signal v2 emits
     * `token_required`. When null, [SignalV2Event.TokenRequired] is delivered to the listener
     * so the application can respond via [SignalV2Client.supplyToken].
     */
    val tokenProvider: (() -> String)? = null,
    /** Explicit pinned CA certificate(s) in PEM format. Empty uses Android system trust roots. */
    val caPem: ByteArray = ByteArray(0),
    val includeMetadata: Boolean = false,
    val publishAudio: Boolean = true,
    val bitrate: Int = 24_000,
    val unifiedSessionId: String = "",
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
    val fmtp: String = "",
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
 * Declarative published track descriptor for [SignalV2Client.publish].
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

/** Typed events emitted by [SignalV2Client] on the main thread. */
sealed class SignalV2Event {
    data class StateChanged(val from: String, val to: String, val rawJson: String) : SignalV2Event()

    data class Attached(
        val sessionId: String,
        val selfParticipantId: Int,
        val epoch: Int,
        val stateVersion: Int,
        val startedAtUnix: Int,
        val e2eeEnabled: Boolean,
        val generation: Int,
        val url: String,
        val transport: String,
        val mediaCapable: Boolean,
        val rawJson: String,
    ) : SignalV2Event()

    data class StateDelta(
        val epoch: Int,
        val version: Int,
        val isSnapshot: Boolean,
        val rawJson: String,
    ) : SignalV2Event()

    data class SessionUpdate(val rawJson: String) : SignalV2Event()

    data class LiveState(
        val seq: Long,
        val dominantSpeakerId: Int,
        val rawJson: String,
    ) : SignalV2Event()

    data class TokenRequired(val requestId: Long, val rawJson: String) : SignalV2Event()

    data class CustomEvent(val name: String, val data: ByteArray, val rawJson: String) : SignalV2Event() {
        override fun equals(other: Any?): Boolean =
            this === other || (other is CustomEvent && name == other.name && data.contentEquals(other.data) && rawJson == other.rawJson)

        override fun hashCode(): Int =
            (31 * name.hashCode() + data.contentHashCode()) * 31 + rawJson.hashCode()
    }

    data class Error(val code: String, val message: String, val rawJson: String) : SignalV2Event()

    data class Closed(val code: String, val rawJson: String) : SignalV2Event()
}

/**
 * Signal v2 (`stream.video.sfu.signal.v2`) + QUIC media client powered by Rust `media-signal`
 * inside `libquicaudio.so`: Tokio + Quinn + strict Rustls TLS + Happy Eyeballs + WebSocket
 * fallback + make-before-break migration + 1-RTT `Attach.subscribe` + Flows 0/1/2/3 + QST1 stats.
 *
 * Implements [AudioIO] so [DeviceAudio] and [FileAudio] drive its 48 kHz mono float PCM rings
 * directly. Event polling runs on a background daemon thread; typed callbacks are dispatched
 * onto `Looper.getMainLooper()`, fenced by lifecycle generation so stale callbacks never run
 * after [close].
 *
 * Thread-safe; call [close] to release native resources.
 */
class SignalV2Client(private val config: SignalV2Config) : AudioIO, AutoCloseable {
    fun interface Listener {
        fun onEvent(event: SignalV2Event)
    }

    private val resolvedCaPem: ByteArray = if (config.caPem.isNotEmpty()) {
        config.caPem
    } else {
        loadSystemCaPem()
    }

    @Volatile private var handle: Long = SignalV2Bridge.nativeCreate(
        url = config.url,
        callCid = config.callCid,
        unifiedSessionId = config.unifiedSessionId,
        initialToken = config.initialToken,
        caPem = resolvedCaPem,
        includeMetadata = config.includeMetadata,
        publishAudio = config.publishAudio,
        bitrate = config.bitrate,
    )

    @Volatile private var activeMediaCapable: Boolean = false
    @Volatile private var closeDeadlineNs: Long = 0L
    private val closing = AtomicBoolean(false)
    private val nativeCloseDone = AtomicBoolean(false)
    private val terminalSeen = AtomicBoolean(false)
    private val closeLock = Any()
    private val pendingEvents = ArrayDeque<Pair<Long, SignalV2Event>>()
    private val drainScheduled = AtomicBoolean(false)
    private val lifecycleGen = AtomicLong(1L)
    private val latestTokenReqId = AtomicLong(0L)
    private val main = Handler(Looper.getMainLooper())
    private val tokenExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "qa-sigv2-token").apply { isDaemon = true }
    }

    /** Typed callbacks delivered on the main thread. */
    @Volatile var listener: Listener? = null

    /** True when the active link supports media flows (QUIC datagrams or TCP/WSS tunneling), and false when closed or blocked by E2EE. */
    val mediaCapable: Boolean
        get() {
            val h = handle
            return h != 0L && activeMediaCapable && SignalV2Bridge.nativeMediaCapable(h)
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
            val raw = SignalV2Bridge.nativePollEvent(h, 200)
            if (raw == null) {
                if (terminalSeen.get()) break
                if (closing.get()) {
                    if (nativeCloseDone.get()) break
                    val deadline = closeDeadlineNs
                    if (deadline != 0L && System.nanoTime() - deadline >= 0L) break
                }
                continue
            }
            dispatchEvent(h, gen, raw)
        }
    }, "qa-sigv2-events").apply {
        isDaemon = true
        start()
    }

    internal fun dispatchEvent(h: Long, gen: Long, raw: String) {
        val obj = runCatching { JSONObject(raw) }.getOrNull() ?: return
        val type = obj.optString("type")

        if (type == "token_required") {
            val reqId = obj.optLong("request_id", 0L)
            val accepted = synchronized(closeLock) {
                h != 0L && handle == h && lifecycleGen.get() == gen
            }
            if (!accepted) return
            latestTokenReqId.set(reqId)
            val provider = config.tokenProvider
            if (provider != null) {
                if (!closing.get() && !tokenExecutor.isShutdown) {
                    runCatching {
                        tokenExecutor.execute {
                            val jwt = runCatching { provider.invoke() }.getOrDefault("")
                            val stillValid = synchronized(closeLock) {
                                !closing.get() && h != 0L && handle == h && lifecycleGen.get() == gen && latestTokenReqId.get() == reqId
                            }
                            if (stillValid) {
                                SignalV2Bridge.nativeSupplyToken(h, reqId, jwt)
                            }
                        }
                    }
                }
                return
            }
            val event = SignalV2Event.TokenRequired(reqId, raw)
            postEvent(h, gen, event)
            return
        }

        val event: SignalV2Event = when (type) {
            "state_changed" -> SignalV2Event.StateChanged(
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
                SignalV2Event.Attached(
                    sessionId = obj.optString("session_id"),
                    selfParticipantId = obj.optInt("self_participant_id"),
                    epoch = obj.optInt("epoch"),
                    stateVersion = obj.optInt("state_version"),
                    startedAtUnix = obj.optInt("started_at_unix"),
                    e2eeEnabled = obj.optBoolean("e2ee_enabled", false),
                    generation = obj.optInt("generation"),
                    url = obj.optString("url"),
                    transport = obj.optString("transport"),
                    mediaCapable = cap,
                    rawJson = raw,
                )
            }
            "state_delta" -> SignalV2Event.StateDelta(
                epoch = obj.optInt("epoch"),
                version = obj.optInt("version"),
                isSnapshot = obj.optBoolean("is_snapshot", false),
                rawJson = raw,
            )
            "session_update" -> SignalV2Event.SessionUpdate(raw)
            "live_state" -> SignalV2Event.LiveState(
                seq = obj.optLong("seq"),
                dominantSpeakerId = obj.optInt("dominant_speaker_id"),
                rawJson = raw,
            )
            "custom_event" -> {
                val b64 = obj.optString("data_b64")
                val data = if (b64.isEmpty()) {
                    ByteArray(0)
                } else {
                    runCatching { Base64.decode(b64, Base64.DEFAULT) }.getOrNull() ?: return
                }
                SignalV2Event.CustomEvent(
                    name = obj.optString("name"),
                    data = data,
                    rawJson = raw,
                )
            }
            "error" -> SignalV2Event.Error(
                code = obj.optString("code"),
                message = obj.optString("message"),
                rawJson = raw,
            )
            "closed" -> {
                synchronized(closeLock) {
                    if (h != 0L && handle == h && lifecycleGen.get() == gen) {
                        activeMediaCapable = false
                        terminalSeen.set(true)
                    }
                }
                SignalV2Event.Closed(
                    code = obj.optString("code"),
                    rawJson = raw,
                )
            }
            else -> return
        }
        postEvent(h, gen, event)
    }

    private fun postEvent(h: Long, gen: Long, event: SignalV2Event) {
        val scheduled = synchronized(closeLock) {
            if (h == 0L || handle != h || lifecycleGen.get() != gen) return
            synchronized(pendingEvents) {
                pendingEvents.addLast(gen to event)
            }
            drainScheduled.compareAndSet(false, true)
        }
        if (scheduled) {
            main.post(::drainPendingEvents)
        }
    }

    private fun drainPendingEvents() {
        while (true) {
            val next = synchronized(pendingEvents) {
                val item = pendingEvents.removeFirstOrNull()
                if (item == null) {
                    drainScheduled.set(false)
                }
                item
            } ?: break
            val (gen, event) = next
            if (lifecycleGen.get() != gen) continue
            try {
                listener?.onEvent(event)
            } catch (t: Throwable) {
                synchronized(pendingEvents) {
                    if (pendingEvents.isEmpty()) {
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
            val more = synchronized(pendingEvents) { pendingEvents.isNotEmpty() }
            if (more) {
                main.post { finishClosedDrain(expectedGen) }
            } else {
                synchronized(closeLock) {
                    if (lifecycleGen.get() == expectedGen) {
                        lifecycleGen.incrementAndGet()
                    }
                    synchronized(pendingEvents) { pendingEvents.clear() }
                }
            }
            throw t
        }
        synchronized(closeLock) {
            if (lifecycleGen.get() == expectedGen) {
                lifecycleGen.incrementAndGet()
            }
            synchronized(pendingEvents) { pendingEvents.clear() }
        }
    }

    internal fun currentLifecycleGenForTest(): Long = lifecycleGen.get()
    internal fun currentHandleForTest(): Long = handle

    /** Start connecting (`Attach(Join)`). Non-blocking. */
    fun join() {
        val h = handle
        if (h != 0L) SignalV2Bridge.nativeJoin(h)
    }

    /**
     * Supply a fresh join JWT for [requestId] from [SignalV2Event.TokenRequired].
     * Passing `requestId = 0L` pre-seeds the token before [join]. Stale IDs are ignored natively.
     */
    fun supplyToken(requestId: Long, jwt: String) {
        val h = handle
        if (h != 0L) SignalV2Bridge.nativeSupplyToken(h, requestId, jwt)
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
        if (h != 0L) SignalV2Bridge.nativePublishJson(h, tracksJson)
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
        if (h != 0L) SignalV2Bridge.nativeSubscribeJson(h, subsJson)
    }

    /** Send a reliable custom event (`name`, `data`) on the ordered signaling stream. */
    fun sendEvent(name: String, data: ByteArray) {
        val h = handle
        if (h != 0L) SignalV2Bridge.nativeSendEvent(h, name, data)
    }

    /** Send an unreliable custom event (`name`, `data`) on `FLOW_EPHEMERAL`; returns false if dropped. */
    fun sendUnreliableEvent(name: String, data: ByteArray): Boolean {
        val h = handle
        return h != 0L && SignalV2Bridge.nativeSendUnreliableEvent(h, name, data)
    }

    /** Trigger make-before-break handover on the active endpoint (e.g. Wi-Fi to cellular). */
    fun networkChanged() {
        val h = handle
        if (h != 0L) SignalV2Bridge.nativeNetworkChanged(h)
    }

    /** Mute or unmute uplink Opus encoding (advances RTP timeline without sending silence). */
    fun setMuted(muted: Boolean) {
        val h = handle
        if (h != 0L) SignalV2Bridge.nativeSetMuted(h, muted)
    }

    override fun pushCapture(pcm: FloatArray, n: Int): Int {
        if (n < 0 || n > pcm.size) {
            throw IndexOutOfBoundsException("n=$n out of bounds for pcm.size=${pcm.size}")
        }
        val h = handle
        return if (h != 0L) SignalV2Bridge.nativePushCapture(h, pcm, n) else 0
    }

    override fun pullRender(out: FloatArray, n: Int): Int {
        if (n < 0 || n > out.size) {
            throw IndexOutOfBoundsException("n=$n out of bounds for out.size=${out.size}")
        }
        val h = handle
        if (h == 0L) {
            out.fill(0f, 0, n)
            return 0
        }
        return SignalV2Bridge.nativePullRender(h, out, n)
    }

    /** Send one raw RTP packet on Flow 0 (QUIC datagram or TCP/WSS tunnel). */
    fun sendRtp(pkt: ByteArray): Boolean {
        val h = handle
        return h != 0L && SignalV2Bridge.nativeSendRtp(h, pkt)
    }

    /** Send one raw RTCP packet on Flow 1 (QUIC datagram or TCP/WSS tunnel). */
    fun sendRtcp(pkt: ByteArray): Boolean {
        val h = handle
        return h != 0L && SignalV2Bridge.nativeSendRtcp(h, pkt)
    }

    /** Resolve an inbound RTP/RTX SSRC and payload type to a typed [TrackRoute], or null. */
    fun resolveSsrc(ssrc: Int, payloadType: Int = 111): TrackRoute? {
        val h = handle
        if (h == 0L || payloadType !in 0..127) return null
        val raw = SignalV2Bridge.nativeResolveSsrcMediaJson(h, ssrc, payloadType) ?: return null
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
        val raw = if (h != 0L) SignalV2Bridge.nativeSnapshotJson(h) ?: "{}" else "{}"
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
     * Idempotent; terminal [SignalV2Event.Closed] continues draining to [listener].
     */
    fun leave() {
        if (!closing.compareAndSet(false, true)) return
        closeDeadlineNs = System.nanoTime() + CLOSE_WAIT_NS
        activeMediaCapable = false
        try {
            val h = handle
            if (h != 0L) SignalV2Bridge.nativeLeave(h)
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
                val hasPending = !isMain && synchronized(pendingEvents) { pendingEvents.isNotEmpty() }
                if (hasPending) {
                    // Fence further native/poll enqueues via handle == 0L while preserving
                    // already-queued events (including terminal StateChanged/Closed) until the
                    // main handler finishes draining them and invalidates lifecycleGen.
                    drainGen = lifecycleGen.get()
                } else {
                    lifecycleGen.incrementAndGet()
                    synchronized(pendingEvents) { pendingEvents.clear() }
                }
                cur
            }
            if (drainGen != 0L) {
                main.post { finishClosedDrain(drainGen) }
            }
            if (h != 0L) SignalV2Bridge.nativeDestroy(h)
            if (interrupted) Thread.currentThread().interrupt()
        }
    }

    companion object {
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
