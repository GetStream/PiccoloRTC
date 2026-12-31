package io.getstream.piccolo

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.media.AudioAttributes
import android.media.AudioDeviceCallback
import android.media.AudioDeviceInfo
import android.media.AudioFocusRequest
import android.media.AudioFormat
import android.media.AudioManager
import android.media.AudioRecord
import android.media.AudioRouting
import android.media.AudioTrack
import android.media.MediaRecorder
import android.media.audiofx.AcousticEchoCanceler
import android.media.audiofx.AutomaticGainControl
import android.media.audiofx.NoiseSuppressor
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.os.Process
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/** Active audio output route reported by [DeviceAudio] or [PiccoloAudioDriver]. */
enum class AudioRoute {
    SPEAKER,
    EARPIECE,
    BLUETOOTH,
    WIRED,
    UNKNOWN,
}

/** Direction of an [AudioDevice]. */
enum class AudioDeviceKind {
    INPUT,
    OUTPUT,
}

/** Host audio input or output device descriptor exposed by [DeviceAudio] and [PiccoloAudioController]. */
data class AudioDevice(
    val id: String,
    val name: String,
    val kind: AudioDeviceKind,
    val route: AudioRoute,
)

/**
 * Optional device audio for [PiccoloClient] (or any [AudioIO]): AudioRecord with the
 * VOICE_COMMUNICATION source (the platform's echo cancellation and noise suppression,
 * also enabled explicitly where the device offers them) and AudioTrack with voice
 * communication attributes, both 48 kHz mono float in 10 ms blocks, the audio mode set to
 * MODE_IN_COMMUNICATION while running. Without the RECORD_AUDIO permission (or a
 * microphone) it feeds silence at the playout cadence, so the call runs receive-only.
 * Apps with their own audio pipeline leave this class out and call [AudioIO] directly.
 *
 * When [manageAudioFocus] is false, audio focus requests, [AudioManager.mode] changes,
 * and communication device routing are skipped so Telecom or a custom audio manager
 * remains in control.
 *
 * Use from the main thread. [onEvent] (main thread): "route" {route}, "started"
 * {aec, ns, agc, capture}, "stopped", "error" {error}.
 */
class DeviceAudio @JvmOverloads constructor(
    context: Context,
    private val io: AudioIO,
    private val voiceProcessing: Boolean = true,
    private val manageAudioFocus: Boolean = true,
) {
    private val ctx = context.applicationContext
    private val am = ctx.getSystemService(Context.AUDIO_SERVICE) as AudioManager
    private val main = Handler(Looper.getMainLooper())

    @Volatile var tap: AudioTap? = null
    /** Capture sends silence; the tap is not called for the microphone. */
    @Volatile var inputMuted = false
    /** Playout writes silence without interrupting jitter buffering or QST1 stats. */
    @Volatile var outputMuted = false
    @Volatile private var _echoCancellation: Boolean = voiceProcessing
    /** Enables or disables the platform hardware [AcousticEchoCanceler] when supported. */
    var echoCancellation: Boolean
        get() = _echoCancellation
        set(v) {
            _echoCancellation = v
            val run = currentRun ?: return
            synchronized(run.mediaLock) {
                if (!running || currentRun !== run) return
                val aec = run.aec
                if (aec != null) {
                    aecActive = runCatching {
                        aec.enabled = v
                        aec.enabled
                    }.getOrDefault(false)
                } else {
                    aecActive = false
                }
                if (voiceProcessing && run.captureAvailable) {
                    if (v && !aecActive) {
                        io.setSoftwareAec(true, SOFTWARE_AEC_DELAY_MS)
                        softwareAecActive = true
                    } else {
                        io.setSoftwareAec(false)
                        softwareAecActive = false
                    }
                }
            }
        }
    var onEvent: ((String, Map<String, Any?>) -> Unit)? = null
    val levels = AudioLevels()

    @Volatile private var _preferredRoute: AudioRoute = AudioRoute.SPEAKER
    @Volatile private var explicitRoute = false
    @Volatile private var focusLost = false

    /** Preferred output route when no explicit output device ID or headset overrides it. */
    var preferredRoute: AudioRoute
        get() = _preferredRoute
        set(v) {
            _preferredRoute = v
            explicitRoute = true
            preferredOutputDeviceId = null
            if (running) {
                applyRoute()
                emit("route", mapOf("route" to routeDescription))
            }
        }

    internal fun setDefaultRoute(v: AudioRoute) {
        _preferredRoute = v
        explicitRoute = false
    }

    /** Explicit input device ID selected via [setInputDevice], or null for platform default. */
    @Volatile var preferredInputDeviceId: String? = null
        private set

    /** Explicit output device ID selected via [setOutputDevice], or null for automatic routing. */
    @Volatile var preferredOutputDeviceId: String? = null
        private set

    /** Available audio input devices reported by [AudioManager]. */
    val inputDevices: List<AudioDevice>
        get() = am.getDevices(AudioManager.GET_DEVICES_INPUTS).map { dev ->
            AudioDevice(
                id = dev.id.toString(),
                name = dev.productName.toString().ifEmpty { typeName(dev.type) },
                kind = AudioDeviceKind.INPUT,
                route = routeForType(dev.type),
            )
        }

    /** Available audio output devices reported by [AudioManager]. */
    val outputDevices: List<AudioDevice>
        get() {
            val raw = if (Build.VERSION.SDK_INT >= 31) {
                am.availableCommunicationDevices
            } else {
                am.getDevices(AudioManager.GET_DEVICES_OUTPUTS).toList()
            }
            return raw.map { dev ->
                AudioDevice(
                    id = dev.id.toString(),
                    name = dev.productName.toString().ifEmpty { typeName(dev.type) },
                    kind = AudioDeviceKind.OUTPUT,
                    route = routeForType(dev.type),
                )
            }
        }

    /** Selects a specific input device by [AudioDevice.id], or null to restore default routing. */
    fun setInputDevice(id: String?) {
        preferredInputDeviceId = id
        applyInputDevice(currentRun?.record)
    }

    /** Selects a specific output device by [AudioDevice.id], or null to restore automatic default. */
    fun setOutputDevice(id: String?) {
        preferredOutputDeviceId = id
        if (id == null) explicitRoute = false
        if (running) {
            applyRoute()
            emit("route", mapOf("route" to routeDescription))
        }
    }

    @Volatile var running = false
        private set
    var captureAvailable = false
        private set
    var aecActive = false
        private set
    @Volatile var softwareAecActive = false
        private set
    var nsActive = false
        private set
    var agcActive = false
        private set
    @Volatile var captureCallbacks = 0L
        private set
    @Volatile var renderCallbacks = 0L
        private set

    private class RunState(
        val token: AtomicBoolean = AtomicBoolean(true),
        val activeWorkers: AtomicInteger = AtomicInteger(0),
        val tornDown: AtomicBoolean = AtomicBoolean(false),
        val released: AtomicBoolean = AtomicBoolean(false),
        val mediaLock: Any = Any(),
        @Volatile var record: AudioRecord? = null,
        @Volatile var track: AudioTrack? = null,
        @Volatile var aec: AcousticEchoCanceler? = null,
        val effects: MutableList<android.media.audiofx.AudioEffect> = mutableListOf(),
        var captureThread: Thread? = null,
        var renderThread: Thread? = null,
        var captureAvailable: Boolean = false,
        var callbackRegistered: Boolean = false,
        var routingListener: AudioRouting.OnRoutingChangedListener? = null,
    ) {
        fun hasLiveWorkers(): Boolean =
            captureThread?.isAlive == true || renderThread?.isAlive == true

        fun releaseMedia() {
            synchronized(mediaLock) {
                if (!released.compareAndSet(false, true)) return
                effects.forEach { runCatching { it.release() } }
                effects.clear()
                aec = null
                runCatching { record?.release() }
                runCatching { track?.release() }
                record = null
                track = null
            }
        }
    }

    private enum class StartResult {
        STARTED,
        BUSY_RETIRED,
        STOPPED,
        FAILED,
    }

    private val lifecycleLock = Any()
    private val knownExternalOutputIds = HashSet<Int>()
    private var stopEpoch: Long = 0
    private var deadObjectRestarts = 0
    @Volatile private var currentRun: RunState? = null
    @Volatile private var startingRun: RunState? = null
    private var btScoStarted = false
    private val retiredRuns = mutableListOf<RunState>()
    private var previousMode = AudioManager.MODE_NORMAL
    @Volatile private var focusRequest: AudioFocusRequest? = null
    private val deviceCallback = object : AudioDeviceCallback() {
        override fun onAudioDevicesAdded(addedDevices: Array<out AudioDeviceInfo>) {
            val hasNewExternal = synchronized(knownExternalOutputIds) {
                var added = false
                for (dev in addedDevices) {
                    if (dev.isSink && dev.type in EXTERNAL_DEVICE_TYPES && knownExternalOutputIds.add(dev.id)) {
                        added = true
                    }
                }
                added
            }
            if (!hasNewExternal) return
            if (preferredOutputDeviceId == null) explicitRoute = false
            routeChanged()
        }

        override fun onAudioDevicesRemoved(removedDevices: Array<out AudioDeviceInfo>) {
            val hasRemovedSink = removedDevices.any { it.isSink }
            synchronized(knownExternalOutputIds) {
                for (dev in removedDevices) {
                    if (dev.isSink) {
                        knownExternalOutputIds.remove(dev.id)
                    }
                }
            }
            if (!hasRemovedSink) return
            val selectedId = preferredOutputDeviceId
            if (selectedId != null) {
                val stillPresent = if (Build.VERSION.SDK_INT >= 31) {
                    am.availableCommunicationDevices.any { it.id.toString() == selectedId }
                } else {
                    am.getDevices(AudioManager.GET_DEVICES_OUTPUTS).any { it.id.toString() == selectedId }
                }
                if (!stillPresent) {
                    preferredOutputDeviceId = null
                    explicitRoute = false
                }
            }
            routeChanged()
        }
    }

    companion object {
        const val SOFTWARE_AEC_DELAY_MS = 40
        const val RATE = 48_000
        const val BLOCK = 480
        private const val MAX_DEAD_OBJECT_RESTARTS = 2
        @Suppress("InlinedApi")
        private val EXTERNAL_DEVICE_TYPES = setOf(
            AudioDeviceInfo.TYPE_WIRED_HEADSET, AudioDeviceInfo.TYPE_WIRED_HEADPHONES,
            AudioDeviceInfo.TYPE_BLUETOOTH_SCO, AudioDeviceInfo.TYPE_USB_HEADSET,
            AudioDeviceInfo.TYPE_BLE_HEADSET,
        )

        @JvmStatic
        fun recordPermissionGranted(context: Context): Boolean =
            context.checkSelfPermission(Manifest.permission.RECORD_AUDIO) == PackageManager.PERMISSION_GRANTED
    }

    /** Starts capture and playout. Returns false (and reports "error") if playout or startup fails. */
    fun start(): Boolean {
        val expectedEpoch = synchronized(lifecycleLock) {
            if (running || startingRun != null) return true
            deadObjectRestarts = 0
            stopEpoch
        }
        return startInternal(allowCapture = true, expectedEpoch = expectedEpoch) == StartResult.STARTED
    }

    private fun startInternal(allowCapture: Boolean, expectedEpoch: Long): StartResult {
        val run: RunState
        var workersStillExiting = false
        synchronized(lifecycleLock) {
            if (stopEpoch != expectedEpoch) return StartResult.STOPPED
            if (running || startingRun != null) return StartResult.STARTED
            retiredRuns.removeAll { r ->
                val done = !r.hasLiveWorkers()
                if (done) r.releaseMedia()
                done
            }
            if (retiredRuns.isNotEmpty()) {
                workersStillExiting = true
                run = RunState()
            } else {
                focusLost = false
                previousMode = am.mode
                run = RunState()
                startingRun = run
            }
        }
        if (workersStillExiting) {
            emit("error", mapOf("error" to "previous audio worker still exiting"))
            return StartResult.BUSY_RETIRED
        }
        try {
            if (manageAudioFocus) {
                requestFocus()
                am.mode = AudioManager.MODE_IN_COMMUNICATION
            }
            val t = buildTrack()
            run.track = t
            val r = if (allowCapture && recordPermissionGranted(ctx)) {
                try {
                    buildRecord()
                } catch (e: Exception) {
                    emit("error", mapOf("error" to "capture: ${e.message}"))
                    null
                }
            } else null
            run.record = r
            synchronized(lifecycleLock) {
                if (!run.token.get() || stopEpoch != expectedEpoch) {
                    teardownRunLocked(run)
                    return StartResult.STOPPED
                }
                run.captureAvailable = r != null
                captureAvailable = run.captureAvailable
                r?.let {
                    applyInputDevice(it)
                    enableEffects(it.audioSessionId, run)
                }
                synchronized(knownExternalOutputIds) {
                    knownExternalOutputIds.clear()
                    am.getDevices(AudioManager.GET_DEVICES_OUTPUTS)
                        .filter { it.type in EXTERNAL_DEVICE_TYPES }
                        .mapTo(knownExternalOutputIds) { it.id }
                    if (Build.VERSION.SDK_INT >= 31) {
                        am.availableCommunicationDevices
                            .filter { it.type in EXTERNAL_DEVICE_TYPES }
                            .mapTo(knownExternalOutputIds) { it.id }
                    }
                }
                am.registerAudioDeviceCallback(deviceCallback, main)
                run.callbackRegistered = true
                val routingListener = AudioRouting.OnRoutingChangedListener {
                    if (!running || currentRun !== run) return@OnRoutingChangedListener
                    emit("route", mapOf("route" to routeDescription))
                }
                t.addOnRoutingChangedListener(routingListener, main)
                run.routingListener = routingListener
                applyRoute()
                t.play()
                r?.startRecording()
                currentRun = run
                running = true
                run.activeWorkers.incrementAndGet()
                run.renderThread = Thread({ renderLoop(run, t) }, "piccolo-render").apply { start() }
                if (r != null) {
                    run.activeWorkers.incrementAndGet()
                    run.captureThread = Thread({ captureLoop(run, r) }, "piccolo-capture").apply { start() }
                }
            }
            emit("started", mapOf("capture" to captureAvailable, "aec" to aecActive, "software_aec" to softwareAecActive, "ns" to nsActive, "agc" to agcActive))
            return StartResult.STARTED
        } catch (e: Exception) {
            val stopped = synchronized(lifecycleLock) {
                val raced = !run.token.get() || stopEpoch != expectedEpoch
                teardownRunLocked(run)
                raced
            }
            if (stopped) return StartResult.STOPPED
            emit("error", mapOf("error" to "start: ${e.message}"))
            return StartResult.FAILED
        } finally {
            synchronized(lifecycleLock) {
                if (startingRun === run) startingRun = null
            }
        }
    }

    fun stop() {
        val run: RunState?
        synchronized(lifecycleLock) {
            stopEpoch++
            deadObjectRestarts = 0
            run = currentRun
            if (run == null) {
                startingRun?.token?.set(false)
                startingRun = null
                return
            }
            teardownRunLocked(run)
        }
        emit("stopped", emptyMap())
    }

    private fun teardownRunLocked(run: RunState) {
        val ownsSharedState =
            currentRun === run || startingRun === run || (currentRun == null && startingRun == null)
        if (currentRun === run) {
            running = false
            currentRun = null
        }
        if (startingRun === run) {
            startingRun = null
        }
        run.token.set(false)
        run.routingListener?.let { listener ->
            runCatching { run.track?.removeOnRoutingChangedListener(listener) }
            run.routingListener = null
        }
        if (!run.tornDown.compareAndSet(false, true)) return
        // Stopping first unblocks a read() or write() the audio threads are stuck in (a
        // stalled Bluetooth route, say); release only once they are out of it.
        runCatching { run.record?.stop() }
        runCatching { run.track?.pause(); run.track?.flush(); run.track?.stop() }
        var interrupted = false
        try {
            run.captureThread?.join(1000)
        } catch (_: InterruptedException) {
            interrupted = true
        }
        if (!interrupted) {
            try {
                run.renderThread?.join(1000)
            } catch (_: InterruptedException) {
                interrupted = true
            }
        }
        if (run.callbackRegistered) {
            runCatching { am.unregisterAudioDeviceCallback(deviceCallback) }
            run.callbackRegistered = false
        }
        val workersAlive = run.hasLiveWorkers()
        if (!workersAlive && run.activeWorkers.get() == 0) {
            run.releaseMedia()
        } else {
            retiredRuns += run
        }
        if (ownsSharedState) {
            synchronized(knownExternalOutputIds) {
                knownExternalOutputIds.clear()
            }
            synchronized(run.mediaLock) {
                aecActive = false
                softwareAecActive = false
                io.setSoftwareAec(false)
                nsActive = false
                agcActive = false
            }
            captureAvailable = false
            focusLost = false
            if (!workersAlive) {
                levels.reset()
            }
            if (manageAudioFocus) {
                abandonFocus()
                runCatching {
                    if (Build.VERSION.SDK_INT >= 31) {
                        am.clearCommunicationDevice()
                    } else {
                        @Suppress("DEPRECATION")
                        if (btScoStarted) {
                            am.isBluetoothScoOn = false
                            runCatching { am.stopBluetoothSco() }
                            btScoStarted = false
                        }
                        @Suppress("DEPRECATION")
                        am.isSpeakerphoneOn = false
                    }
                }
                runCatching { am.mode = previousMode }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt()
        }
    }

    /** Current audio route mapped to [AudioRoute]. */
    val route: AudioRoute
        get() {
            val run = currentRun
            val dev = run?.track?.routedDevice
                ?: if (Build.VERSION.SDK_INT >= 31) am.communicationDevice else null
            return dev?.let { routeForType(it.type) } ?: preferredRoute
        }

    /** Current route, e.g. "BUILTIN_MIC -> BUILTIN_SPEAKER". */
    val routeDescription: String
        get() {
            val run = currentRun
            val input = run?.record?.routedDevice?.let { typeName(it.type) } ?: if (captureAvailable) "?" else "none"
            val output = run?.track?.routedDevice?.let { typeName(it.type) }
                ?: (if (Build.VERSION.SDK_INT >= 31) am.communicationDevice?.let { typeName(it.type) } else null)
                ?: "?"
            return "$input -> $output"
        }

    private fun buildTrack(): AudioTrack {
        val fmt = AudioFormat.Builder()
            .setEncoding(AudioFormat.ENCODING_PCM_FLOAT)
            .setSampleRate(RATE)
            .setChannelMask(AudioFormat.CHANNEL_OUT_MONO)
            .build()
        val min = AudioTrack.getMinBufferSize(RATE, AudioFormat.CHANNEL_OUT_MONO, AudioFormat.ENCODING_PCM_FLOAT)
        return AudioTrack.Builder()
            .setAudioAttributes(
                AudioAttributes.Builder()
                    .setUsage(AudioAttributes.USAGE_VOICE_COMMUNICATION)
                    .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
                    .build(),
            )
            .setAudioFormat(fmt)
            .setBufferSizeInBytes(maxOf(min, 4 * BLOCK * 4))
            .setTransferMode(AudioTrack.MODE_STREAM)
            .apply {
                if (Build.VERSION.SDK_INT >= 26) {
                    setPerformanceMode(AudioTrack.PERFORMANCE_MODE_LOW_LATENCY)
                }
            }
            .build()
            .also { check(it.state == AudioTrack.STATE_INITIALIZED) { "AudioTrack not initialized" } }
    }

    @Suppress("MissingPermission") // checked by the caller
    private fun buildRecord(): AudioRecord {
        val min = AudioRecord.getMinBufferSize(RATE, AudioFormat.CHANNEL_IN_MONO, AudioFormat.ENCODING_PCM_FLOAT)
        val r = AudioRecord.Builder()
            .setAudioSource(if (voiceProcessing) MediaRecorder.AudioSource.VOICE_COMMUNICATION else MediaRecorder.AudioSource.MIC)
            .setAudioFormat(
                AudioFormat.Builder()
                    .setEncoding(AudioFormat.ENCODING_PCM_FLOAT)
                    .setSampleRate(RATE)
                    .setChannelMask(AudioFormat.CHANNEL_IN_MONO)
                    .build(),
            )
            .setBufferSizeInBytes(maxOf(min, 8 * BLOCK * 4))
            .build()
        if (r.state != AudioRecord.STATE_INITIALIZED) {
            r.release()
            throw IllegalStateException("AudioRecord not initialized")
        }
        return r
    }

    private fun enableEffects(session: Int, run: RunState) {
        if (!voiceProcessing) return
        if (AcousticEchoCanceler.isAvailable()) {
            AcousticEchoCanceler.create(session)?.let {
                run.effects += it
                run.aec = it
                it.enabled = _echoCancellation
                aecActive = it.enabled
            }
        }
        if (_echoCancellation && !aecActive) {
            io.setSoftwareAec(true, SOFTWARE_AEC_DELAY_MS)
            softwareAecActive = true
        } else {
            io.setSoftwareAec(false)
            softwareAecActive = false
        }
        if (NoiseSuppressor.isAvailable()) {
            NoiseSuppressor.create(session)?.let {
                run.effects += it
                it.enabled = true
                nsActive = it.enabled
            }
        }
        if (AutomaticGainControl.isAvailable()) {
            AutomaticGainControl.create(session)?.let {
                run.effects += it
                it.enabled = true
                agcActive = it.enabled
            }
        }
    }

    private fun handleDeadObject(run: RunState, message: String, isCapture: Boolean) {
        if (!run.token.compareAndSet(true, false)) return
        main.post {
            val expectedEpoch = synchronized(lifecycleLock) {
                if (currentRun !== run) return@post
                stopEpoch
            }
            emit("error", mapOf("error" to message))
            val shouldRestart = synchronized(lifecycleLock) {
                if (currentRun !== run || stopEpoch != expectedEpoch) return@post
                val restart = if (deadObjectRestarts < MAX_DEAD_OBJECT_RESTARTS) {
                    deadObjectRestarts++
                    true
                } else {
                    false
                }
                teardownRunLocked(run)
                restart
            }
            if (shouldRestart) {
                when (startInternal(allowCapture = true, expectedEpoch = expectedEpoch)) {
                    StartResult.STARTED, StartResult.STOPPED -> return@post
                    StartResult.BUSY_RETIRED -> {
                        val stopped = synchronized(lifecycleLock) {
                            val raced = stopEpoch != expectedEpoch
                            if (!raced) deadObjectRestarts = 0
                            raced
                        }
                        if (!stopped) emit("stopped", emptyMap())
                        return@post
                    }
                    StartResult.FAILED -> Unit
                }
            }
            if (isCapture) {
                when (startInternal(allowCapture = false, expectedEpoch = expectedEpoch)) {
                    StartResult.STARTED, StartResult.STOPPED -> return@post
                    StartResult.BUSY_RETIRED, StartResult.FAILED -> Unit
                }
            }
            val stopped = synchronized(lifecycleLock) {
                val raced = stopEpoch != expectedEpoch
                if (!raced) deadObjectRestarts = 0
                raced
            }
            if (!stopped) {
                emit("stopped", emptyMap())
            }
        }
    }

    private fun finishWorker(run: RunState) {
        if (run.activeWorkers.decrementAndGet() == 0 && run.tornDown.get()) {
            run.releaseMedia()
        }
    }

    private fun captureLoop(run: RunState, r: AudioRecord) {
        try {
            Process.setThreadPriority(Process.THREAD_PRIORITY_URGENT_AUDIO)
            val buf = FloatArray(BLOCK)
            val directClient = io as? PiccoloClient
            val directBuf = directClient?.let {
                ByteBuffer.allocateDirect(BLOCK * 4).order(ByteOrder.nativeOrder())
            }
            val directFloats = directBuf?.asFloatBuffer()
            while (run.token.get()) {
                val n = r.read(buf, 0, BLOCK, AudioRecord.READ_BLOCKING)
                if (n <= 0) {
                    if (n == AudioRecord.ERROR_DEAD_OBJECT) {
                        handleDeadObject(run, "capture: ERROR_DEAD_OBJECT", isCapture = true)
                        break
                    }
                    if (n < 0) Thread.sleep(10)
                    continue
                }
                captureCallbacks++
                if (inputMuted || focusLost) {
                    buf.fill(0f, 0, n)
                } else {
                    tap?.process(false, buf, n)
                }
                levels.mic(buf, n)
                if (directClient != null && directBuf != null && directFloats != null) {
                    directFloats.position(0)
                    directFloats.put(buf, 0, n)
                    directClient.pushCaptureDirect(directBuf, n)
                } else {
                    io.pushCapture(buf, n)
                }
            }
        } finally {
            finishWorker(run)
        }
    }

    private fun renderLoop(run: RunState, t: AudioTrack) {
        try {
            Process.setThreadPriority(Process.THREAD_PRIORITY_URGENT_AUDIO)
            val out = FloatArray(BLOCK)
            val directClient = io as? PiccoloClient
            val directBuf = directClient?.let {
                ByteBuffer.allocateDirect(BLOCK * 4).order(ByteOrder.nativeOrder())
            }
            val directFloats = directBuf?.asFloatBuffer()
            val silence = if (directClient == null) FloatArray(BLOCK) else FloatArray(0)
            val silenceDirect = if (directClient != null && !run.captureAvailable) {
                ByteBuffer.allocateDirect(BLOCK * 4).order(ByteOrder.nativeOrder())
            } else {
                null
            }
            while (run.token.get()) {
                // No microphone: keep the engine's capture cadence with silence.
                if (!run.captureAvailable) {
                    if (directClient != null && silenceDirect != null) {
                        directClient.pushCaptureDirect(silenceDirect, BLOCK)
                    } else {
                        io.pushCapture(silence, BLOCK)
                    }
                }
                if (directClient != null && directBuf != null && directFloats != null) {
                    directClient.pullRenderDirect(directBuf, BLOCK)
                    directFloats.position(0)
                    directFloats.get(out, 0, BLOCK)
                } else {
                    io.pullRender(out, BLOCK)
                }
                tap?.process(true, out, BLOCK)
                levels.out(out, BLOCK)
                renderCallbacks++
                if (outputMuted || focusLost) out.fill(0f, 0, BLOCK)
                var offset = 0
                var remaining = BLOCK
                while (remaining > 0 && run.token.get()) {
                    val w = t.write(out, offset, remaining, AudioTrack.WRITE_BLOCKING)
                    if (w <= 0) {
                        if (w == AudioTrack.ERROR_DEAD_OBJECT) {
                            handleDeadObject(run, "playout: ERROR_DEAD_OBJECT", isCapture = false)
                        } else if (w < 0) {
                            Thread.sleep(10)
                        }
                        break
                    }
                    offset += w
                    remaining -= w
                }
                if (!run.token.get()) break
            }
        } finally {
            finishWorker(run)
        }
    }

    private fun routeChanged() {
        if (!running) return
        applyRoute()
        emit("route", mapOf("route" to routeDescription))
    }

    private fun requestFocus() {
        if (Build.VERSION.SDK_INT >= 26) {
            lateinit var req: AudioFocusRequest
            req = AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN_TRANSIENT_EXCLUSIVE)
                .setAudioAttributes(
                    AudioAttributes.Builder()
                        .setUsage(AudioAttributes.USAGE_VOICE_COMMUNICATION)
                        .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
                        .build(),
                )
                .setOnAudioFocusChangeListener({ focusChange ->
                    if (!running || focusRequest !== req) return@setOnAudioFocusChangeListener
                    when (focusChange) {
                        AudioManager.AUDIOFOCUS_LOSS,
                        AudioManager.AUDIOFOCUS_LOSS_TRANSIENT,
                        -> {
                            focusLost = true
                            emit("focus", mapOf("focus" to "lost"))
                        }
                        AudioManager.AUDIOFOCUS_GAIN -> {
                            focusLost = false
                            if (manageAudioFocus) {
                                am.mode = AudioManager.MODE_IN_COMMUNICATION
                                applyRoute()
                            }
                            emit("focus", mapOf("focus" to "gained"))
                        }
                    }
                }, main)
                .build()
            if (am.requestAudioFocus(req) == AudioManager.AUDIOFOCUS_REQUEST_GRANTED) {
                focusRequest = req
            }
        }
    }

    private fun abandonFocus() {
        if (Build.VERSION.SDK_INT >= 26) {
            focusRequest?.let { req ->
                runCatching { am.abandonAudioFocusRequest(req) }
                focusRequest = null
            }
        }
    }

    private fun applyInputDevice(record: AudioRecord?) {
        val r = record ?: return
        val id = preferredInputDeviceId
        val target = if (id == null) {
            null
        } else {
            am.getDevices(AudioManager.GET_DEVICES_INPUTS).firstOrNull { it.id.toString() == id }
        }
        r.setPreferredDevice(target)
    }

    private fun selectOutputDevice(devices: List<AudioDeviceInfo>): AudioDeviceInfo? {
        preferredOutputDeviceId?.let { id ->
            devices.firstOrNull { it.id.toString() == id }?.let { return it }
        }
        val headset = devices.firstOrNull { it.type in EXTERNAL_DEVICE_TYPES }
        return when (_preferredRoute) {
            AudioRoute.BLUETOOTH ->
                devices.firstOrNull { routeForType(it.type) == AudioRoute.BLUETOOTH } ?: headset
            AudioRoute.WIRED ->
                devices.firstOrNull { routeForType(it.type) == AudioRoute.WIRED } ?: headset
            AudioRoute.EARPIECE ->
                (if (explicitRoute) null else headset)
                    ?: devices.firstOrNull { it.type == AudioDeviceInfo.TYPE_BUILTIN_EARPIECE }
            AudioRoute.SPEAKER, AudioRoute.UNKNOWN ->
                (if (explicitRoute && _preferredRoute == AudioRoute.SPEAKER) null else headset)
                    ?: devices.firstOrNull { it.type == AudioDeviceInfo.TYPE_BUILTIN_SPEAKER }
        }
    }

    private fun applyRoute() {
        if (!manageAudioFocus) return
        if (Build.VERSION.SDK_INT >= 31) {
            val target = selectOutputDevice(am.availableCommunicationDevices)
            if (target != null) {
                val applied = runCatching { am.setCommunicationDevice(target) }.getOrDefault(false)
                if (!applied) runCatching { am.clearCommunicationDevice() }
            } else {
                runCatching { am.clearCommunicationDevice() }
            }
        } else {
            val outputs = am.getDevices(AudioManager.GET_DEVICES_OUTPUTS)
            val selected = preferredOutputDeviceId?.let { id ->
                outputs.firstOrNull { it.id.toString() == id }
            }
            val firstExternal = outputs.firstOrNull { it.type in EXTERNAL_DEVICE_TYPES }
            val hasBtSco = outputs.any { it.type == AudioDeviceInfo.TYPE_BLUETOOTH_SCO }
            val targetRoute = selected?.let { routeForType(it.type) } ?: _preferredRoute
            val isExplicit = selected != null || explicitRoute
            val wantBtSco = hasBtSco && (
                targetRoute == AudioRoute.BLUETOOTH ||
                    (!isExplicit && firstExternal?.type == AudioDeviceInfo.TYPE_BLUETOOTH_SCO)
                )
            @Suppress("DEPRECATION")
            if (wantBtSco) {
                am.isSpeakerphoneOn = false
                if (!btScoStarted) {
                    if (runCatching { am.startBluetoothSco() }.isSuccess) {
                        btScoStarted = true
                    }
                }
                am.isBluetoothScoOn = btScoStarted
            } else {
                if (btScoStarted) {
                    am.isBluetoothScoOn = false
                    runCatching { am.stopBluetoothSco() }
                    btScoStarted = false
                }
                am.isSpeakerphoneOn = (targetRoute == AudioRoute.SPEAKER) && (isExplicit || firstExternal == null)
            }
        }
    }

    @Suppress("InlinedApi")
    private fun routeForType(t: Int): AudioRoute = when (t) {
        AudioDeviceInfo.TYPE_BLUETOOTH_SCO,
        AudioDeviceInfo.TYPE_BLUETOOTH_A2DP,
        AudioDeviceInfo.TYPE_BLE_HEADSET -> AudioRoute.BLUETOOTH
        AudioDeviceInfo.TYPE_WIRED_HEADSET,
        AudioDeviceInfo.TYPE_WIRED_HEADPHONES,
        AudioDeviceInfo.TYPE_USB_HEADSET -> AudioRoute.WIRED
        AudioDeviceInfo.TYPE_BUILTIN_EARPIECE -> AudioRoute.EARPIECE
        AudioDeviceInfo.TYPE_BUILTIN_SPEAKER -> AudioRoute.SPEAKER
        else -> AudioRoute.UNKNOWN
    }

    private fun emit(name: String, info: Map<String, Any?>) {
        val cb = onEvent ?: return
        if (Looper.myLooper() == Looper.getMainLooper()) cb(name, info) else main.post { cb(name, info) }
    }

    @Suppress("InlinedApi")
    private fun typeName(t: Int): String = when (t) {
        AudioDeviceInfo.TYPE_BUILTIN_MIC -> "BUILTIN_MIC"
        AudioDeviceInfo.TYPE_BUILTIN_SPEAKER -> "BUILTIN_SPEAKER"
        AudioDeviceInfo.TYPE_BUILTIN_EARPIECE -> "BUILTIN_EARPIECE"
        AudioDeviceInfo.TYPE_WIRED_HEADSET -> "WIRED_HEADSET"
        AudioDeviceInfo.TYPE_WIRED_HEADPHONES -> "WIRED_HEADPHONES"
        AudioDeviceInfo.TYPE_BLUETOOTH_SCO -> "BLUETOOTH_SCO"
        AudioDeviceInfo.TYPE_BLUETOOTH_A2DP -> "BLUETOOTH_A2DP"
        AudioDeviceInfo.TYPE_BLE_HEADSET -> "BLE_HEADSET"
        AudioDeviceInfo.TYPE_USB_HEADSET -> "USB_HEADSET"
        AudioDeviceInfo.TYPE_TELEPHONY -> "TELEPHONY"
        else -> "TYPE_$t"
    }
}
