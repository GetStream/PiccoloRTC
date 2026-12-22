package io.quicaudio

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.media.AudioAttributes
import android.media.AudioDeviceCallback
import android.media.AudioDeviceInfo
import android.media.AudioFormat
import android.media.AudioManager
import android.media.AudioRecord
import android.media.AudioTrack
import android.media.MediaRecorder
import android.media.audiofx.AcousticEchoCanceler
import android.media.audiofx.AutomaticGainControl
import android.media.audiofx.NoiseSuppressor
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.os.Process

/**
 * Optional device audio for [SignalV2Client] (or any [AudioIO]): AudioRecord with the
 * VOICE_COMMUNICATION source (the platform's echo cancellation and noise suppression,
 * also enabled explicitly where the device offers them) and AudioTrack with voice
 * communication attributes, both 48 kHz mono float in 10 ms blocks, the audio mode set to
 * MODE_IN_COMMUNICATION while running. Without the RECORD_AUDIO permission (or a
 * microphone) it feeds silence at the playout cadence, so the call runs receive-only.
 * Apps with their own audio pipeline leave this class out and call [AudioIO] directly.
 *
 * Use from the main thread. [onEvent] (main thread): "route" {route}, "started"
 * {aec, ns, agc, capture}, "stopped", "error" {error}.
 */
class DeviceAudio @JvmOverloads constructor(
    context: Context,
    private val io: AudioIO,
    private val voiceProcessing: Boolean = true,
) {
    private val ctx = context.applicationContext
    private val am = ctx.getSystemService(Context.AUDIO_SERVICE) as AudioManager
    private val main = Handler(Looper.getMainLooper())

    @Volatile var tap: AudioTap? = null
    /** Capture sends silence; the tap is not called for the microphone. */
    @Volatile var inputMuted = false
    var onEvent: ((String, Map<String, Any?>) -> Unit)? = null
    val levels = AudioLevels()

    /** Loudspeaker instead of the earpiece when no headset or Bluetooth device is connected. */
    var speakerOn = true
        set(v) {
            field = v
            if (running) applyRoute()
        }

    @Volatile var running = false
        private set
    var captureAvailable = false
        private set
    var aecActive = false
        private set
    var nsActive = false
        private set
    var agcActive = false
        private set
    @Volatile var captureCallbacks = 0L
        private set
    @Volatile var renderCallbacks = 0L
        private set

    private var record: AudioRecord? = null
    private var track: AudioTrack? = null
    private var effects = mutableListOf<android.media.audiofx.AudioEffect>()
    private var captureThread: Thread? = null
    private var renderThread: Thread? = null
    private var previousMode = AudioManager.MODE_NORMAL
    private val deviceCallback = object : AudioDeviceCallback() {
        override fun onAudioDevicesAdded(added: Array<out AudioDeviceInfo>) = routeChanged()
        override fun onAudioDevicesRemoved(removed: Array<out AudioDeviceInfo>) = routeChanged()
    }

    companion object {
        const val RATE = 48_000
        const val BLOCK = 480

        @JvmStatic
        fun recordPermissionGranted(context: Context): Boolean =
            context.checkSelfPermission(Manifest.permission.RECORD_AUDIO) == PackageManager.PERMISSION_GRANTED
    }

    /** Starts capture and playout. Returns false (and reports "error") if playout fails. */
    fun start(): Boolean {
        if (running) return true
        previousMode = am.mode
        am.mode = AudioManager.MODE_IN_COMMUNICATION
        val t = try {
            buildTrack()
        } catch (e: Exception) {
            am.mode = previousMode
            emit("error", mapOf("error" to "playout: ${e.message}"))
            return false
        }
        track = t
        record = if (recordPermissionGranted(ctx)) {
            try {
                buildRecord()
            } catch (e: Exception) {
                emit("error", mapOf("error" to "capture: ${e.message}"))
                null
            }
        } else null
        captureAvailable = record != null
        record?.let { enableEffects(it.audioSessionId) }
        running = true
        am.registerAudioDeviceCallback(deviceCallback, main)
        applyRoute()
        t.play()
        record?.startRecording()
        renderThread = Thread(::renderLoop, "qa-render").apply { start() }
        record?.let { r -> captureThread = Thread({ captureLoop(r) }, "qa-capture").apply { start() } }
        emit("started", mapOf("capture" to captureAvailable, "aec" to aecActive, "ns" to nsActive, "agc" to agcActive))
        return true
    }

    fun stop() {
        if (!running) return
        running = false
        // Stopping first unblocks a read() or write() the audio threads are stuck in (a
        // stalled Bluetooth route, say); release only once they are out of it.
        runCatching { record?.stop() }
        runCatching { track?.pause(); track?.flush(); track?.stop() }
        captureThread?.join(1000)
        renderThread?.join(1000)
        val stuck = captureThread?.isAlive == true || renderThread?.isAlive == true
        captureThread = null
        renderThread = null
        am.unregisterAudioDeviceCallback(deviceCallback)
        effects.forEach { it.release() }
        effects.clear()
        if (!stuck) {
            record?.release()
            track?.release()
        } // else: left to the garbage collector rather than freed under a running read/write
        record = null
        track = null
        if (Build.VERSION.SDK_INT >= 31) am.clearCommunicationDevice() else @Suppress("DEPRECATION") { am.isSpeakerphoneOn = false }
        am.mode = previousMode
        emit("stopped", emptyMap())
    }

    /** Current route, e.g. "BUILTIN_MIC -> BUILTIN_SPEAKER". */
    val routeDescription: String
        get() {
            val input = record?.routedDevice?.let { typeName(it.type) } ?: if (captureAvailable) "?" else "none"
            val output = track?.routedDevice?.let { typeName(it.type) }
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
            .setPerformanceMode(AudioTrack.PERFORMANCE_MODE_LOW_LATENCY)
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

    private fun enableEffects(session: Int) {
        if (!voiceProcessing) return
        if (AcousticEchoCanceler.isAvailable()) {
            AcousticEchoCanceler.create(session)?.let { it.enabled = true; aecActive = it.enabled; effects += it }
        }
        if (NoiseSuppressor.isAvailable()) {
            NoiseSuppressor.create(session)?.let { it.enabled = true; nsActive = it.enabled; effects += it }
        }
        if (AutomaticGainControl.isAvailable()) {
            AutomaticGainControl.create(session)?.let { it.enabled = true; agcActive = it.enabled; effects += it }
        }
    }

    private fun captureLoop(r: AudioRecord) {
        Process.setThreadPriority(Process.THREAD_PRIORITY_URGENT_AUDIO)
        val buf = FloatArray(BLOCK)
        while (running) {
            val n = r.read(buf, 0, BLOCK, AudioRecord.READ_BLOCKING)
            if (n <= 0) {
                if (n < 0) Thread.sleep(10)
                continue
            }
            captureCallbacks++
            if (inputMuted) {
                buf.fill(0f, 0, n)
            } else {
                tap?.process(false, buf, n)
            }
            levels.mic(buf, n)
            io.pushCapture(buf, n)
        }
    }

    private fun renderLoop() {
        Process.setThreadPriority(Process.THREAD_PRIORITY_URGENT_AUDIO)
        val out = FloatArray(BLOCK)
        val silence = FloatArray(BLOCK)
        val t = track ?: return
        while (running) {
            // No microphone: keep the engine's capture cadence with silence.
            if (!captureAvailable) io.pushCapture(silence, BLOCK)
            io.pullRender(out, BLOCK)
            tap?.process(true, out, BLOCK)
            levels.out(out, BLOCK)
            renderCallbacks++
            if (t.write(out, 0, BLOCK, AudioTrack.WRITE_BLOCKING) < 0) Thread.sleep(10)
        }
    }

    private fun routeChanged() {
        if (!running) return
        applyRoute()
        emit("route", mapOf("route" to routeDescription))
    }

    private fun applyRoute() {
        val external = setOf(
            AudioDeviceInfo.TYPE_WIRED_HEADSET, AudioDeviceInfo.TYPE_WIRED_HEADPHONES,
            AudioDeviceInfo.TYPE_BLUETOOTH_SCO, AudioDeviceInfo.TYPE_USB_HEADSET,
            AudioDeviceInfo.TYPE_BLE_HEADSET,
        )
        if (Build.VERSION.SDK_INT >= 31) {
            val devices = am.availableCommunicationDevices
            val headset = devices.firstOrNull { it.type in external }
            val target = headset
                ?: devices.firstOrNull {
                    it.type == if (speakerOn) AudioDeviceInfo.TYPE_BUILTIN_SPEAKER else AudioDeviceInfo.TYPE_BUILTIN_EARPIECE
                }
            if (target != null) am.setCommunicationDevice(target) else am.clearCommunicationDevice()
        } else {
            val headset = am.getDevices(AudioManager.GET_DEVICES_OUTPUTS).any { it.type in external }
            @Suppress("DEPRECATION")
            am.isSpeakerphoneOn = speakerOn && !headset
        }
    }

    private fun emit(name: String, info: Map<String, Any?>) {
        val cb = onEvent ?: return
        if (Looper.myLooper() == Looper.getMainLooper()) cb(name, info) else main.post { cb(name, info) }
    }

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
