package android.media

import android.os.Handler

object AudioFaults {
    var throwOnTrackPlay = false
    var throwOnRecordStart = false
    var throwOnSetCommDevice = false
    var setCommDeviceReturnFalse = false
    var throwIllegalArgOnSetCommDevice = false
    var throwOnStartBluetoothSco = false
    var throwOnStopBluetoothSco = false
    var readReturnOverride: (() -> Int)? = null
    var writeReturnOverride: (() -> Int)? = null
    var onTrackBuild: (() -> Unit)? = null
    var lastTrack: AudioTrack? = null
    var trackCreated = 0
    var trackReleased = 0
    var recordCreated = 0
    var recordReleased = 0
    var callbacksRegistered = 0
    var callbacksUnregistered = 0
    var routingListenersRegistered = 0
    var routingListenersUnregistered = 0
    var activeCommDevices = 0
    var clearCommDeviceCalls = 0
    var focusRequests = 0
    var focusAbandoned = 0
    var lastFocusGain = 0
    var modeWrites = 0
    var preferredInputDeviceId: Int? = null
    var setPreferredDeviceCalls = 0
    var startBluetoothScoCalls = 0
    var stopBluetoothScoCalls = 0

    fun reset() {
        throwOnTrackPlay = false
        throwOnRecordStart = false
        throwOnSetCommDevice = false
        setCommDeviceReturnFalse = false
        throwIllegalArgOnSetCommDevice = false
        throwOnStartBluetoothSco = false
        throwOnStopBluetoothSco = false
        readReturnOverride = null
        writeReturnOverride = null
        onTrackBuild = null
        lastTrack = null
        trackCreated = 0
        trackReleased = 0
        recordCreated = 0
        recordReleased = 0
        callbacksRegistered = 0
        callbacksUnregistered = 0
        routingListenersRegistered = 0
        routingListenersUnregistered = 0
        activeCommDevices = 0
        clearCommDeviceCalls = 0
        focusRequests = 0
        focusAbandoned = 0
        lastFocusGain = 0
        modeWrites = 0
        preferredInputDeviceId = null
        setPreferredDeviceCalls = 0
        startBluetoothScoCalls = 0
        stopBluetoothScoCalls = 0
    }
}

class AudioDeviceInfo(
    val type: Int,
    val id: Int = nextId++,
    val productName: CharSequence = "Device-$type",
    val isSink: Boolean = type != TYPE_BUILTIN_MIC,
) {
    companion object {
        private var nextId = 1
        const val TYPE_BUILTIN_MIC = 15
        const val TYPE_BUILTIN_SPEAKER = 2
        const val TYPE_BUILTIN_EARPIECE = 1
        const val TYPE_WIRED_HEADSET = 3
        const val TYPE_WIRED_HEADPHONES = 4
        const val TYPE_BLUETOOTH_SCO = 7
        const val TYPE_BLUETOOTH_A2DP = 8
        const val TYPE_BLE_HEADSET = 26
        const val TYPE_USB_HEADSET = 22
        const val TYPE_TELEPHONY = 18
    }
}

open class AudioDeviceCallback {
    open fun onAudioDevicesAdded(addedDevices: Array<out AudioDeviceInfo>) {}
    open fun onAudioDevicesRemoved(removedDevices: Array<out AudioDeviceInfo>) {}
}

class AudioFocusRequest private constructor(
    val focusGain: Int,
    val listener: AudioManager.OnAudioFocusChangeListener?,
) {
    class Builder(private val focusGain: Int) {
        private var audioAttributes: AudioAttributes? = null
        private var listener: AudioManager.OnAudioFocusChangeListener? = null
        private var handler: Handler? = null

        fun setAudioAttributes(audioAttributes: AudioAttributes): Builder {
            this.audioAttributes = audioAttributes
            return this
        }

        fun setOnAudioFocusChangeListener(
            listener: AudioManager.OnAudioFocusChangeListener,
            handler: Handler,
        ): Builder {
            this.listener = listener
            this.handler = handler
            return this
        }

        fun build(): AudioFocusRequest = AudioFocusRequest(focusGain, listener)
    }
}

class AudioManager {
    fun interface OnAudioFocusChangeListener {
        fun onAudioFocusChange(focusChange: Int)
    }

    var mode: Int = MODE_NORMAL
        set(value) {
            field = value
            AudioFaults.modeWrites++
        }
    @Deprecated("legacy") var isSpeakerphoneOn: Boolean = false
    @Deprecated("legacy") var isBluetoothScoOn: Boolean = false
    var communicationDevice: AudioDeviceInfo? = null
    var availableCommunicationDevices: List<AudioDeviceInfo> = listOf(
        AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER),
        AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_EARPIECE),
    )
    var inputDevices: Array<AudioDeviceInfo> = emptyArray()
    var outputDevices: Array<AudioDeviceInfo> = emptyArray()

    var lastCallback: AudioDeviceCallback? = null
    var lastFocusListener: OnAudioFocusChangeListener? = null
    var focusRequestRef: AudioFocusRequest? = null

    fun requestAudioFocus(focusRequest: AudioFocusRequest): Int {
        AudioFaults.focusRequests++
        AudioFaults.lastFocusGain = focusRequest.focusGain
        focusRequestRef = focusRequest
        lastFocusListener = focusRequest.listener
        return AUDIOFOCUS_REQUEST_GRANTED
    }

    fun abandonAudioFocusRequest(focusRequest: AudioFocusRequest): Int {
        AudioFaults.focusAbandoned++
        return AUDIOFOCUS_REQUEST_GRANTED
    }

    fun registerAudioDeviceCallback(cb: AudioDeviceCallback, handler: Handler?) {
        lastCallback = cb
        AudioFaults.callbacksRegistered++
    }

    fun unregisterAudioDeviceCallback(cb: AudioDeviceCallback) {
        if (lastCallback === cb) lastCallback = null
        AudioFaults.callbacksUnregistered++
    }

    fun setCommunicationDevice(dev: AudioDeviceInfo): Boolean {
        if (AudioFaults.throwIllegalArgOnSetCommDevice) {
            throw IllegalArgumentException("simulated disconnected communication device")
        }
        if (AudioFaults.throwOnSetCommDevice) {
            throw IllegalStateException("simulated setCommunicationDevice failure")
        }
        if (AudioFaults.setCommDeviceReturnFalse) {
            return false
        }
        communicationDevice = dev
        AudioFaults.activeCommDevices++
        return true
    }

    fun clearCommunicationDevice() {
        communicationDevice = null
        AudioFaults.clearCommDeviceCalls++
    }

    @Deprecated("legacy")
    fun startBluetoothSco() {
        AudioFaults.startBluetoothScoCalls++
        if (AudioFaults.throwOnStartBluetoothSco) {
            throw IllegalStateException("simulated startBluetoothSco failure")
        }
    }

    @Deprecated("legacy")
    fun stopBluetoothSco() {
        AudioFaults.stopBluetoothScoCalls++
        if (AudioFaults.throwOnStopBluetoothSco) {
            throw IllegalStateException("simulated stopBluetoothSco failure")
        }
    }

    fun getDevices(flags: Int): Array<AudioDeviceInfo> = when (flags) {
        GET_DEVICES_INPUTS -> inputDevices
        GET_DEVICES_OUTPUTS -> outputDevices
        else -> emptyArray()
    }

    companion object {
        const val MODE_NORMAL = 0
        const val MODE_IN_COMMUNICATION = 3
        const val GET_DEVICES_INPUTS = 1
        const val GET_DEVICES_OUTPUTS = 2
        const val AUDIOFOCUS_GAIN = 1
        const val AUDIOFOCUS_GAIN_TRANSIENT_EXCLUSIVE = 4
        const val AUDIOFOCUS_LOSS = -1
        const val AUDIOFOCUS_LOSS_TRANSIENT = -2
        const val AUDIOFOCUS_REQUEST_FAILED = 0
        const val AUDIOFOCUS_REQUEST_GRANTED = 1
    }
}

class AudioAttributes private constructor() {
    class Builder {
        fun setUsage(usage: Int): Builder = this
        fun setContentType(contentType: Int): Builder = this
        fun build(): AudioAttributes = AudioAttributes()
    }

    companion object {
        const val USAGE_VOICE_COMMUNICATION = 2
        const val CONTENT_TYPE_SPEECH = 1
    }
}

class AudioFormat private constructor() {
    class Builder {
        fun setEncoding(enc: Int): Builder = this
        fun setSampleRate(rate: Int): Builder = this
        fun setChannelMask(mask: Int): Builder = this
        fun build(): AudioFormat = AudioFormat()
    }

    companion object {
        const val ENCODING_PCM_FLOAT = 4
        const val CHANNEL_OUT_MONO = 4
        const val CHANNEL_IN_MONO = 16
    }
}

object MediaRecorder {
    object AudioSource {
        const val MIC = 1
        const val VOICE_COMMUNICATION = 7
    }
}

interface AudioRouting {
    fun interface OnRoutingChangedListener {
        fun onRoutingChanged(router: AudioRouting)
    }

    fun addOnRoutingChangedListener(listener: OnRoutingChangedListener?, handler: Handler?)
    fun removeOnRoutingChangedListener(listener: OnRoutingChangedListener?)
}

class AudioTrack : AudioRouting {
    var state: Int = STATE_INITIALIZED
    var routedDevice: AudioDeviceInfo? = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER)
    @Volatile var stopped = false
    @Volatile var released = false
    val routingListeners = mutableListOf<AudioRouting.OnRoutingChangedListener>()

    class Builder {
        fun setAudioAttributes(a: AudioAttributes): Builder = this
        fun setAudioFormat(f: AudioFormat): Builder = this
        fun setBufferSizeInBytes(n: Int): Builder = this
        fun setTransferMode(m: Int): Builder = this
        fun setPerformanceMode(m: Int): Builder = this
        fun build(): AudioTrack {
            AudioFaults.trackCreated++
            AudioFaults.onTrackBuild?.invoke()
            return AudioTrack().also { AudioFaults.lastTrack = it }
        }
    }

    override fun addOnRoutingChangedListener(listener: AudioRouting.OnRoutingChangedListener?, handler: Handler?) {
        if (listener == null) return
        synchronized(routingListeners) {
            routingListeners += listener
        }
        AudioFaults.routingListenersRegistered++
    }

    override fun removeOnRoutingChangedListener(listener: AudioRouting.OnRoutingChangedListener?) {
        if (listener == null) return
        val removed = synchronized(routingListeners) {
            routingListeners.remove(listener)
        }
        if (removed) AudioFaults.routingListenersUnregistered++
    }

    fun notifyRoutingChangedForTest() {
        val snapshot = synchronized(routingListeners) { routingListeners.toList() }
        snapshot.forEach { it.onRoutingChanged(this) }
    }

    fun play() {
        if (AudioFaults.throwOnTrackPlay) {
            throw IllegalStateException("simulated AudioTrack.play failure")
        }
        stopped = false
    }

    fun write(audioData: FloatArray, offsetInFloats: Int, sizeInFloats: Int, writeMode: Int): Int {
        AudioFaults.writeReturnOverride?.let { return it() }
        if (stopped) return 0
        Thread.sleep(2)
        return sizeInFloats
    }

    fun pause() {}
    fun flush() {}
    fun stop() { stopped = true }
    fun release() {
        if (!released) {
            released = true
            AudioFaults.trackReleased++
        }
    }

    companion object {
        const val STATE_INITIALIZED = 1
        const val MODE_STREAM = 1
        const val PERFORMANCE_MODE_LOW_LATENCY = 1
        const val WRITE_BLOCKING = 0
        const val ERROR_DEAD_OBJECT = -6
        @JvmStatic fun getMinBufferSize(sr: Int, ch: Int, enc: Int): Int = 480 * 4 * 2
    }
}

class AudioRecord {
    var state: Int = STATE_INITIALIZED
    var audioSessionId: Int = 1
    var routedDevice: AudioDeviceInfo? = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_MIC)
    var preferredDevice: AudioDeviceInfo? = null
    @Volatile var stopped = false
    @Volatile var released = false

    class Builder {
        fun setAudioSource(s: Int): Builder = this
        fun setAudioFormat(f: AudioFormat): Builder = this
        fun setBufferSizeInBytes(n: Int): Builder = this
        fun build(): AudioRecord {
            AudioFaults.recordCreated++
            return AudioRecord()
        }
    }

    fun startRecording() {
        if (AudioFaults.throwOnRecordStart) {
            throw IllegalStateException("simulated AudioRecord.startRecording failure")
        }
        stopped = false
    }

    fun read(audioData: FloatArray, offsetInFloats: Int, sizeInFloats: Int, readMode: Int): Int {
        AudioFaults.readReturnOverride?.let { return it() }
        if (stopped) return 0
        Thread.sleep(2)
        return sizeInFloats
    }

    fun setPreferredDevice(deviceInfo: AudioDeviceInfo?): Boolean {
        preferredDevice = deviceInfo
        AudioFaults.preferredInputDeviceId = deviceInfo?.id
        AudioFaults.setPreferredDeviceCalls++
        return true
    }

    fun stop() { stopped = true }
    fun release() {
        if (!released) {
            released = true
            AudioFaults.recordReleased++
        }
    }

    companion object {
        const val STATE_INITIALIZED = 1
        const val READ_BLOCKING = 0
        const val ERROR_DEAD_OBJECT = -6
        @JvmStatic fun getMinBufferSize(sr: Int, ch: Int, enc: Int): Int = 480 * 4 * 2
    }
}
