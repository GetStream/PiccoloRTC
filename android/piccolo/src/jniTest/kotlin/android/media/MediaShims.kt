package android.media

import android.os.Handler

object AudioFaults {
    var throwOnTrackPlay = false
    var throwOnRecordStart = false
    var throwOnSetCommDevice = false
    var readReturnOverride: (() -> Int)? = null
    var writeReturnOverride: (() -> Int)? = null
    var trackCreated = 0
    var trackReleased = 0
    var recordCreated = 0
    var recordReleased = 0
    var callbacksRegistered = 0
    var callbacksUnregistered = 0
    var activeCommDevices = 0

    fun reset() {
        throwOnTrackPlay = false
        throwOnRecordStart = false
        throwOnSetCommDevice = false
        readReturnOverride = null
        writeReturnOverride = null
        trackCreated = 0
        trackReleased = 0
        recordCreated = 0
        recordReleased = 0
        callbacksRegistered = 0
        callbacksUnregistered = 0
        activeCommDevices = 0
    }
}

class AudioDeviceInfo(val type: Int) {
    companion object {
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

class AudioManager {
    var mode: Int = MODE_NORMAL
    @Deprecated("legacy") var isSpeakerphoneOn: Boolean = false
    var communicationDevice: AudioDeviceInfo? = null
    var availableCommunicationDevices: List<AudioDeviceInfo> = listOf(
        AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER),
        AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_EARPIECE),
    )

    fun registerAudioDeviceCallback(cb: AudioDeviceCallback, handler: Handler?) {
        AudioFaults.callbacksRegistered++
    }

    fun unregisterAudioDeviceCallback(cb: AudioDeviceCallback) {
        AudioFaults.callbacksUnregistered++
    }

    fun setCommunicationDevice(dev: AudioDeviceInfo): Boolean {
        if (AudioFaults.throwOnSetCommDevice) {
            throw IllegalStateException("simulated setCommunicationDevice failure")
        }
        communicationDevice = dev
        AudioFaults.activeCommDevices++
        return true
    }

    fun clearCommunicationDevice() {
        communicationDevice = null
    }

    fun getDevices(flags: Int): Array<AudioDeviceInfo> = emptyArray()

    companion object {
        const val MODE_NORMAL = 0
        const val MODE_IN_COMMUNICATION = 3
        const val GET_DEVICES_OUTPUTS = 2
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

class AudioTrack {
    var state: Int = STATE_INITIALIZED
    var routedDevice: AudioDeviceInfo? = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER)
    @Volatile var stopped = false
    @Volatile var released = false

    class Builder {
        fun setAudioAttributes(a: AudioAttributes): Builder = this
        fun setAudioFormat(f: AudioFormat): Builder = this
        fun setBufferSizeInBytes(n: Int): Builder = this
        fun setTransferMode(m: Int): Builder = this
        fun setPerformanceMode(m: Int): Builder = this
        fun build(): AudioTrack {
            AudioFaults.trackCreated++
            return AudioTrack()
        }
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
