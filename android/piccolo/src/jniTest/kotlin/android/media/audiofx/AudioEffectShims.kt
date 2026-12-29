package android.media.audiofx

object AudioEffectFaults {
    var aecAvailable = true
    var nsAvailable = false
    var agcAvailable = false
    var throwOnEnable = false
    var refuseEnable = false
    var created = 0
    var released = 0

    fun reset() {
        aecAvailable = true
        nsAvailable = false
        agcAvailable = false
        throwOnEnable = false
        refuseEnable = false
        created = 0
        released = 0
    }
}

open class AudioEffect {
    var isReleased = false
        private set
    open var enabled: Boolean = false
        set(value) {
            if (AudioEffectFaults.throwOnEnable) {
                throw RuntimeException("simulated effect enable failure")
            }
            field = if (AudioEffectFaults.refuseEnable) false else value
        }

    open fun release() {
        if (!isReleased) {
            isReleased = true
            AudioEffectFaults.released++
        }
    }
}

class AcousticEchoCanceler : AudioEffect() {
    companion object {
        @JvmStatic fun isAvailable(): Boolean = AudioEffectFaults.aecAvailable
        @JvmStatic fun create(audioSession: Int): AcousticEchoCanceler? {
            if (!AudioEffectFaults.aecAvailable) return null
            AudioEffectFaults.created++
            return AcousticEchoCanceler()
        }
    }
}

class NoiseSuppressor : AudioEffect() {
    companion object {
        @JvmStatic fun isAvailable(): Boolean = AudioEffectFaults.nsAvailable
        @JvmStatic fun create(audioSession: Int): NoiseSuppressor? {
            if (!AudioEffectFaults.nsAvailable) return null
            AudioEffectFaults.created++
            return NoiseSuppressor()
        }
    }
}

class AutomaticGainControl : AudioEffect() {
    companion object {
        @JvmStatic fun isAvailable(): Boolean = AudioEffectFaults.agcAvailable
        @JvmStatic fun create(audioSession: Int): AutomaticGainControl? {
            if (!AudioEffectFaults.agcAvailable) return null
            AudioEffectFaults.created++
            return AutomaticGainControl()
        }
    }
}
