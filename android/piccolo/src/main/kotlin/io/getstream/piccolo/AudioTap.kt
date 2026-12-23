package io.getstream.piccolo

/**
 * Real-time audio tap, called on an audio thread with 48 kHz mono float PCM:
 * `render` false = microphone, before the engine encodes it; true = playout, the
 * engine's mix just before the speaker. Either may be modified in place (effects).
 * Not called for the microphone while the input is muted with `inputMuted`
 * ([PiccoloClient.setMuted] keeps the microphone flowing to the tap). Do not block
 * or allocate inside.
 */
fun interface AudioTap {
    fun process(render: Boolean, pcm: FloatArray, n: Int)
}

/** RMS levels of the last second of audio (for meters and tests). Any thread. */
class AudioLevels {
    @Volatile var micRms = 0f
        private set
    @Volatile var outRms = 0f
        private set
    @Volatile var micBlocks = 0L
        private set
    @Volatile var outBlocks = 0L
        private set

    private var micAcc = 0.0
    private var micN = 0
    private var outAcc = 0.0
    private var outN = 0

    internal fun mic(pcm: FloatArray, n: Int) {
        var s = 0.0
        for (i in 0 until n) s += (pcm[i] * pcm[i]).toDouble()
        micAcc += s
        micN += n
        micBlocks++
        if (micN >= 48_000) {
            micRms = Math.sqrt(micAcc / micN).toFloat()
            micAcc = 0.0
            micN = 0
        }
    }

    internal fun out(pcm: FloatArray, n: Int) {
        var s = 0.0
        for (i in 0 until n) s += (pcm[i] * pcm[i]).toDouble()
        outAcc += s
        outN += n
        outBlocks++
        if (outN >= 48_000) {
            outRms = Math.sqrt(outAcc / outN).toFloat()
            outAcc = 0.0
            outN = 0
        }
    }

    internal fun reset() {
        micRms = 0f
        outRms = 0f
        micBlocks = 0L
        outBlocks = 0L
        micAcc = 0.0
        micN = 0
        outAcc = 0.0
        outN = 0
    }
}
