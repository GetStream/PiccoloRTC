package io.getstream.piccolo

/**
 * 48 kHz mono float PCM exchanged with the engine, 10 ms (480 samples) or 20 ms (960 samples)
 * at a time. [DeviceAudio] and [FileAudio] drive it; an app with its own audio pipeline calls
 * it directly. Each side is meant for one thread.
 */
interface AudioIO {
    /** Microphone samples in. Returns the samples taken (the rest is dropped when full). */
    fun pushCapture(pcm: FloatArray, n: Int = pcm.size): Int

    /** Fills `out[0, n)`; returns the samples that came from the engine (the rest is zero). */
    fun pullRender(out: FloatArray, n: Int = out.size): Int

    /** Enables or disables the engine's software AEC3 fallback with a playout-to-capture delay hint in ms. */
    fun setSoftwareAec(enabled: Boolean, delayMs: Int = 40) {}
}
