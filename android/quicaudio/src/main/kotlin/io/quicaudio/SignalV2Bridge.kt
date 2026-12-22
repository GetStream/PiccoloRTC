package io.quicaudio

/** JNI surface of libquicaudio.so for Signal v2 (`crates/media-android/src/jni_signal_v2.rs`). Poll-only. */
internal object SignalV2Bridge {
    init {
        System.loadLibrary("quicaudio")
    }

    /** Returns a handle; throws IllegalArgumentException on a bad configuration. */
    external fun nativeCreate(
        url: String,
        callCid: String,
        unifiedSessionId: String,
        initialToken: String?,
        caPem: ByteArray,
        includeMetadata: Boolean,
        publishAudio: Boolean,
        bitrate: Int,
    ): Long

    external fun nativeJoin(h: Long)
    external fun nativeSupplyToken(h: Long, requestId: Long, jwt: String)
    external fun nativePublishJson(h: Long, tracksJson: String)
    external fun nativeSubscribeJson(h: Long, subsJson: String)
    external fun nativeSendEvent(h: Long, name: String, data: ByteArray)
    external fun nativeSendUnreliableEvent(h: Long, name: String, data: ByteArray): Boolean
    external fun nativeNetworkChanged(h: Long)
    external fun nativeSetMuted(h: Long, muted: Boolean)
    external fun nativeMediaCapable(h: Long): Boolean
    external fun nativePushCapture(h: Long, pcm: FloatArray, n: Int): Int
    external fun nativePullRender(h: Long, out: FloatArray, n: Int): Int
    external fun nativeSendRtp(h: Long, pkt: ByteArray): Boolean
    external fun nativeSendRtcp(h: Long, pkt: ByteArray): Boolean
    external fun nativeResolveSsrcJson(h: Long, ssrc: Int): String?
    external fun nativeResolveSsrcMediaJson(h: Long, ssrc: Int, payloadType: Int): String?
    external fun nativeSnapshotJson(h: Long): String?
    external fun nativePollEvent(h: Long, timeoutMs: Int): String?
    external fun nativeLeave(h: Long)
    external fun nativeDestroy(h: Long)
}
