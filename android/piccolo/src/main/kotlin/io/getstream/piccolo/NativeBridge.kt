package io.getstream.piccolo

import java.nio.ByteBuffer

/** JNI surface of libpiccolo.so for Signal v2 (`crates/media-android/src/jni_bridge.rs`). Poll-only. */
internal object NativeBridge {
    init {
        System.loadLibrary("piccolo")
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
        red: Boolean,
        rtx: Boolean,
        dtx: Boolean,
        maxRetries: Int,
        allowCrossHostMigrate: Boolean,
    ): Long

    external fun nativePreconnect(h: Long)
    external fun nativeJoin(h: Long)
    external fun nativeSupplyToken(h: Long, requestId: Long, jwt: String)
    external fun nativePublishJson(h: Long, tracksJson: String)
    external fun nativeSubscribeJson(h: Long, subsJson: String)
    external fun nativeSendEvent(h: Long, name: String, data: ByteArray)
    external fun nativeSendUnreliableEvent(h: Long, name: String, data: ByteArray): Boolean
    external fun nativeNetworkChanged(h: Long)
    external fun nativeNetworkPath(h: Long, online: Boolean, network: String?, addresses: String?)
    external fun nativeSetMuted(h: Long, muted: Boolean)
    external fun nativeSetSoftwareAec(h: Long, enabled: Boolean, delayMs: Int)
    external fun nativeSetAudioLevelIntervalMs(h: Long, intervalMs: Int)
    external fun nativeSetParticipantMuted(h: Long, sessionId: String, muted: Boolean)
    external fun nativeMediaCapable(h: Long): Boolean
    external fun nativePushCapture(h: Long, pcm: FloatArray, n: Int): Int
    external fun nativePullRender(h: Long, out: FloatArray, n: Int): Int
    external fun nativePushCaptureDirect(h: Long, buf: ByteBuffer, n: Int): Int
    external fun nativePullRenderDirect(h: Long, buf: ByteBuffer, n: Int): Int
    external fun nativeSendRtp(h: Long, pkt: ByteArray): Boolean
    external fun nativeSendRtcp(h: Long, pkt: ByteArray): Boolean
    external fun nativeResolveSsrcMediaJson(h: Long, ssrc: Int, payloadType: Int): String?
    external fun nativeSnapshotJson(h: Long): String?
    external fun nativePollEvent(h: Long, timeoutMs: Int): String?
    external fun nativeLeave(h: Long)
    external fun nativeDestroy(h: Long)
}
