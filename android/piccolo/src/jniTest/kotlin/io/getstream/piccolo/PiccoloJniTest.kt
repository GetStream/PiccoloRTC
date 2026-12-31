package io.getstream.piccolo

import android.content.Context
import android.media.AudioDeviceInfo
import android.media.AudioFaults
import android.media.AudioManager
import android.media.AudioRecord
import android.media.AudioTrack
import android.media.audiofx.AudioEffectFaults
import android.net.ConnectivityManager
import android.net.LinkAddress
import android.net.LinkProperties
import android.net.Network
import android.os.Build
import android.os.Looper
import java.io.ByteArrayInputStream
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.math.max

/**
 * Host JVM + `-Xcheck:jni` test suite exercising the real Rust `libpiccolo` native library
 * and real Kotlin sources (`NativeBridge`, `PiccoloClient`, `AudioIO`, `AudioTap`,
 * `FileAudio`, `DeviceAudio`).
 */
object PiccoloJniTest {
    private var passed = 0

    private fun checkEq(expected: Any?, actual: Any?, msg: String) {
        if (expected != actual) {
            throw AssertionError("$msg: expected=<$expected>, actual=<$actual>")
        }
    }

    private fun checkTrue(cond: Boolean, msg: String) {
        if (!cond) throw AssertionError(msg)
    }

    private fun expectThrows(cls: Class<out Throwable>, msg: String, block: () -> Unit) {
        try {
            block()
        } catch (t: Throwable) {
            if (cls.isInstance(t)) return
            throw AssertionError("$msg: expected ${cls.simpleName}, got ${t::class.java.simpleName}: ${t.message}", t)
        }
        throw AssertionError("$msg: expected ${cls.simpleName}, but nothing was thrown")
    }

    private fun test(name: String, block: () -> Unit) {
        Looper.setMyLooperForTest(Looper.getMainLooper())
        Looper.getMainLooper().clear()
        AudioFaults.reset()
        AudioEffectFaults.reset()
        block()
        passed++
        println("PASS: $name")
    }

    private class FakeConnectivityManager : ConnectivityManager() {
        override var activeNetwork: Network? = Network()
        val callbacks = mutableListOf<NetworkCallback>()
        var failNext = false
        val context = object : Context() {
            override fun <T : Any> getSystemService(serviceClass: Class<T>): T =
                serviceClass.cast(this@FakeConnectivityManager)
        }

        override fun registerDefaultNetworkCallback(callback: NetworkCallback) {
            if (failNext) {
                failNext = false
                throw SecurityException("no permission")
            }
            callbacks += callback
        }

        override fun unregisterNetworkCallback(callback: NetworkCallback) {
            callbacks -= callback
        }
    }

    private fun linkProperties(name: String, vararg addresses: String) =
        LinkProperties(name, addresses.map { LinkAddress(InetAddress.getByName(it)) })

    private fun newClient(url: String = "wss://sfu.example:4433", callCid: String = "default:jni-test"): PiccoloClient =
        PiccoloClient(
            PiccoloConfig(
                url = url,
                callCid = callCid,
                initialToken = "dummy-jwt",
                publishAudio = true,
                bitrate = 24_000,
            ),
        )

    private fun makeWav(fmt: Int, channels: Int, rate: Int, bits: Int, payload: ByteArray): ByteArray {
        val bb = ByteBuffer.allocate(12 + 8 + 16 + 8 + payload.size).order(ByteOrder.LITTLE_ENDIAN)
        bb.put("RIFF".toByteArray(Charsets.US_ASCII))
        bb.putInt(36 + payload.size)
        bb.put("WAVE".toByteArray(Charsets.US_ASCII))
        bb.put("fmt ".toByteArray(Charsets.US_ASCII))
        bb.putInt(16)
        bb.putShort(fmt.toShort())
        bb.putShort(channels.toShort())
        bb.putInt(rate)
        val byteRate = rate * channels * (bits / 8)
        bb.putInt(byteRate)
        bb.putShort((channels * (bits / 8)).toShort())
        bb.putShort(bits.toShort())
        bb.put("data".toByteArray(Charsets.US_ASCII))
        bb.putInt(payload.size)
        bb.put(payload)
        return bb.array()
    }

    @JvmStatic
    fun main(args: Array<String>) {
        // 1. Full JNI lifecycle: create, snapshot, double-close, post-close no-ops.
        test("jni_lifecycle_create_double_close_post_close") {
            val client = newClient()
            val snap = client.snapshot()
            checkEq(0, snap.epoch, "initial snapshot epoch")
            checkTrue(!client.mediaCapable, "mediaCapable before join must be false")
            client.setMuted(true)
            client.setMuted(false)
            client.networkChanged()
            client.close()
            client.close() // idempotent double-close
            checkEq(0L, client.currentHandleForTest(), "handle zeroed after close")
            checkTrue(!client.mediaCapable, "mediaCapable after close must be false")
            checkEq(0, client.pushCapture(FloatArray(480), 480), "post-close pushCapture returns 0")
            val out = FloatArray(480) { 1f }
            checkEq(0, client.pullRender(out, 480), "post-close pullRender returns 0")
            checkTrue(out.all { it == 0f }, "post-close pullRender zeroes out")
            checkTrue(!client.sendRtp(ByteArray(12)), "post-close sendRtp returns false")
            checkTrue(!client.sendRtcp(ByteArray(8)), "post-close sendRtcp returns false")
            checkEq(null, client.resolveSsrc(1234, 111), "post-close resolveSsrc returns null")
            client.join()
            client.leave()
        }

        // 2. A9: UTF-16 string decoding across real JNI preserves NUL and supplementary emoji ("A\u0000😀").
        test("a9_utf16_nul_and_supplementary_emoji_roundtrip") {
            val payload = "A\u0000\uD83D\uDE00" // "A\u0000😀"
            checkEq(4, payload.length, "UTF-16 code unit count")
            val client = newClient()
            try {
                // Verify Rust UTF-16 decode does not corrupt "A\u0000😀" in sendEvent / sendUnreliableEvent
                // (invalid event name/state error messages should never trip -Xcheck:jni or corrupt UTF-16).
                val errUnrel = try {
                    client.sendUnreliableEvent(payload, byteArrayOf(1, 2, 3))
                    null
                } catch (e: IllegalArgumentException) {
                    e.message
                } catch (e: IllegalStateException) {
                    e.message
                }
                checkTrue(errUnrel != null, "sendUnreliableEvent with invalid name/state must throw")

                // Raw JSON containing an unescaped literal NUL + supplementary emoji proves the Rust
                // UTF-16 JNI decoder preserved the raw \u0000 byte (instead of dropping it like CESU-8):
                // serde_json must specifically report the control character (\u0000-\u001F) error.
                val rawErr = try {
                    client.publish("""[{"track_id":1,"track_type":"audio","encodings":[{"codec":"opus","payload_type":111,"dtx":false,"fmtp":"$payload"}],"layers":[{"ssrc":42}]}]""")
                    null
                } catch (e: IllegalArgumentException) {
                    e.message
                }
                checkTrue(
                    rawErr != null && rawErr.contains("control character"),
                    "expected serde_json to observe preserved raw \\u0000 control char, got: $rawErr",
                )

                // Properly JSON-encoded TrackSpec carrying "A\u0000😀" in fmtp and explicit dtx=false (A7)
                // must pass JNI + native validation cleanly.
                val spec = TrackSpec(
                    trackId = 2,
                    trackType = "audio",
                    encodings = listOf(
                        TrackEncodingSpec(
                            codec = "opus",
                            payloadType = 96,
                            clockRate = 48_000,
                            channels = 1,
                            dtx = false,
                            fmtp = payload,
                        ),
                    ),
                    layers = listOf(TrackLayerSpec(ssrc = 99)),
                )
                val json = spec.toJsonObject().toString()
                checkTrue(json.contains("\"dtx\":false"), "expected explicit dtx:false in JSON, got $json")
                checkTrue(json.contains("\\u0000"), "expected escaped \\u0000 in JSON, got $json")
                client.publish(listOf(spec))
            } finally {
                client.close()
            }
        }

        // 3. pushCapture / pullRender bounds checks.
        test("push_capture_pull_render_bounds") {
            val client = newClient()
            try {
                val buf = FloatArray(480)
                expectThrows(IndexOutOfBoundsException::class.java, "pushCapture n < 0") {
                    client.pushCapture(buf, -1)
                }
                expectThrows(IndexOutOfBoundsException::class.java, "pushCapture n > size") {
                    client.pushCapture(buf, 481)
                }
                expectThrows(IndexOutOfBoundsException::class.java, "pullRender n < 0") {
                    client.pullRender(buf, -1)
                }
                expectThrows(IndexOutOfBoundsException::class.java, "pullRender n > size") {
                    client.pullRender(buf, 481)
                }
                checkEq(480, client.pushCapture(buf, 480), "valid pushCapture")
                checkEq(0, client.pullRender(buf, 480), "valid pullRender before media")
            } finally {
                client.close()
            }
        }

        // 4. resolveSsrc payloadType bounds (0..=127).
        test("resolve_ssrc_payload_type_bounds") {
            val client = newClient()
            try {
                checkEq(null, client.resolveSsrc(1234, -1), "PT -1 rejected")
                checkEq(null, client.resolveSsrc(1234, 128), "PT 128 rejected")
                checkEq(null, client.resolveSsrc(1234, 0), "PT 0 allowed (unknown SSRC -> null)")
                checkEq(null, client.resolveSsrc(1234, 127), "PT 127 allowed (unknown SSRC -> null)")
            } finally {
                client.close()
            }
        }

        // 5. sendEvent / sendUnreliableEvent pre-copy limits.
        test("send_event_bounds") {
            val client = newClient()
            try {
                expectThrows(IllegalArgumentException::class.java, "sendEvent empty name") {
                    client.sendEvent("", byteArrayOf(1))
                }
                expectThrows(IllegalArgumentException::class.java, "sendEvent oversized payload") {
                    client.sendEvent("big", ByteArray(256 * 1024 + 1))
                }
                expectThrows(IllegalArgumentException::class.java, "sendUnreliableEvent empty name") {
                    client.sendUnreliableEvent("", byteArrayOf(1))
                }
                expectThrows(IllegalArgumentException::class.java, "sendUnreliableEvent oversized payload") {
                    client.sendUnreliableEvent("big", ByteArray(1101))
                }
                // 5 KiB reliable event is allowed (fragmented or uni-stream once attached); pre-join throws IllegalStateException.
                expectThrows(IllegalStateException::class.java, "sendEvent 5 KiB before join") {
                    client.sendEvent("large", ByteArray(5000))
                }
            } finally {
                client.close()
            }
        }

        // 6. A10: Background close() preserves and drains terminal StateChanged/Closed on main handler.
        test("a10_background_close_delivers_terminal_events_on_main") {
            val received = mutableListOf<CallEvent>()
            val client = newClient()
            client.listener = PiccoloClient.Listener { ev -> received += ev }

            val h = client.currentHandleForTest()
            val gen = client.currentLifecycleGenForTest()
            client.dispatchEvent(h, gen, """{"type":"state_changed","from":"attached","to":"closing"}""")
            client.dispatchEvent(h, gen, """{"type":"closed","code":"leave"}""")

            // Call close() from a background (non-main) thread.
            val err = AtomicReference<Throwable?>(null)
            val bg = Thread {
                Looper.setMyLooperForTest(null)
                try {
                    client.close()
                } catch (t: Throwable) {
                    err.set(t)
                }
            }
            bg.start()
            bg.join(5_000)
            checkEq(null, err.get(), "background close threw")
            checkEq(0L, client.currentHandleForTest(), "handle zeroed after bg close")

            // Drain main looper: terminal StateChanged + Closed MUST arrive!
            Looper.getMainLooper().drainAll()
            checkTrue(
                received.any { it is CallEvent.StateChanged && it.to == "closing" },
                "expected StateChanged(closing) after bg close, got $received",
            )
            checkTrue(
                received.any { it is CallEvent.Closed && it.code == "leave" },
                "expected Closed(leave) after bg close, got $received",
            )
            // After final drain completes, lifecycleGen must have been invalidated.
            checkTrue(client.currentLifecycleGenForTest() > gen, "lifecycleGen must advance after final drain")
        }

        // 7. A11: Stale event captured before close() cannot grab the new generation and reach listener.
        test("a11_stale_generation_event_is_fenced") {
            val received = mutableListOf<CallEvent>()
            val client = newClient()
            client.listener = PiccoloClient.Listener { ev -> received += ev }
            val oldHandle = client.currentHandleForTest()
            val oldGen = client.currentLifecycleGenForTest()

            client.close()
            Looper.getMainLooper().drainAll()
            received.clear()

            val newGen = client.currentLifecycleGenForTest()
            checkTrue(newGen > oldGen, "lifecycleGen advanced on close")

            // Simulate a late poll thread delivering with its pre-close (oldHandle, oldGen).
            client.dispatchEvent(oldHandle, oldGen, """{"type":"attached","media_capable":true,"generation":1}""")
            // Even if a rogue caller passed newGen with oldHandle, handle mismatch must reject it.
            client.dispatchEvent(oldHandle, newGen, """{"type":"attached","media_capable":true,"generation":1}""")
            // Even if handle were 0L with newGen, handle == 0L must not match an active handle.
            client.dispatchEvent(0L, newGen, """{"type":"state_changed","from":"a","to":"b"}""")

            Looper.getMainLooper().drainAll()
            checkTrue(received.isEmpty(), "stale events must never reach listener, got $received")
            checkTrue(!client.mediaCapable, "stale attached event must never flip mediaCapable")
        }

        test("critical_event_overflow_keeps_latest_events") {
            val client = newClient()
            try {
                val received = mutableListOf<String>()
                client.listener = PiccoloClient.Listener { if (it is CallEvent.StateChanged) received += it.to }
                val h = client.currentHandleForTest()
                val gen = client.currentLifecycleGenForTest()
                repeat(257) {
                    client.dispatchEvent(h, gen, """{"type":"state_changed","from":"a","to":"$it"}""")
                }
                Looper.getMainLooper().drainAll()
                checkEq(256, received.size, "critical events respect the main thread queue limit")
                checkEq("1", received.first(), "oldest event evicted")
                checkEq("256", received.last(), "latest event delivered")
            } finally {
                client.close()
            }
        }

        // 8. Listener exception recovery: remaining queued events still drain.
        test("listener_exception_recovery_drains_remaining_events") {
            val received = mutableListOf<String>()
            val first = AtomicBoolean(true)
            val client = newClient()
            try {
                client.listener = PiccoloClient.Listener { ev ->
                    if (ev is CallEvent.StateChanged) {
                        received += ev.to
                        if (first.compareAndSet(true, false)) {
                            throw IllegalStateException("boom in listener")
                        }
                    }
                }
                val h = client.currentHandleForTest()
                val gen = client.currentLifecycleGenForTest()
                client.dispatchEvent(h, gen, """{"type":"state_changed","from":"a","to":"first"}""")
                client.dispatchEvent(h, gen, """{"type":"state_changed","from":"first","to":"second"}""")

                expectThrows(IllegalStateException::class.java, "first listener throw propagates") {
                    Looper.getMainLooper().drainAll()
                }
                Looper.getMainLooper().drainAll()
                checkEq(listOf("first", "second"), received, "second event must drain after listener throw")
            } finally {
                client.close()
            }
        }

        // 9. A12: FileAudio timed-out worker restart guarantees zero concurrent workers.
        test("a12_file_audio_timed_out_restart_zero_concurrent_workers") {
            val inFlight = AtomicInteger(0)
            val maxConcurrent = AtomicInteger(0)
            val blockFirst = AtomicBoolean(true)
            val firstEntered = CountDownLatch(1)
            val releaseFirst = CountDownLatch(1)
            val secondRan = CountDownLatch(1)

            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int {
                    val cur = inFlight.incrementAndGet()
                    maxConcurrent.updateAndGet { prev -> max(prev, cur) }
                    try {
                        if (blockFirst.compareAndSet(true, false)) {
                            firstEntered.countDown()
                            // Hold longer than FileAudio.stop()'s 500ms join timeout (ignore interrupt).
                            val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(750)
                            while (System.nanoTime() < deadline && releaseFirst.count > 0) {
                                try {
                                    releaseFirst.await(50, TimeUnit.MILLISECONDS)
                                } catch (_: InterruptedException) {
                                    // Simulate uninterruptible blocking I/O.
                                }
                            }
                        } else {
                            secondRan.countDown()
                        }
                        return n
                    } finally {
                        inFlight.decrementAndGet()
                    }
                }

                override fun pullRender(out: FloatArray, n: Int): Int {
                    out.fill(0f, 0, n)
                    return n
                }
            }

            val fa = FileAudio(io, FloatArray(480) { 0.1f })
            fa.start()
            checkTrue(firstEntered.await(2, TimeUnit.SECONDS), "worker 1 never entered pushCapture")
            fa.stop() // Times out at 500ms while worker 1 is still blocked
            fa.start() // Restart immediately while worker 1 is still exiting
            Thread.sleep(100)
            releaseFirst.countDown()
            checkTrue(secondRan.await(3, TimeUnit.SECONDS), "worker 2 never ran after worker 1 exited")
            fa.stop()
            checkEq(1, maxConcurrent.get(), "workers must never overlap concurrently")
        }

        // 10. FileAudio malformed WAV rejection.
        test("file_audio_malformed_wav_rejection") {
            expectThrows(IllegalArgumentException::class.java, "empty bytes") {
                FileAudio.readWav(ByteArrayInputStream(ByteArray(0)))
            }
            expectThrows(IllegalArgumentException::class.java, "bad header") {
                FileAudio.readWav(ByteArrayInputStream("NOTAWAVHEADER".toByteArray()))
            }
            expectThrows(IllegalArgumentException::class.java, "stereo rejected") {
                FileAudio.readWav(ByteArrayInputStream(makeWav(1, 2, 48_000, 16, ByteArray(16))))
            }
            expectThrows(IllegalArgumentException::class.java, "wrong sample rate rejected") {
                FileAudio.readWav(ByteArrayInputStream(makeWav(1, 1, 16_000, 16, ByteArray(16))))
            }
            expectThrows(IllegalArgumentException::class.java, "unsupported format rejected") {
                FileAudio.readWav(ByteArrayInputStream(makeWav(1, 1, 48_000, 24, ByteArray(12))))
            }
            // Negative chunk length must throw IllegalArgumentException.
            val negChunk = ByteBuffer.allocate(20).order(ByteOrder.LITTLE_ENDIAN)
                .put("RIFF".toByteArray(Charsets.US_ASCII)).putInt(12)
                .put("WAVE".toByteArray(Charsets.US_ASCII))
                .put("fmt ".toByteArray(Charsets.US_ASCII)).putInt(-1)
                .array()
            expectThrows(IllegalArgumentException::class.java, "negative chunk length rejected") {
                FileAudio.readWav(ByteArrayInputStream(negChunk))
            }
            // Valid mono 48kHz 16-bit PCM succeeds.
            val pcm = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                .putShort(16384).putShort(-16384).array()
            val samples = FileAudio.readWav(ByteArrayInputStream(makeWav(1, 1, 48_000, 16, pcm)))
            checkEq(2, samples.size, "valid WAV sample count")
            checkTrue(samples[0] > 0.49f && samples[1] < -0.49f, "valid WAV sample values")
        }

        // 11. A13: DeviceAudio transactional startup rollback on failure.
        test("a13_device_audio_startup_rollback_on_failure") {
            val am = AudioManager().apply { mode = AudioManager.MODE_NORMAL }
            val ctx = Context(am)
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = 0
            }
            val da = DeviceAudio(ctx, io)
            val events = mutableListOf<String>()
            da.onEvent = { name, _ -> events += name }

            // Fail inside AudioTrack.play()
            AudioFaults.throwOnTrackPlay = true
            checkTrue(!da.start(), "start must return false when play() throws")
            checkTrue(!da.running, "running must be false after rollback")
            checkEq(AudioManager.MODE_NORMAL, am.mode, "audio mode restored after play() failure")
            checkEq(AudioFaults.trackCreated, AudioFaults.trackReleased, "track released on play() failure")
            checkEq(AudioFaults.recordCreated, AudioFaults.recordReleased, "record released on play() failure")
            checkEq(AudioEffectFaults.created, AudioEffectFaults.released, "effects released on play() failure")
            checkEq(AudioFaults.callbacksRegistered, AudioFaults.callbacksUnregistered, "callback unregistered on play() failure")

            // Fail inside effect enable
            AudioFaults.reset()
            AudioEffectFaults.reset()
            AudioEffectFaults.throwOnEnable = true
            checkTrue(!da.start(), "start must return false when effect enable throws")
            checkTrue(!da.running, "running must be false after effect rollback")
            checkEq(AudioManager.MODE_NORMAL, am.mode, "audio mode restored after effect failure")
            checkEq(AudioFaults.trackCreated, AudioFaults.trackReleased, "track released on effect failure")
            checkEq(AudioFaults.recordCreated, AudioFaults.recordReleased, "record released on effect failure")
            checkEq(AudioEffectFaults.created, AudioEffectFaults.released, "effects released on effect failure")
        }

        // 12. A14: DeviceAudio retries ERROR_DEAD_OBJECT with a bound and falls back to receive-only for capture.
        test("a14_device_audio_handles_error_dead_object") {
            val am = AudioManager().apply { mode = AudioManager.MODE_NORMAL }
            val ctx = Context(am)
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = 0
            }
            val da = DeviceAudio(ctx, io)
            val events = mutableListOf<String>()
            da.onEvent = { name, _ -> events += name }

            // Persistent capture ERROR_DEAD_OBJECT: retries up to 2 times, then keeps receive-only playout alive.
            AudioFaults.readReturnOverride = { AudioRecord.ERROR_DEAD_OBJECT }
            checkTrue(da.start(), "start succeeds")
            val deadline = System.currentTimeMillis() + 3_000
            while (System.currentTimeMillis() < deadline && da.captureAvailable) {
                Looper.getMainLooper().drainAll()
                if (da.captureAvailable) Thread.sleep(10)
            }
            Looper.getMainLooper().drainAll()
            checkTrue(da.running, "receive-only playout stays alive after capture ERROR_DEAD_OBJECT retries exhaust")
            checkTrue(!da.captureAvailable, "capture disabled after ERROR_DEAD_OBJECT retries exhaust")
            checkEq(3, AudioFaults.recordCreated, "initial attempt + 2 bounded capture restarts")
            checkEq(3, AudioFaults.recordReleased, "failed capture records released")
            checkTrue("error" in events, "expected error event on ERROR_DEAD_OBJECT, got $events")
            da.stop()
            checkEq(AudioManager.MODE_NORMAL, am.mode, "mode restored after stop")
            checkEq(AudioFaults.trackCreated, AudioFaults.trackReleased, "track released after stop")
            checkEq(AudioFaults.recordCreated, AudioFaults.recordReleased, "record released after stop")

            // Transient capture ERROR_DEAD_OBJECT: recovers full-duplex on restart.
            AudioFaults.reset()
            events.clear()
            val failOnce = AtomicBoolean(true)
            AudioFaults.readReturnOverride = {
                if (failOnce.compareAndSet(true, false)) AudioRecord.ERROR_DEAD_OBJECT else 480
            }
            checkTrue(da.start(), "start succeeds for transient capture failure")
            val deadlineTransient = System.currentTimeMillis() + 3_000
            while (System.currentTimeMillis() < deadlineTransient && AudioFaults.recordCreated < 2) {
                Looper.getMainLooper().drainAll()
                if (AudioFaults.recordCreated < 2) Thread.sleep(10)
            }
            Looper.getMainLooper().drainAll()
            checkTrue(da.running, "DeviceAudio stays running after transient capture restart")
            checkTrue(da.captureAvailable, "capture recovered after transient ERROR_DEAD_OBJECT")
            checkEq(2, AudioFaults.recordCreated, "restarted once on transient capture ERROR_DEAD_OBJECT")
            da.stop()

            // Verify persistent playout ERROR_DEAD_OBJECT retries up to 2 times then stops cleanly.
            AudioFaults.reset()
            events.clear()
            AudioFaults.writeReturnOverride = { AudioTrack.ERROR_DEAD_OBJECT }
            checkTrue(da.start(), "restart succeeds after dead object")
            val deadline2 = System.currentTimeMillis() + 3_000
            while (System.currentTimeMillis() < deadline2 && da.running) {
                Looper.getMainLooper().drainAll()
                if (da.running) Thread.sleep(10)
            }
            Looper.getMainLooper().drainAll()
            checkTrue(!da.running, "DeviceAudio must stop after playout ERROR_DEAD_OBJECT retries exhaust")
            checkEq(3, AudioFaults.trackCreated, "initial attempt + 2 bounded playout restarts")
            checkEq(AudioFaults.trackCreated, AudioFaults.trackReleased, "all playout tracks released")
            checkEq(AudioFaults.recordCreated, AudioFaults.recordReleased, "all capture records released")
            checkEq(AudioManager.MODE_NORMAL, am.mode, "mode restored after playout ERROR_DEAD_OBJECT")
            checkTrue("error" in events && "stopped" in events, "expected error+stopped on playout ERROR_DEAD_OBJECT, got $events")
        }

        // 13. PiccoloCall high-level wrapper: auth encoding, speaker mute/route, grants, remote mute, JSON events.
        test("piccolo_call_wrapper_and_audio_driver") {
            val jsonAuth = PiccoloAuth.json("user_id" to "droid", "roles" to listOf("speaker"))
            val parsedAuth = org.json.JSONObject(jsonAuth.resolveInitial()!!)
            checkEq("droid", parsedAuth.optString("user_id"), "auth user_id")
            checkEq("speaker", parsedAuth.optJSONArray("roles")?.optString(0), "auth role")
            var fetchCalls = 0
            val providerAuth = PiccoloAuth.provider { fetchCalls++; "dyn-tok" }
            checkEq(null, providerAuth.resolveInitial(), "provider auth does not fetch synchronously")
            checkEq(0, fetchCalls, "provider fetch not called in resolveInitial")
            checkEq("dyn-tok", providerAuth.toProvider()?.invoke(), "provider auth toProvider fetches")
            checkEq(1, fetchCalls, "provider fetch called once via toProvider")
            checkEq("raw-tok", PiccoloAuth.token("raw-tok").resolveInitial(), "token auth")

            var started = 0
            var stopped = 0
            val mockDriver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean { started++; return true }
                override fun stop() { stopped++ }
            }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:call-test",
                    auth = jsonAuth,
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(
                        startOutputMuted = false,
                        defaultRoute = AudioRoute.SPEAKER,
                        driverFactory = { mockDriver },
                    ),
                ),
            )
            checkTrue(call.audio.driver === mockDriver, "driver escape hatch")
            checkTrue(!mockDriver.inputMuted, "input starts unmuted for 1-RTT publishing when publish=true and startMuted=false")
            checkTrue(!call.audio.isOutputMuted && !mockDriver.outputMuted, "output starts unmuted")
            call.audio.setOutputMuted(true)
            checkTrue(call.audio.isOutputMuted && mockDriver.outputMuted, "output mute forwarded")
            call.audio.setRoute(AudioRoute.EARPIECE)
            checkEq(AudioRoute.EARPIECE, call.audio.preferredRoute, "preferred route updated")
            checkEq(AudioRoute.EARPIECE, mockDriver.preferredRoute, "preferred route forwarded")
            checkEq(null, call.audio.levels, "levels delegated to driver")

            val chatCount = AtomicInteger(0)
            val gotChat = AtomicReference<String?>(null)
            val unsubChat = call.onJsonEvent("chat.message") { obj ->
                chatCount.incrementAndGet()
                gotChat.set(obj.optString("text"))
            }
            val callEventCount = AtomicInteger(0)
            val unsubCall = call.onCallEvent { callEventCount.incrementAndGet() }

            val h = call.client.currentHandleForTest()
            val gen = call.client.currentLifecycleGenForTest()
            call.client.dispatchEvent(h, gen, """{"type":"attached","session_id":"s1","self_participant_id":2,"generation":3,"transport":"quic","media_capable":true}""")
            call.client.dispatchEvent(h, gen, """{"type":"session_update","grants":{"can_publish_audio":true}}""")
            val b64 = android.util.Base64.encodeToString("""{"text":"hello android"}""".toByteArray(Charsets.UTF_8), android.util.Base64.DEFAULT)
            call.client.dispatchEvent(h, gen, """{"type":"custom_event","name":"chat.message","data_b64":"$b64"}""")
            Looper.getMainLooper().drainAll()

            checkEq("s1", call.sessionId, "attached session_id")
            checkEq(3, call.generation, "attached generation")
            checkEq(TransportKind.QUIC, call.transport, "attached transport")
            checkTrue(call.audio.canPublish && !mockDriver.inputMuted, "grant unmutes input")
            checkEq("hello android", gotChat.get(), "onJsonEvent dispatched")
            checkEq(1, chatCount.get(), "chat received once")
            val eventsBeforeUnsub = callEventCount.get()
            checkTrue(eventsBeforeUnsub >= 3, "onCallEvent received events")

            unsubChat()
            unsubCall()
            val b64After = android.util.Base64.encodeToString("""{"text":"ignored"}""".toByteArray(Charsets.UTF_8), android.util.Base64.DEFAULT)
            call.client.dispatchEvent(h, gen, """{"type":"custom_event","name":"chat.message","data_b64":"$b64After"}""")
            Looper.getMainLooper().drainAll()
            checkEq(1, chatCount.get(), "unsubscribed onJsonEvent not called")
            checkEq(eventsBeforeUnsub, callEventCount.get(), "unsubscribed onCallEvent not called")

            // Remote mute and grant revocation auto-enforce inputMuted.
            call.client.dispatchEvent(h, gen, """{"type":"session_update","remote_mutes":[{"track_id":1,"reason":1}]}""")
            Looper.getMainLooper().drainAll()
            checkTrue(call.audio.isMuted && mockDriver.inputMuted, "remote mute enforced")

            call.client.dispatchEvent(h, gen, """{"type":"session_update","grants":{"can_publish_audio":false}}""")
            Looper.getMainLooper().drainAll()
            checkTrue(!call.audio.canPublish && mockDriver.inputMuted, "grant revoke enforced")

            // Early 1-RTT refusal mutes driver without sticky-muting user intent; startMuted stays muted.
            val deniedDriver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean = true
                override fun stop() {}
            }
            val deniedCall = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:call-denied",
                    auth = jsonAuth,
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(driverFactory = { deniedDriver }),
                ),
            )
            checkTrue(!deniedDriver.inputMuted, "early join starts unmuted")
            val dh = deniedCall.client.currentHandleForTest()
            val dgen = deniedCall.client.currentLifecycleGenForTest()
            deniedCall.client.dispatchEvent(dh, dgen, """{"type":"attached","session_id":"s2","self_participant_id":3,"generation":1,"transport":"quic","media_capable":true}""")
            deniedCall.client.dispatchEvent(dh, dgen, """{"type":"session_update","grants":{"can_publish_audio":false},"remote_mutes":[{"track_id":1,"reason":2}]}""")
            Looper.getMainLooper().drainAll()
            checkTrue(!deniedCall.audio.canPublish && deniedDriver.inputMuted, "denied grant mutes driver")
            checkTrue(!deniedCall.audio.isMuted, "initial PERMISSION_REVOKED does not sticky-mute user intent")
            deniedCall.client.dispatchEvent(dh, dgen, """{"type":"session_update","grants":{"can_publish_audio":true}}""")
            Looper.getMainLooper().drainAll()
            checkTrue(deniedCall.audio.canPublish && !deniedDriver.inputMuted, "subsequent grant restores unmuted capture")
            deniedCall.close()

            val mutedDriver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean = true
                override fun stop() {}
            }
            val mutedCall = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:call-muted",
                    auth = jsonAuth,
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(startMuted = true, driverFactory = { mutedDriver }),
                ),
            )
            checkTrue(mutedDriver.inputMuted && mutedCall.audio.isMuted, "startMuted=true stays muted before attach")
            mutedCall.close()

            expectThrows(IllegalStateException::class.java, "send reliable before attach") {
                call.send("chat.message", mapOf("text" to "hi"))
            }
            expectThrows(IllegalStateException::class.java, "send unreliable before attach") {
                call.send("reaction.burst", mapOf("emoji" to "🔥"), reliable = false)
            }

            // Terminal Closed clears stale session identity and publish grant.
            call.client.dispatchEvent(h, gen, """{"type":"closed","code":"kicked"}""")
            Looper.getMainLooper().drainAll()
            checkEq(ConnectionState.CLOSED, call.connection, "closed connection")
            checkEq(ConnectionState.CLOSED, call.state.connection, "closed state snapshot connection")
            checkEq("", call.sessionId, "sessionId cleared on closed")
            checkEq(0, call.selfParticipantId, "selfParticipantId cleared on closed")
            checkEq(null, call.grants, "grants cleared on closed")
            checkTrue(!call.audio.canPublish && mockDriver.inputMuted, "canPublish cleared on closed")
            checkTrue(!call.send("ping"), "send returns false when closed")

            call.close()
            checkTrue(stopped >= 1, "close stops audio driver")

            // DeviceAudio.outputMuted is settable without starting hardware.
            val da = DeviceAudio(Context(), object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = 0
            })
            da.outputMuted = true
            checkTrue(da.outputMuted, "DeviceAudio.outputMuted toggled")
        }

        // 14. Audio-start failure surfaces CallEvent.Error("audio_start_failed", ...) and fails joinAsync().
        test("audio_start_failure_and_device_audio_error_forwarding") {
            val cm = FakeConnectivityManager()
            val failingDriver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean = false
                override fun stop() {}
            }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:audio-fail",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = true,
                    audio = PiccoloAudioConfig(driverFactory = { failingDriver }),
                ),
                cm.context,
            )
            try {
                val callErrors = mutableListOf<CallEvent.Error>()
                val directErrors = mutableListOf<CallEvent.Error>()
                call.onCallEvent { if (it is CallEvent.Error) callErrors += it }
                val unsubErr = call.onError { directErrors += it }

                val future = call.joinAsync()
                checkEq(1, callErrors.size, "callListeners received audio_start_failed")
                checkEq("audio_start_failed", callErrors[0].code, "audio_start_failed code")
                checkEq("audio driver failed to start", callErrors[0].message, "audio_start_failed message")
                checkEq(callErrors, directErrors, "onError received audio_start_failed")
                checkTrue(future.isCompletedExceptionally, "joinAsync fails on audio_start_failed")
                checkTrue(cm.callbacks.isEmpty(), "failed audio startup must not start network monitoring")

                unsubErr()
            } finally {
                call.close()
            }

            // Runtime DeviceAudio error event forwards as CallEvent.Error("audio_error", msg).
            val am = AudioManager().apply { mode = AudioManager.MODE_NORMAL }
            val ctx = Context(am)
            val call2 = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:runtime-audio-err",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                ),
                context = ctx,
            )
            try {
                val errors = mutableListOf<CallEvent.Error>()
                call2.onError { errors += it }
                val devDriver = call2.audio.driver as DeviceAudioDriver
                devDriver.deviceAudio.onEvent?.invoke("error", mapOf("error" to "mic disconnected"))
                checkEq(1, errors.size, "runtime DeviceAudio error forwarded")
                checkEq("audio_error", errors[0].code, "audio_error code")
                checkEq("mic disconnected", errors[0].message, "audio_error message")
            } finally {
                call2.close()
            }
        }

        // 15. AudioRoute / setRoute and manageAudioFocus = false (Telecom coexistence) vs true.
        test("audio_route_and_manage_audio_focus") {
            val amManaged = AudioManager().apply { mode = AudioManager.MODE_NORMAL }
            AudioFaults.reset()
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = 0
            }
            val managed = DeviceAudio(Context(amManaged), io, manageAudioFocus = true)
            checkTrue(managed.start(), "managed DeviceAudio starts")
            checkEq(1, AudioFaults.focusRequests, "focus requested when manageAudioFocus=true")
            checkEq(AudioManager.AUDIOFOCUS_GAIN_TRANSIENT_EXCLUSIVE, AudioFaults.lastFocusGain, "exclusive transient focus gain")
            checkEq(AudioManager.MODE_IN_COMMUNICATION, amManaged.mode, "mode set to MODE_IN_COMMUNICATION")
            checkTrue(AudioFaults.activeCommDevices >= 1, "setCommunicationDevice called when managed")
            managed.stop()
            checkEq(1, AudioFaults.focusAbandoned, "focus abandoned on stop")
            checkEq(AudioManager.MODE_NORMAL, amManaged.mode, "mode restored on stop")
            checkTrue(AudioFaults.clearCommDeviceCalls >= 1, "clearCommunicationDevice called on stop")

            val amExternal = AudioManager().apply { mode = AudioManager.MODE_NORMAL }
            AudioFaults.reset()
            val unmanaged = DeviceAudio(Context(amExternal), io, manageAudioFocus = false)
            checkTrue(unmanaged.start(), "unmanaged DeviceAudio starts")
            checkEq(0, AudioFaults.focusRequests, "no focus request when manageAudioFocus=false")
            checkEq(0, AudioFaults.modeWrites, "am.mode untouched when manageAudioFocus=false")
            checkEq(0, AudioFaults.activeCommDevices, "setCommunicationDevice skipped when manageAudioFocus=false")
            unmanaged.preferredRoute = AudioRoute.EARPIECE
            checkEq(0, AudioFaults.activeCommDevices, "preferredRoute toggle skips setCommunicationDevice when unmanaged")
            unmanaged.stop()
            checkEq(0, AudioFaults.focusAbandoned, "no focus abandon when manageAudioFocus=false")
            checkEq(0, AudioFaults.modeWrites, "am.mode untouched on stop when manageAudioFocus=false")
            checkEq(0, AudioFaults.clearCommDeviceCalls, "clearCommunicationDevice skipped on stop when unmanaged")

            // Multi-device input/output listing, selecting by ID among 2+ headsets, setOutputMuted, setRoute.
            val spk = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_BUILTIN_SPEAKER, id = 10, productName = "Speaker")
            val ear = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_BUILTIN_EARPIECE, id = 11, productName = "Earpiece")
            val bt1 = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 20, productName = "Headset A")
            val bt2 = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 21, productName = "Headset B")
            val usbOut = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_USB_HEADSET, id = 30, productName = "USB DAC")
            val micBuiltin = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_BUILTIN_MIC, id = 40, productName = "Built-in Mic")
            val micBt2 = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 41, productName = "Headset B Mic")
            val amMulti = AudioManager().apply {
                mode = AudioManager.MODE_NORMAL
                availableCommunicationDevices = listOf(spk, ear, bt1, bt2, usbOut)
                inputDevices = arrayOf(micBuiltin, micBt2)
                outputDevices = arrayOf(spk, ear, bt1, bt2, usbOut)
            }
            AudioFaults.reset()
            val multiCall = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:multi-device",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(
                        startOutputMuted = false,
                        defaultRoute = AudioRoute.SPEAKER,
                        manageAudioFocus = true,
                    ),
                ),
                context = Context(amMulti),
            )
            try {
                checkEq(
                    listOf("40" to AudioRoute.UNKNOWN, "41" to AudioRoute.BLUETOOTH),
                    multiCall.audio.inputDevices.map { it.id to it.route },
                    "inputDevices lists all inputs with routes",
                )
                checkEq(
                    listOf(
                        "10" to AudioRoute.SPEAKER,
                        "11" to AudioRoute.EARPIECE,
                        "20" to AudioRoute.BLUETOOTH,
                        "21" to AudioRoute.BLUETOOTH,
                        "30" to AudioRoute.WIRED,
                    ),
                    multiCall.audio.outputDevices.map { it.id to it.route },
                    "outputDevices lists all outputs with routes",
                )
                checkTrue(multiCall.audio.inputDevices.all { it.kind == AudioDeviceKind.INPUT }, "input kind set")
                checkTrue(multiCall.audio.outputDevices.all { it.kind == AudioDeviceKind.OUTPUT }, "output kind set")

                // Pre-select input device before start; verify applied on start.
                multiCall.audio.setInputDevice("41")
                multiCall.audio.setOutputDevice("21") // Second Bluetooth headset
                val devDriver = multiCall.audio.driver as DeviceAudioDriver
                checkTrue(devDriver.start(), "multi-device start succeeds")
                checkEq(21, amMulti.communicationDevice?.id, "selected exact output device bt2 (id=21)")
                checkEq(41, AudioFaults.preferredInputDeviceId, "selected exact input device micBt2 (id=41)")

                // Switch to USB headset output by ID.
                multiCall.audio.setOutputDevice("30")
                checkEq(30, amMulti.communicationDevice?.id, "switched to exact output device usbOut (id=30)")

                // Clear output device restores automatic default (prefers external headset -> bt1 id=20).
                multiCall.audio.setOutputDevice(null)
                checkEq(20, amMulti.communicationDevice?.id, "null output device restores automatic default")

                // Clear input device restores default (null).
                multiCall.audio.setInputDevice(null)
                checkEq(null, AudioFaults.preferredInputDeviceId, "null input device restores default")

                // setOutputMuted toggles output mute cleanly.
                checkTrue(!multiCall.audio.isOutputMuted, "output starts unmuted")
                multiCall.audio.setOutputMuted(true)
                checkTrue(multiCall.audio.isOutputMuted && devDriver.outputMuted, "setOutputMuted(true) forwarded")
                multiCall.audio.setOutputMuted(false)
                checkTrue(!multiCall.audio.isOutputMuted && !devDriver.outputMuted, "setOutputMuted(false) forwarded")

                // setRoute shorthand clears explicit output device ID and overrides connected headsets.
                multiCall.audio.setOutputDevice("21")
                checkEq(21, amMulti.communicationDevice?.id, "explicit bt2 set before setRoute")
                multiCall.audio.setRoute(AudioRoute.WIRED)
                checkEq(AudioRoute.WIRED, multiCall.audio.preferredRoute, "setRoute updates preferredRoute")
                checkEq(30, amMulti.communicationDevice?.id, "setRoute(WIRED) selects USB headset")
                multiCall.audio.setRoute(AudioRoute.SPEAKER)
                checkEq(10, amMulti.communicationDevice?.id, "setRoute(SPEAKER) selects built-in speaker even with BT connected")
                multiCall.audio.setRoute(AudioRoute.EARPIECE)
                checkEq(11, amMulti.communicationDevice?.id, "setRoute(EARPIECE) selects built-in earpiece even with BT connected")
                multiCall.audio.setOutputDevice(null)
                checkEq(20, amMulti.communicationDevice?.id, "setOutputDevice(null) restores automatic external headset")

                devDriver.stop()
            } finally {
                multiCall.close()
            }

            // AudioRoute mapping + setRoute on mock driver.
            val mockDriver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean = true
                override fun stop() {}
            }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:route-test",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(driverFactory = { mockDriver }, manageAudioFocus = false),
                ),
            )
            try {
                checkEq(AudioRoute.SPEAKER, call.audio.route, "initial route is SPEAKER")
                call.audio.setRoute(AudioRoute.EARPIECE)
                checkEq(AudioRoute.EARPIECE, call.audio.route, "setRoute EARPIECE updates route")
                checkEq(AudioRoute.EARPIECE, mockDriver.preferredRoute, "EARPIECE sets preferredRoute")
                call.audio.setRoute(AudioRoute.BLUETOOTH)
                checkEq(AudioRoute.BLUETOOTH, call.audio.route, "setRoute BLUETOOTH updates route")
                call.audio.setRoute(AudioRoute.SPEAKER)
                checkEq(AudioRoute.SPEAKER, call.audio.route, "setRoute SPEAKER updates route")
                call.audio.setRoute(AudioRoute.WIRED)
                checkEq(AudioRoute.WIRED, call.audio.route, "setRoute WIRED updates route")
                call.audio.setRoute(AudioRoute.UNKNOWN)
                checkEq(AudioRoute.UNKNOWN, call.audio.route, "setRoute UNKNOWN updates route")
            } finally {
                call.close()
            }
        }

        // 16. AutoSubscribePolicy.Filter + per-participant local mute + dedup.
        test("auto_subscribe_filter_and_participant_mute") {
            fun makeParticipant(id: Int, session: String, userId: String) = Participant(
                participantId = id,
                backstage = false,
                userId = userId,
                sessionId = session,
                tracks = emptyList(),
                metadata = null,
            )

            val mockDriver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean = true
                override fun stop() {}
            }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:sub-filter",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    autoSubscribe = AutoSubscribePolicy.Filter { p -> p.userId.startsWith("vip-") },
                    audio = PiccoloAudioConfig(driverFactory = { mockDriver }),
                ),
            )
            try {
                val pSelf = makeParticipant(1, "sess-self", "vip-self")
                val pVip1 = makeParticipant(2, "sess-vip1", "vip-alice")
                val pVip2 = makeParticipant(3, "sess-vip2", "vip-bob")
                val pOther = makeParticipant(4, "sess-other", "guest-charlie")

                call.handleEvent(
                    CallEvent.Attached(
                        sessionId = "sess-self",
                        selfParticipantId = 1,
                        epoch = 1,
                        startedAtUnix = 0,
                        e2eeEnabled = false,
                        generation = 1,
                        url = "wss://sfu.example:4433",
                        transport = "quic",
                        mediaCapable = true,
                        rawJson = "{}",
                    ),
                )
                val state = CallState(
                    epoch = 1,
                    version = 1,
                    truncated = false,
                    total = 4,
                    anonymous = 0,
                    pins = emptyList(),
                    participants = listOf(pSelf, pVip2, pOther, pVip1),
                )
                call.handleEvent(CallEvent.StateUpdated(state))
                call.awaitSubscriptionsForTest()
                checkEq(
                    listOf("sess-vip1", "sess-vip2"),
                    call.lastSubscribedTargetsForTest?.map { it.sessionId },
                    "Filter excludes self and non-matching users",
                )
                checkEq(1, call.subscribeCountForTest, "subscribed once on initial state")

                // Unchanged state must not re-invoke subscribe.
                call.handleEvent(CallEvent.StateUpdated(state))
                call.awaitSubscriptionsForTest()
                checkEq(1, call.subscribeCountForTest, "dedup skips unchanged subscription list")

                // Mute one VIP locally.
                call.audio.setParticipantMuted("sess-vip1", true)
                call.awaitSubscriptionsForTest()
                checkTrue(call.audio.isParticipantMuted("sess-vip1"), "participant marked muted")
                checkEq(
                    listOf("sess-vip2"),
                    call.lastSubscribedTargetsForTest?.map { it.sessionId },
                    "muted participant removed from subscriptions",
                )
                checkEq(2, call.subscribeCountForTest, "subscribe updated after mute")

                // Re-muting same participant is a no-op.
                call.audio.setParticipantMuted("sess-vip1", true)
                call.awaitSubscriptionsForTest()
                checkEq(2, call.subscribeCountForTest, "duplicate mute does not re-subscribe")

                // Unmute restores subscription.
                call.audio.setParticipantMuted("sess-vip1", false)
                call.awaitSubscriptionsForTest()
                checkTrue(!call.audio.isParticipantMuted("sess-vip1"), "participant marked unmuted")
                checkEq(
                    listOf("sess-vip1", "sess-vip2"),
                    call.lastSubscribedTargetsForTest?.map { it.sessionId },
                    "unmuted participant restored to subscriptions",
                )
                checkEq(3, call.subscribeCountForTest, "subscribe updated after unmute")
            } finally {
                call.close()
            }

            // AutoSubscribePolicy.None skips auto-subscribe, but still enforces setParticipantMuted.
            val noneCall = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:sub-none",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    autoSubscribe = AutoSubscribePolicy.None,
                    audio = PiccoloAudioConfig(driverFactory = { mockDriver }),
                ),
            )
            try {
                noneCall.handleEvent(
                    CallEvent.Attached(
                        sessionId = "sess-self",
                        selfParticipantId = 1,
                        epoch = 1,
                        startedAtUnix = 0,
                        e2eeEnabled = false,
                        generation = 1,
                        url = "wss://sfu.example:4433",
                        transport = "quic",
                        mediaCapable = true,
                        rawJson = "{}",
                    ),
                )
                noneCall.handleEvent(
                    CallEvent.StateUpdated(
                        CallState(
                            1,
                            1,
                            false,
                            2,
                            0,
                            emptyList(),
                            listOf(makeParticipant(2, "s2", "vip-a"), makeParticipant(3, "s3", "vip-b")),
                        ),
                    ),
                )
                noneCall.awaitSubscriptionsForTest()
                checkEq(0, noneCall.subscribeCountForTest, "AutoSubscribePolicy.None skips subscribe")

                noneCall.audio.setParticipantMuted("s2", true)
                noneCall.awaitSubscriptionsForTest()
                checkEq(0, noneCall.subscribeCountForTest, "AutoSubscribePolicy.None must not synthesize subscribe on mute")
                checkEq(null, noneCall.lastSubscribedTargetsForTest, "AutoSubscribePolicy.None must leave subscriptions untouched")
                checkTrue(noneCall.audio.isParticipantMuted("s2"), "local mute flag still set under AutoSubscribePolicy.None")
                checkEq(setOf("s2"), noneCall.audio.state.mutedParticipants, "mutedParticipants reflects local mute")
            } finally {
                noneCall.close()
            }
        }

        // 17. joinAsync(), unified state (onState, PiccoloCallState, AudioState), listeners, and call.stats.
        test("join_async_listeners_and_stats") {
            checkEq(ConnectionState.IDLE, ConnectionState.parse("idle"), "parse idle")
            checkEq(ConnectionState.CONNECTING, ConnectionState.parse("connecting"), "parse connecting")
            checkEq(ConnectionState.ATTACHED, ConnectionState.parse("attached"), "parse attached")
            checkEq(ConnectionState.HANDOVER, ConnectionState.parse("handover"), "parse handover")
            checkEq(ConnectionState.RECONNECTING, ConnectionState.parse("reconnecting"), "parse reconnecting")
            checkEq(ConnectionState.CLOSED, ConnectionState.parse("closed"), "parse closed")
            checkEq(ConnectionState.CLOSED, ConnectionState.parse("closing"), "parse closing")
            checkEq(TransportKind.QUIC, TransportKind.parseOrNull("quic"), "parse quic")
            checkEq(TransportKind.TCP, TransportKind.parseOrNull("tcp"), "parse tcp")
            checkEq(TransportKind.WS, TransportKind.parseOrNull("ws"), "parse ws")
            checkEq(TransportKind.WS, TransportKind.parseOrNull("wss"), "parse wss")
            checkEq(null, TransportKind.parseOrNull("unknown"), "parse unknown transport")

            val mockDriver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean = true
                override fun stop() {}
            }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:symmetry",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(driverFactory = { mockDriver }),
                ),
            )
            try {
                checkEq(
                    CallStats(
                        state = ConnectionState.IDLE,
                        transport = null,
                        generation = 0,
                        quality = ConnectionQuality.UNKNOWN,
                    ),
                    call.stats,
                    "initial stats before attach",
                )
                checkEq(ConnectionState.IDLE, call.connection, "initial connection is IDLE")
                checkEq(ConnectionState.IDLE, call.state.connection, "initial state.connection is IDLE")
                checkEq(null, call.state.grants, "initial grants null")

                val transitions = mutableListOf<Pair<ConnectionState, ConnectionState>>()
                val stateSnapshots = mutableListOf<PiccoloCallState>()
                val partUpdates = mutableListOf<List<Participant>>()
                val errors = mutableListOf<CallEvent.Error>()
                val unsubState = call.onStateChanged { from, to -> transitions += from to to }
                val unsubFullState = call.onState { stateSnapshots += it }
                val unsubParts = call.onParticipants { partUpdates += it }
                val unsubErr = call.onError { errors += it }

                val attachedFuture = call.joinAsync()
                checkTrue(!attachedFuture.isDone, "joinAsync pending before Attached")

                call.handleEvent(CallEvent.StateChanged("idle", "connecting", "{}"))
                val attachedEv = CallEvent.Attached(
                    sessionId = "s-ok",
                    selfParticipantId = 7,
                    epoch = 1,
                    startedAtUnix = 100,
                    e2eeEnabled = false,
                    generation = 2,
                    url = "wss://sfu.example:4433",
                    transport = "quic",
                    mediaCapable = true,
                    rawJson = "{}",
                )
                call.handleEvent(attachedEv)
                checkEq(attachedEv, attachedFuture.get(1, TimeUnit.SECONDS), "joinAsync completes with Attached")
                checkEq(
                    CallStats(
                        state = ConnectionState.ATTACHED,
                        transport = TransportKind.QUIC,
                        generation = 2,
                        quality = ConnectionQuality.GOOD,
                    ),
                    call.stats,
                    "stats reflect attached state",
                )
                checkEq(
                    listOf(
                        ConnectionState.IDLE to ConnectionState.CONNECTING,
                        ConnectionState.CONNECTING to ConnectionState.ATTACHED,
                    ),
                    transitions,
                    "onStateChanged fired with typed ConnectionState",
                )

                val remote = Participant(9, false, "u9", "s9", emptyList(), null)
                call.handleEvent(CallEvent.StateUpdated(CallState(1, 2, false, 1, 0, emptyList(), listOf(remote))))
                checkEq(1, partUpdates.size, "onParticipants fired")
                checkEq(listOf(remote), partUpdates[0], "onParticipants delivered participants")

                // Grants change updates both call.grants and call.audio.state.canPublish in one snapshot.
                val countBeforeGrants = stateSnapshots.size
                val granted = CallGrants(canPublishAudio = true, canPublishVideo = false, canScreenshare = false)
                call.handleEvent(CallEvent.GrantsChanged(granted))
                checkEq(countBeforeGrants + 1, stateSnapshots.size, "GrantsChanged emits single unified state snapshot")
                checkEq(granted, call.state.grants, "state.grants updated")
                checkTrue(call.state.audio.canPublish, "audio.state.canPublish updated in snapshot")
                checkTrue(!mockDriver.inputMuted, "grant unmutes driver")

                // GrantsChanged(false) -> GrantsChanged(true) mutes and unmutes driver & client cleanly.
                val revoked = CallGrants(canPublishAudio = false, canPublishVideo = false, canScreenshare = false)
                call.handleEvent(CallEvent.GrantsChanged(revoked))
                checkTrue(!call.audio.canPublish && mockDriver.inputMuted, "grant revoke mutes driver")
                call.handleEvent(CallEvent.GrantsChanged(granted))
                checkTrue(call.audio.canPublish && !mockDriver.inputMuted, "grant restore unmutes driver")

                // Handover and Reconnecting report POOR connection quality.
                call.handleEvent(CallEvent.StateChanged("attached", "handover", "{}"))
                checkEq(ConnectionQuality.POOR, call.stats.quality, "HANDOVER reports POOR quality")
                call.handleEvent(CallEvent.StateChanged("handover", "reconnecting", "{}"))
                checkEq(ConnectionQuality.POOR, call.stats.quality, "RECONNECTING reports POOR quality")
                call.handleEvent(CallEvent.StateChanged("reconnecting", "attached", "{}"))
                checkEq(ConnectionQuality.GOOD, call.stats.quality, "ATTACHED with transport restores GOOD quality")

                // Audio state mutations notify onState with immutable AudioState snapshots.
                call.audio.setMuted(true)
                checkTrue(stateSnapshots.last().audio.isMuted, "setMuted notified onState")
                call.audio.setOutputMuted(true)
                checkTrue(stateSnapshots.last().audio.isOutputMuted, "setOutputMuted notified onState")
                call.audio.setRoute(AudioRoute.EARPIECE)
                checkEq(AudioRoute.EARPIECE, stateSnapshots.last().audio.route, "setRoute notified onState")
                call.audio.setParticipantMuted("s9", true)
                checkEq(setOf("s9"), stateSnapshots.last().audio.mutedParticipants, "setParticipantMuted notified onState")
                // Earlier snapshot remains immutable.
                checkTrue(!stateSnapshots.first().audio.isMuted, "earlier snapshot unaffected by later mute")
                checkTrue(stateSnapshots.first().audio.mutedParticipants.isEmpty(), "earlier mutedParticipants unaffected")

                val errEv = CallEvent.Error("rate_limited", "slow down", "{}")
                call.handleEvent(errEv)
                checkEq(listOf(errEv), errors, "onError delivered CallEvent.Error")

                // Closed clears grants, participants, transport, generation, and mutedParticipants and notifies onState.
                call.handleEvent(CallEvent.Closed("leave", "{}"))
                val closedSnap = stateSnapshots.last()
                checkEq(ConnectionState.CLOSED, closedSnap.connection, "closed snapshot connection")
                checkEq(0, closedSnap.generation, "closed snapshot generation reset to 0")
                checkEq(0, call.generation, "closed generation reset to 0")
                checkEq(null, closedSnap.transport, "closed snapshot transport cleared")
                checkEq(null, closedSnap.grants, "closed snapshot grants cleared")
                checkTrue(closedSnap.participants.isEmpty(), "closed snapshot participants cleared")
                checkTrue(closedSnap.audio.mutedParticipants.isEmpty(), "closed snapshot mutedParticipants cleared")

                val countBeforeUnsub = stateSnapshots.size
                unsubState()
                unsubFullState()
                unsubParts()
                unsubErr()
                call.handleEvent(CallEvent.StateChanged("attached", "reconnecting", "{}"))
                checkEq(6, transitions.size, "unsubscribed onStateChanged not called")
                checkEq(countBeforeUnsub, stateSnapshots.size, "unsubscribed onState not called")
            } finally {
                call.close()
            }

            // joinAsync() fails exceptionally on Closed before attach.
            val callClosed = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:join-closed",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(driverFactory = { mockDriver }),
                ),
            )
            try {
                val closedFuture = callClosed.joinAsync()
                callClosed.handleEvent(CallEvent.Closed("rejected", "{}"))
                checkTrue(closedFuture.isCompletedExceptionally, "joinAsync fails on Closed before attach")
                expectThrows(java.util.concurrent.ExecutionException::class.java, "closed future throws ExecutionException") {
                    closedFuture.get(1, TimeUnit.SECONDS)
                }
            } finally {
                callClosed.close()
            }
        }

        // 18. Built-in hardware AEC toggle (DeviceAudio) and setProcessor capture-only tap wrapping.
        test("echo_cancellation_and_capture_processor") {
            AudioEffectFaults.reset()
            val am = AudioManager().apply { mode = AudioManager.MODE_NORMAL }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:aec-proc",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(echoCancellation = true),
                ),
                context = Context(am),
            )
            try {
                val devDriver = call.audio.driver as DeviceAudioDriver
                checkTrue(call.audio.isEchoCancellationEnabled, "AEC starts enabled by default")
                checkTrue(devDriver.deviceAudio.echoCancellation, "DeviceAudio AEC starts enabled")

                checkTrue(devDriver.deviceAudio.start(), "DeviceAudio starts with hardware AEC")
                checkTrue(devDriver.deviceAudio.aecActive, "hardware AEC active after start")

                call.audio.setEchoCancellation(false)
                checkTrue(!call.audio.isEchoCancellationEnabled, "setEchoCancellation(false) updates flag")
                checkTrue(!devDriver.deviceAudio.aecActive, "hardware AEC disabled live without restart")

                call.audio.setEchoCancellation(true)
                checkTrue(call.audio.isEchoCancellationEnabled, "setEchoCancellation(true) updates flag")
                checkTrue(devDriver.deviceAudio.aecActive, "hardware AEC re-enabled live without restart")
                devDriver.deviceAudio.stop()

                var captureCalls = 0
                var lastSampleRate = -1
                var lastLen = -1
                call.audio.setProcessor { pcm, sampleRate ->
                    captureCalls++
                    lastSampleRate = sampleRate
                    lastLen = pcm.size
                    for (i in pcm.indices) pcm[i] = pcm[i] * 2f
                }
                val tap = devDriver.deviceAudio.tap
                checkTrue(tap != null, "setProcessor installs DeviceAudio.tap")

                val captureBuf = floatArrayOf(0.25f, -0.5f)
                tap!!.process(render = false, pcm = captureBuf, n = captureBuf.size)
                checkEq(1, captureCalls, "capture frame invokes processor")
                checkEq(DeviceAudio.RATE, lastSampleRate, "processor receives DeviceAudio.RATE")
                checkEq(2, lastLen, "full capture frame passes buffer length")
                checkEq(0.5f, captureBuf[0], "capture frame sample 0 processed")
                checkEq(-1.0f, captureBuf[1], "capture frame sample 1 processed")

                val partialBuf = floatArrayOf(0.25f, -0.5f, 0.75f, -0.75f)
                tap.process(render = false, pcm = partialBuf, n = 2)
                checkEq(2, captureCalls, "partial capture frame invokes processor")
                checkEq(DeviceAudio.RATE, lastSampleRate, "partial capture frame receives DeviceAudio.RATE")
                checkEq(2, lastLen, "partial capture frame slices to n")
                checkEq(0.5f, partialBuf[0], "partial sample 0 processed and copied back")
                checkEq(-1.0f, partialBuf[1], "partial sample 1 processed and copied back")
                checkEq(0.75f, partialBuf[2], "tail sample 2 untouched")
                checkEq(-0.75f, partialBuf[3], "tail sample 3 untouched")

                val renderBuf = floatArrayOf(0.25f, -0.5f)
                tap.process(render = true, pcm = renderBuf, n = renderBuf.size)
                checkEq(2, captureCalls, "render frame skips processor")
                checkEq(0.25f, renderBuf[0], "render frame sample 0 untouched")
                checkEq(-0.5f, renderBuf[1], "render frame sample 1 untouched")

                call.audio.setProcessor(null)
                checkEq(null, devDriver.deviceAudio.tap, "setProcessor(null) clears DeviceAudio.tap")

                AudioEffectFaults.aecAvailable = false
                call.audio.setEchoCancellation(true)
                checkTrue(devDriver.deviceAudio.start(), "DeviceAudio starts with software AEC fallback")
                checkTrue(!devDriver.deviceAudio.aecActive, "hardware AEC unavailable")
                checkTrue(devDriver.deviceAudio.softwareAecActive, "software AEC fallback active when hardware AEC unavailable")

                call.audio.setEchoCancellation(false)
                checkTrue(!devDriver.deviceAudio.softwareAecActive, "software AEC disabled live without restart")

                call.audio.setEchoCancellation(true)
                checkTrue(devDriver.deviceAudio.softwareAecActive, "software AEC re-enabled live without restart")
                devDriver.deviceAudio.stop()
                checkTrue(!devDriver.deviceAudio.softwareAecActive, "software AEC cleared on stop")
            } finally {
                call.close()
                AudioEffectFaults.reset()
            }
        }

        // 19. Direct ByteBuffer zero-copy capture/render roundtrip and bounds validation.
        test("direct_buffer_capture_render_and_bounds") {
            val client = newClient()
            try {
                val direct = ByteBuffer.allocateDirect(480 * 4).order(ByteOrder.nativeOrder())
                val floats = direct.asFloatBuffer()
                for (i in 0 until 480) floats.put(i, 0.25f)
                checkEq(480, client.pushCaptureDirect(direct, 480), "valid pushCaptureDirect")
                checkEq(0, client.pushCaptureDirect(direct, 0), "zero-length pushCaptureDirect")

                for (i in 0 until 480) floats.put(i, 1.0f)
                checkEq(0, client.pullRenderDirect(direct, 480), "valid pullRenderDirect before media")
                checkEq(0.0f, floats.get(0), "pullRenderDirect zeroes output when empty")

                val heap = ByteBuffer.allocate(480 * 4)
                expectThrows(IllegalArgumentException::class.java, "heap ByteBuffer rejected for capture") {
                    client.pushCaptureDirect(heap, 480)
                }
                expectThrows(IllegalArgumentException::class.java, "heap ByteBuffer rejected for render") {
                    client.pullRenderDirect(heap, 480)
                }
                expectThrows(IndexOutOfBoundsException::class.java, "direct capture n < 0") {
                    client.pushCaptureDirect(direct, -1)
                }
                expectThrows(IndexOutOfBoundsException::class.java, "direct capture n*4 > cap") {
                    client.pushCaptureDirect(direct, 481)
                }
                expectThrows(IndexOutOfBoundsException::class.java, "direct render n < 0") {
                    client.pullRenderDirect(direct, -1)
                }
                expectThrows(IndexOutOfBoundsException::class.java, "direct render n*4 > cap") {
                    client.pullRenderDirect(direct, 481)
                }
            } finally {
                client.close()
            }
        }

        // Capture overflow via pushCaptureDirect takes only what fits, then nothing.
        test("direct_buffer_capture_overflow_takes_what_fits") {
            val client = newClient()
            try {
                val direct = ByteBuffer.allocateDirect(480 * 4).order(ByteOrder.nativeOrder())
                val floats = direct.asFloatBuffer()
                for (i in 0 until 480) floats.put(i, 0.1f)
                var sawOverflow = false
                for (i in 0 until 100) {
                    val taken = client.pushCaptureDirect(direct, 480)
                    if (taken < 480) {
                        sawOverflow = true
                        break
                    }
                }
                checkTrue(sawOverflow, "capture ring should overflow after repeated pushes")
                checkEq(0, client.pushCaptureDirect(direct, 480), "a full capture ring takes nothing")
            } finally {
                client.close()
            }
        }

        // 20. PiccoloCall clears pending subscriptions on RECONNECTING and shuts down subExecutor on Closed.
        test("call_reconnecting_clears_pending_and_closed_shuts_down_executor") {
            val mockDriver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override val levels: AudioLevels? = null
                override fun start() = true
                override fun stop() {}
            }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:sub-lifecycle",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(driverFactory = { mockDriver }),
                ),
            )
            try {
                call.handleEvent(
                    CallEvent.Attached(
                        sessionId = "sess-self",
                        selfParticipantId = 1,
                        epoch = 1,
                        startedAtUnix = 0,
                        e2eeEnabled = false,
                        generation = 1,
                        url = "wss://sfu.example:4433",
                        transport = "quic",
                        mediaCapable = true,
                        rawJson = "{}",
                    ),
                )
                call.handleEvent(CallEvent.StateChanged("attached", "reconnecting", "{}"))
                checkEq(ConnectionState.RECONNECTING, call.connection, "connection is RECONNECTING")
                call.handleEvent(CallEvent.Closed("leave", "{}"))
                checkEq(ConnectionState.CLOSED, call.connection, "connection is CLOSED")
                call.awaitSubscriptionsForTest()
            } finally {
                call.close()
            }
        }

        // RED/RTX config defaults ON and opt-out round-trip through real JNI.
        test("red_rtx_config_defaults_and_opt_out") {
            val defaultAudio = PiccoloAudioConfig()
            checkTrue(defaultAudio.red, "PiccoloAudioConfig.red defaults to true")
            checkTrue(defaultAudio.rtx, "PiccoloAudioConfig.rtx defaults to true")

            val defaultClientCfg = PiccoloConfig(
                url = "wss://sfu.example:4433",
                callCid = "default:red-rtx-default",
            )
            checkTrue(defaultClientCfg.red, "PiccoloConfig.red defaults to true")
            checkTrue(defaultClientCfg.rtx, "PiccoloConfig.rtx defaults to true")

            val callDefault = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:red-rtx-on",
                    auth = PiccoloAuth.token("dummy-jwt"),
                    watchNetwork = false,
                ),
            )
            try {
                checkTrue(callDefault.client.currentHandleForTest() != 0L, "default RED/RTX handle created")
            } finally {
                callDefault.close()
            }

            val optOutAudio = PiccoloAudioConfig(red = false, rtx = false)
            checkTrue(!optOutAudio.red, "PiccoloAudioConfig.red opt-out is false")
            checkTrue(!optOutAudio.rtx, "PiccoloAudioConfig.rtx opt-out is false")

            val callOptOut = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:red-rtx-off",
                    auth = PiccoloAuth.token("dummy-jwt"),
                    watchNetwork = false,
                    audio = optOutAudio,
                ),
            )
            try {
                checkTrue(callOptOut.client.currentHandleForTest() != 0L, "opt-out RED/RTX handle created")
            } finally {
                callOptOut.close()
            }
        }

        // allowCrossHostMigrate default/opt-in and native setParticipantMuted JNI wiring.
        test("cross_host_migrate_config_and_native_participant_mute") {
            val defaultClientCfg = PiccoloConfig(
                url = "wss://sfu.example:4433",
                callCid = "default:mig-default",
            )
            checkTrue(!defaultClientCfg.allowCrossHostMigrate, "PiccoloConfig.allowCrossHostMigrate defaults to false")

            val defaultCallCfg = PiccoloCallConfig(
                url = "wss://sfu.example:4433",
                callCid = "default:mig-default",
                auth = PiccoloAuth.token("dummy-jwt"),
                watchNetwork = false,
            )
            checkTrue(!defaultCallCfg.allowCrossHostMigrate, "PiccoloCallConfig.allowCrossHostMigrate defaults to false")
            val optInCallCfg = defaultCallCfg.copy(allowCrossHostMigrate = true)
            checkTrue(defaultCallCfg != optInCallCfg, "allowCrossHostMigrate participates in equals")

            val call = PiccoloCall(optInCallCfg.copy(autoSubscribe = AutoSubscribePolicy.None))
            try {
                checkTrue(call.client.currentHandleForTest() != 0L, "opt-in cross-host handle created")
                call.client.setParticipantMuted("sess-remote-1", true)
                call.client.setParticipantMuted("", true)
                call.audio.setParticipantMuted("sess-remote-2", true)
                checkTrue(call.audio.isParticipantMuted("sess-remote-2"), "local mute tracked under AutoSubscribePolicy.None")
                val out = FloatArray(480) { 1f }
                checkEq(0, call.client.pullRender(out, 480), "muted call with no active remote audio pulls 0 samples")
                checkTrue(out.all { it == 0f }, "muted call pullRender outputs silence")
                call.audio.setParticipantMuted("sess-remote-2", false)
                checkTrue(!call.audio.isParticipantMuted("sess-remote-2"), "participant unmuted cleanly")
            } finally {
                call.close()
            }
            call.client.setParticipantMuted("sess-post-close", true)
        }

        // The Rust suites cover what the core does with each network signal. These two check that
        // Android delivers them.
        test("network_watcher_forwards_every_callback_as_is") {
            val cm = FakeConnectivityManager()
            val seen = mutableListOf<Triple<Boolean, String, String?>>()
            val watcher = NetworkWatcher(cm.context) { online, network, addresses ->
                seen += Triple(online, network, addresses)
            }
            checkTrue(cm.callbacks.isEmpty(), "nothing registered before start")
            watcher.start()
            watcher.start()
            checkEq(1, cm.callbacks.size, "start is idempotent")

            val wifi = Network()
            val cell = Network()
            val cb = cm.callbacks.single()
            cb.onAvailable(wifi)
            cb.onLinkPropertiesChanged(wifi, linkProperties("wlan0", "10.0.0.2", "fe80::1"))
            cb.onAvailable(cell)
            cb.onLost(wifi)
            cb.onLost(cell)
            checkEq(
                listOf(
                    Triple(true, wifi.toString(), null),
                    Triple(true, wifi.toString(), "wlan0,10.0.0.2,fe80:0:0:0:0:0:0:1"),
                    Triple(true, cell.toString(), null),
                    Triple(false, wifi.toString(), null),
                    Triple(false, cell.toString(), null),
                ),
                seen,
                "forwarded callbacks",
            )
            watcher.close()
            watcher.stop()
            checkTrue(cm.callbacks.isEmpty(), "unregistered once stopped")

            cm.failNext = true
            expectThrows(SecurityException::class.java, "a failed registration is reported") { watcher.start() }
            watcher.start()
            checkEq(1, cm.callbacks.size, "start works again after a failure")
            watcher.stop()
        }

        // Against a server that never answers. Every QUIC dial comes from a new UDP port.
        test("network_callbacks_reach_the_core_and_redial") {
            val server = DatagramSocket(0, InetAddress.getByName("127.0.0.1"))
            val dials = ConcurrentHashMap.newKeySet<Int>()
            Thread {
                val packet = DatagramPacket(ByteArray(1500), 1500)
                runCatching {
                    while (true) {
                        server.receive(packet)
                        dials += packet.port
                    }
                }
            }.apply { isDaemon = true }.start()
            val cm = FakeConnectivityManager()
            val client = newClient(url = "wss://127.0.0.1:${server.localPort}")
            val watcher = NetworkWatcher(cm.context, client)
            fun dialsAfter(signal: () -> Unit): Int {
                val before = dials.size
                signal()
                Thread.sleep(500)
                return dials.size - before
            }
            try {
                watcher.start()
                val cb = cm.callbacks.single()
                val wifi = Network()
                val cell = Network()
                cb.onAvailable(wifi)
                checkEq(1, dialsAfter { client.join() }, "join dials once")
                checkEq(0, dialsAfter { cb.onLinkPropertiesChanged(wifi, linkProperties("wlan0", "10.0.0.2")) }, "first addresses")
                checkEq(0, dialsAfter { cb.onLinkPropertiesChanged(wifi, linkProperties("wlan0", "10.0.0.2", "10.0.0.3")) }, "address added")
                checkEq(1, dialsAfter { cb.onLinkPropertiesChanged(wifi, linkProperties("wlan0", "10.0.0.3")) }, "address lost")
                checkEq(1, dialsAfter { cb.onAvailable(cell) }, "Wi-Fi to cellular")
                checkEq(0, dialsAfter { cb.onLost(wifi) }, "the old network going away")
                checkEq(0, dialsAfter { cb.onLost(cell) }, "offline")
                checkEq(1, dialsAfter { cb.onAvailable(cell) }, "back online")
                checkEq(1, dialsAfter { client.networkChanged() }, "networkChanged()")
                client.networkPath(true, null, null)
                client.close()
                checkEq(0, dialsAfter { cb.onAvailable(wifi) }, "a callback after close is ignored")
            } finally {
                watcher.close()
                client.close()
                server.close()
            }
        }

        test("device_audio_api_below_31_bt_sco_and_aec_fallback") {
            val prevSdk = Build.VERSION.SDK_INT
            Build.VERSION.SDK_INT = 30
            AudioFaults.reset()
            AudioEffectFaults.reset()
            AudioEffectFaults.aecAvailable = true
            AudioEffectFaults.refuseEnable = true
            val am = AudioManager()
            am.outputDevices = arrayOf(
                AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER),
                AudioDeviceInfo(AudioDeviceInfo.TYPE_BLUETOOTH_SCO),
            )
            val ctx = Context(audioManager = am)
            var swAecEnabled = false
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = n
                override fun setSoftwareAec(enabled: Boolean, delayMs: Int) {
                    swAecEnabled = enabled
                }
            }
            val da = DeviceAudio(ctx, io, voiceProcessing = true, manageAudioFocus = true)
            try {
                checkTrue(da.start(), "DeviceAudio starts on API 30")
                checkEq(1, AudioFaults.startBluetoothScoCalls, "BT SCO started on API 30")
                @Suppress("DEPRECATION")
                checkTrue(am.isBluetoothScoOn, "isBluetoothScoOn enabled on API 30")
                checkTrue(swAecEnabled, "software AEC active on startup when hw AEC refuses enable")
                da.echoCancellation = true
                checkTrue(da.softwareAecActive, "softwareAecActive stays true when hw AEC refuses enable")
                checkTrue(swAecEnabled, "software AEC stays enabled when hw AEC refuses enable")
                da.preferredRoute = AudioRoute.SPEAKER
                checkEq(1, AudioFaults.stopBluetoothScoCalls, "BT SCO stopped when switching to speaker")
                @Suppress("DEPRECATION")
                checkTrue(!am.isBluetoothScoOn, "isBluetoothScoOn cleared on speaker")
                da.preferredRoute = AudioRoute.BLUETOOTH
                checkEq(2, AudioFaults.startBluetoothScoCalls, "BT SCO restarted for BLUETOOTH route")
            } finally {
                da.stop()
                Build.VERSION.SDK_INT = prevSdk
            }
            checkEq(2, AudioFaults.stopBluetoothScoCalls, "BT SCO stopped on teardown")
            @Suppress("DEPRECATION")
            checkTrue(!am.isBluetoothScoOn, "isBluetoothScoOn cleared on teardown")
        }

        test("piccolo_call_leave_closes_client_when_driver_stop_throws") {
            val driver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean = true
                override fun stop() {
                    throw IllegalStateException("driver stop boom")
                }
            }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://127.0.0.1:4433",
                    callCid = "default:stop-throws",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(driverFactory = { driver }),
                ),
            )
            expectThrows(IllegalStateException::class.java, "driver stop exception propagates") {
                call.leave()
            }
            checkEq(0L, call.client.currentHandleForTest(), "client handle destroyed even when driver stop throws")
        }

        test("piccolo_call_duplicate_join_async_returns_cached_attached") {
            val driver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean = true
                override fun stop() {}
            }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://127.0.0.1:4433",
                    callCid = "default:dup-join",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(driverFactory = { driver }),
                ),
            )
            try {
                val attached = CallEvent.Attached(
                    sessionId = "s-1",
                    selfParticipantId = 1,
                    epoch = 1,
                    startedAtUnix = 100,
                    e2eeEnabled = false,
                    generation = 1,
                    url = "wss://127.0.0.1:4433",
                    transport = "quic",
                    mediaCapable = true,
                    rawJson = "{}",
                )
                call.handleEvent(attached)
                val fut = call.joinAsync()
                checkTrue(fut.isDone, "duplicate joinAsync completes immediately when ATTACHED")
                checkEq(attached, fut.get(1, TimeUnit.SECONDS), "duplicate joinAsync returns cached Attached")
            } finally {
                call.close()
            }
        }

        test("piccolo_call_auto_subscribe_capped_at_256") {
            val driver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var preferredRoute = AudioRoute.SPEAKER
                override val levels: AudioLevels? = null
                override fun start(): Boolean = true
                override fun stop() {}
            }
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://127.0.0.1:4433",
                    callCid = "default:cap-256",
                    auth = PiccoloAuth.token("tok"),
                    watchNetwork = false,
                    audio = PiccoloAudioConfig(driverFactory = { driver }),
                ),
            )
            try {
                val many = (1..260).map { i ->
                    Participant(
                        participantId = i + 1,
                        backstage = false,
                        userId = "u-$i",
                        sessionId = "sess-%03d".format(i),
                        tracks = emptyList(),
                        metadata = null,
                    )
                }
                call.handleEvent(
                    CallEvent.Attached(
                        sessionId = "self",
                        selfParticipantId = 1,
                        epoch = 1,
                        startedAtUnix = 100,
                        e2eeEnabled = false,
                        generation = 1,
                        url = "wss://127.0.0.1:4433",
                        transport = "quic",
                        mediaCapable = true,
                        rawJson = "{}",
                    ),
                )
                call.handleEvent(
                    CallEvent.StateUpdated(
                        CallState(
                            epoch = 1,
                            version = 1,
                            truncated = false,
                            total = many.size,
                            anonymous = 0,
                            pins = emptyList(),
                            participants = many,
                        ),
                    ),
                )
                call.awaitSubscriptionsForTest()
                val last = call.lastSubscribedTargetsForTest
                checkTrue(last != null && last.size == 256, "auto-subscribe capped at 256 (got ${last?.size})")
                Looper.getMainLooper().drainAll()
            } finally {
                call.close()
            }
        }

        test("piccolo_client_custom_event_does_not_evict_only_snapshot") {
            Looper.getMainLooper().clear()
            val client = newClient(url = "wss://127.0.0.1:4433")
            try {
                val seen = mutableListOf<CallEvent>()
                client.listener = PiccoloClient.Listener { seen += it }
                val handle = client.currentHandleForTest()
                val gen = client.currentLifecycleGenForTest()
                // Fill queue with 1 StateUpdated snapshot + 255 Critical GrantsChanged events.
                client.dispatchEvent(handle, gen, """{"type":"state_delta","is_snapshot":true}""")
                repeat(255) {
                    client.dispatchEvent(handle, gen, """{"type":"session_update","grants":{"can_publish_audio":true}}""")
                }
                // Overflowing CustomEvent must not evict the only pending StateUpdated.
                client.dispatchEvent(handle, gen, """{"type":"custom_event","name":"spam","data_b64":""}""")
                Looper.getMainLooper().drainAll()
                checkTrue(seen.any { it is CallEvent.StateUpdated }, "StateUpdated preserved on custom event overflow")
                checkTrue(seen.none { it is CallEvent.CustomEvent }, "incoming custom event dropped when queue full of higher priority events")
            } finally {
                client.close()
            }
        }

        test("piccolo_config_dtx_and_max_retries_accepted") {
            val client = PiccoloClient(
                PiccoloConfig(
                    url = "wss://127.0.0.1:4433",
                    callCid = "default:jni-parity",
                    initialToken = "dummy-jwt",
                    publishAudio = true,
                    dtx = false,
                    maxRetries = 5,
                ),
            )
            client.close()
            val callCfg = PiccoloCallConfig(
                url = "wss://127.0.0.1:4433",
                callCid = "default:jni-parity",
                auth = PiccoloAuth.token("dummy-jwt"),
                audio = PiccoloAudioConfig(dtx = false),
                maxRetries = 5,
            )
            checkEq(false, callCfg.audio.dtx, "PiccoloAudioConfig.dtx must be configurable")
            checkEq(5, callCfg.maxRetries, "PiccoloCallConfig.maxRetries must be configurable")
        }

        test("device_audio_ignores_initial_devices_added_and_focus_loss_mutes_capture") {
            val spk = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_BUILTIN_SPEAKER, id = 100, productName = "Speaker")
            val btExisting = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 101, productName = "BT Existing")
            val btNew = android.media.AudioDeviceInfo(android.media.AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 102, productName = "BT New")
            val am = AudioManager().apply {
                mode = AudioManager.MODE_NORMAL
                availableCommunicationDevices = listOf(spk, btExisting)
                outputDevices = arrayOf(spk, btExisting)
            }
            val sawNonZeroAfterFocusLoss = AtomicBoolean(false)
            val focusLostObserved = AtomicBoolean(false)
            val drainInFlightBlock = AtomicReference<CountDownLatch?>(null)
            val pushedAfterFocusLoss = CountDownLatch(2)
            AudioFaults.readReturnOverride = null
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int {
                    if (focusLostObserved.get()) {
                        for (i in 0 until n) {
                            if (pcm[i] != 0f) sawNonZeroAfterFocusLoss.set(true)
                        }
                        pushedAfterFocusLoss.countDown()
                    }
                    drainInFlightBlock.get()?.countDown()
                    return n
                }

                override fun pullRender(out: FloatArray, n: Int): Int = 0
            }
            val da = DeviceAudio(Context(am), io, manageAudioFocus = true)
            da.preferredRoute = AudioRoute.SPEAKER
            try {
                checkTrue(da.start(), "DeviceAudio starts")
                checkEq(100, am.communicationDevice?.id, "explicit speaker kept on start")
                val cb = am.lastCallback ?: throw AssertionError("expected AudioDeviceCallback registered")
                // Initial inventory delivery for already-present BT must not clear explicitRoute.
                cb.onAudioDevicesAdded(arrayOf(spk, btExisting))
                checkEq(100, am.communicationDevice?.id, "initial onAudioDevicesAdded must not override speaker")
                // Genuinely new external output clears explicitRoute and routes to it.
                am.availableCommunicationDevices = listOf(spk, btExisting, btNew)
                cb.onAudioDevicesAdded(arrayOf(btNew))
                checkEq(101, am.communicationDevice?.id, "new external output clears explicitRoute")

                // Focus loss zeroes capture buffer (including anything a tap might write).
                da.tap = AudioTap { render, pcm, n ->
                    if (!render) pcm.fill(0.5f, 0, n)
                }
                val focusListener = am.lastFocusListener ?: throw AssertionError("expected focus listener")
                focusListener.onAudioFocusChange(AudioManager.AUDIOFOCUS_LOSS_TRANSIENT)
                // Wait for any capture block already past the focusLost check to finish first.
                val drained = CountDownLatch(1)
                drainInFlightBlock.set(drained)
                checkTrue(drained.await(2, TimeUnit.SECONDS), "expected in-flight capture block to finish")
                focusLostObserved.set(true)
                checkTrue(pushedAfterFocusLoss.await(2, TimeUnit.SECONDS), "expected capture blocks after focus loss")
                checkTrue(!sawNonZeroAfterFocusLoss.get(), "capture buffer must be zeroed while focusLost is true")
            } finally {
                da.stop()
            }
        }

        test("device_audio_concurrent_start_stop_no_leak") {
            val am = AudioManager().apply { mode = AudioManager.MODE_NORMAL }
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = 0
            }
            val da = DeviceAudio(Context(am), io, manageAudioFocus = true)
            repeat(20) {
                val starter = Thread {
                    Looper.setMyLooperForTest(null)
                    da.start()
                }
                val stopper = Thread {
                    Looper.setMyLooperForTest(null)
                    da.stop()
                }
                starter.start()
                stopper.start()
                starter.join(3_000)
                stopper.join(3_000)
                checkTrue(!starter.isAlive, "starter thread exited on iteration $it")
                checkTrue(!stopper.isAlive, "stopper thread exited on iteration $it")
                da.stop()
                checkTrue(!da.running, "not running after stop")
                checkEq(AudioFaults.trackCreated, AudioFaults.trackReleased, "no AudioTrack leak on iteration $it")
                checkEq(AudioFaults.recordCreated, AudioFaults.recordReleased, "no AudioRecord leak on iteration $it")
                checkEq(AudioFaults.callbacksRegistered, AudioFaults.callbacksUnregistered, "no callback leak on iteration $it")
                checkEq(AudioFaults.focusRequests, AudioFaults.focusAbandoned, "no focus leak on iteration $it")
                checkEq(AudioManager.MODE_NORMAL, am.mode, "audio mode restored on iteration $it")
            }
        }

        test("device_audio_dead_object_racing_with_stop_never_resurrects") {
            val am = AudioManager().apply { mode = AudioManager.MODE_NORMAL }
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = 0
            }
            val da = DeviceAudio(Context(am), io, manageAudioFocus = true)
            val events = mutableListOf<String>()

            // Case 1: stop() called inside onEvent("error") before teardown/restart.
            val failOnce1 = AtomicBoolean(true)
            AudioFaults.readReturnOverride = {
                if (failOnce1.compareAndSet(true, false)) AudioRecord.ERROR_DEAD_OBJECT else 480
            }
            da.onEvent = { name, _ ->
                events += name
                if (name == "error") da.stop()
            }
            checkTrue(da.start(), "case 1 start succeeds")
            val d1 = System.currentTimeMillis() + 2_000
            while (System.currentTimeMillis() < d1 && Looper.getMainLooper().pendingCount() == 0) {
                Thread.sleep(5)
            }
            checkTrue(Looper.getMainLooper().pendingCount() > 0, "dead object callback queued")
            Looper.getMainLooper().drainAll()
            checkTrue(!da.running, "case 1 must remain stopped")
            checkEq(1, AudioFaults.trackCreated, "case 1 must not start replacement track")
            checkEq(1, AudioFaults.trackReleased, "case 1 track released")
            checkEq(1, AudioFaults.recordCreated, "case 1 must not start replacement record")
            checkEq(1, AudioFaults.recordReleased, "case 1 record released")
            checkEq(listOf("started", "error", "stopped"), events, "case 1 emits stopped exactly once")

            // Case 2: stop() races mid-restart during handleDeadObject's startInternal().
            AudioFaults.reset()
            events.clear()
            da.onEvent = { name, _ -> events += name }
            val failOnce2 = AtomicBoolean(true)
            AudioFaults.readReturnOverride = {
                if (failOnce2.compareAndSet(true, false)) AudioRecord.ERROR_DEAD_OBJECT else 480
            }
            checkTrue(da.start(), "case 2 start succeeds")
            val d2 = System.currentTimeMillis() + 2_000
            while (System.currentTimeMillis() < d2 && Looper.getMainLooper().pendingCount() == 0) {
                Thread.sleep(5)
            }
            checkTrue(Looper.getMainLooper().pendingCount() > 0, "case 2 dead object callback queued")
            AudioFaults.onTrackBuild = {
                AudioFaults.onTrackBuild = null
                da.stop()
            }
            Looper.getMainLooper().drainAll()
            checkTrue(!da.running, "case 2 must never resurrect via receive-only fallback")
            checkEq(2, AudioFaults.trackCreated, "case 2 aborted restart without receive-only fallback track")
            checkEq(AudioFaults.trackCreated, AudioFaults.trackReleased, "case 2 tracks released")
            checkEq(AudioFaults.recordCreated, AudioFaults.recordReleased, "case 2 records released")
            checkEq(AudioFaults.focusRequests, AudioFaults.focusAbandoned, "case 2 focus abandoned")
            checkEq(AudioManager.MODE_NORMAL, am.mode, "case 2 audio mode restored")
        }

        test("network_watcher_ignores_callbacks_when_stopped_and_filters_nulls") {
            val cm = FakeConnectivityManager()
            val seen = mutableListOf<Triple<Boolean, String, String?>>()
            val watcher = NetworkWatcher(cm.context) { online, network, addresses ->
                seen += Triple(online, network, addresses)
            }
            watcher.start()
            val cb = cm.callbacks.single()
            val net = Network()
            cb.onLinkPropertiesChanged(net, linkProperties("eth0", "10.0.0.1"))
            cb.onLinkPropertiesChanged(net, LinkProperties(interfaceName = null, linkAddresses = listOf(LinkAddress(InetAddress.getByName("10.0.0.2")))))
            watcher.stop()
            val countAfterStop = seen.size
            cb.onAvailable(net)
            cb.onLost(net)
            cb.onLinkPropertiesChanged(net, linkProperties("wlan0", "10.0.0.3"))
            checkEq(countAfterStop, seen.size, "callbacks after stop must be ignored")
            checkEq("eth0,10.0.0.1", seen[0].third, "non-null interfaceName included")
            checkEq("10.0.0.2", seen[1].third, "null interfaceName omitted")
        }

        test("audio_levels_jni_dispatch_coalesces_and_replaces_single_handler") {
            val call = PiccoloCall(
                PiccoloConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:levels-jni",
                    initialToken = "dummy-jwt",
                    publishAudio = true,
                ).let {
                    PiccoloCallConfig(
                        url = it.url,
                        callCid = it.callCid,
                        auth = PiccoloAuth.token("dummy-jwt"),
                        watchNetwork = false,
                    )
                },
            )
            try {
                val first = mutableListOf<List<ParticipantAudioLevel>>()
                val second = mutableListOf<List<ParticipantAudioLevel>>()
                call.setAudioLevelHandler(intervalMs = 100) { first += it }
                call.setAudioLevelHandler(intervalMs = 50) { second += it }

                // Negative / zero / valid interval calls must be safe under -Xcheck:jni.
                call.client.setAudioLevelIntervalMs(-5)
                call.client.setAudioLevelIntervalMs(100)

                val h = call.client.currentHandleForTest()
                val gen = call.client.currentLifecycleGenForTest()
                call.client.dispatchEvent(
                    h,
                    gen,
                    """{"type":"audio_levels","levels":[{"participant_id":2,"user_id":"u1","session_id":"s1","track_id":1,"ssrc":10,"level":0.0,"dbov":127,"is_speaking":false,"is_local":false,"from_extension":false}]}""",
                )
                call.client.dispatchEvent(
                    h,
                    gen,
                    """{"type":"audio_levels","levels":[{"participant_id":1,"user_id":"me","session_id":"s0","track_id":1,"ssrc":20,"level":0.8,"dbov":12,"is_speaking":true,"is_local":true,"from_extension":false}]}""",
                )
                Looper.getMainLooper().drainAll()
                checkEq(0, first.size, "previous handler must not receive levels")
                checkEq(1, second.size, "coalesced audio levels must deliver merged snapshot once")
                checkEq(2, second[0].size, "participant trailing zero preserved alongside local speaker")
                checkEq("me", second[0][0].userId, "highest level sorted first")
                checkEq(true, second[0][0].isLocal, "isLocal preserved")
                checkEq(true, second[0][0].isSpeaking, "isSpeaking preserved")
                checkEq(2, second[0][1].participantId, "trailing zero participant preserved")
                checkEq(0.0f, second[0][1].level, "trailing zero level preserved")
                checkEq(false, second[0][1].isSpeaking, "trailing zero isSpeaking preserved")

                call.setAudioLevelHandler(handler = null)
                call.client.dispatchEvent(
                    h,
                    gen,
                    """{"type":"audio_levels","levels":[{"participant_id":1,"user_id":"me","session_id":"s0","track_id":1,"ssrc":20,"level":0.9,"dbov":6,"is_speaking":true,"is_local":true,"from_extension":false}]}""",
                )
                Looper.getMainLooper().drainAll()
                checkEq(1, second.size, "clearing handler must stop delivery")

                // Concurrent enable/disable toggling ending with null leaves listener cleared.
                val threads = (0 until 4).map { id ->
                    Thread {
                        for (j in 0 until 25) {
                            if ((id + j) % 2 == 0) {
                                call.setAudioLevelHandler(intervalMs = 40) {}
                            } else {
                                call.setAudioLevelHandler(handler = null)
                            }
                        }
                    }.apply { start() }
                }
                threads.forEach { it.join() }
                call.setAudioLevelHandler(handler = null)
                checkEq(null, call.client.audioLevelListener, "listener must be null after final clear")
                call.client.dispatchEvent(
                    h,
                    gen,
                    """{"type":"audio_levels","levels":[{"participant_id":1,"user_id":"me","session_id":"s0","track_id":1,"ssrc":20,"level":0.9,"dbov":6,"is_speaking":true,"is_local":true,"from_extension":false}]}""",
                )
                Looper.getMainLooper().drainAll()
                checkEq(1, second.size, "no stale handler may receive levels after clear")

                // After terminal closed event, re-registration must be rejected.
                call.client.dispatchEvent(h, gen, """{"type":"closed","code":"leave"}""")
                call.setAudioLevelHandler(intervalMs = 50) { second += it }
                checkEq(null, call.client.audioLevelListener, "listener must remain null after closed")
                call.client.dispatchEvent(
                    h,
                    gen,
                    """{"type":"audio_levels","levels":[{"participant_id":1,"user_id":"me","session_id":"s0","track_id":1,"ssrc":20,"level":0.9,"dbov":6,"is_speaking":true,"is_local":true,"from_extension":false}]}""",
                )
                Looper.getMainLooper().drainAll()
                checkEq(1, second.size, "no levels may be delivered after terminal closed event")
            } finally {
                call.close()
            }
        }

        // P0: applyRoute catches exceptions and false return from setCommunicationDevice and legacy SCO APIs.
        test("device_audio_apply_route_recovers_from_comm_device_and_sco_errors") {
            val spk = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER, id = 301, productName = "Speaker")
            val ear = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_EARPIECE, id = 302, productName = "Earpiece")
            val bt = AudioDeviceInfo(AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 303, productName = "BT")
            val am = AudioManager().apply {
                mode = AudioManager.MODE_NORMAL
                availableCommunicationDevices = listOf(spk, ear)
                outputDevices = arrayOf(spk, ear)
            }
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = n
            }
            val da = DeviceAudio(Context(am), io, manageAudioFocus = true)
            try {
                // setCommunicationDevice returning false falls back to clearCommunicationDevice.
                AudioFaults.setCommDeviceReturnFalse = true
                checkTrue(da.start(), "start succeeds when setCommunicationDevice returns false")
                checkEq(1, AudioFaults.clearCommDeviceCalls, "clearCommunicationDevice called when set returns false")
                checkEq(null, am.communicationDevice, "communicationDevice cleared after false return")

                // setCommunicationDevice throwing IllegalArgumentException falls back to clearCommunicationDevice.
                AudioFaults.setCommDeviceReturnFalse = false
                AudioFaults.throwIllegalArgOnSetCommDevice = true
                da.preferredRoute = AudioRoute.EARPIECE
                checkEq(2, AudioFaults.clearCommDeviceCalls, "clearCommunicationDevice called on IllegalArgumentException")
            } finally {
                da.stop()
            }

            // API 24-30: startBluetoothSco / stopBluetoothSco throwing must not crash or leave isBluetoothScoOn true.
            val prevSdk = Build.VERSION.SDK_INT
            Build.VERSION.SDK_INT = 30
            AudioFaults.reset()
            val am30 = AudioManager().apply {
                outputDevices = arrayOf(spk, bt)
            }
            val da30 = DeviceAudio(Context(am30), io, manageAudioFocus = true)
            try {
                AudioFaults.throwOnStartBluetoothSco = true
                checkTrue(da30.start(), "start succeeds when startBluetoothSco throws")
                @Suppress("DEPRECATION")
                checkTrue(!am30.isBluetoothScoOn, "isBluetoothScoOn stays false when startBluetoothSco throws")

                // Now succeed start, then fail stopBluetoothSco on route switch and teardown.
                AudioFaults.throwOnStartBluetoothSco = false
                da30.preferredRoute = AudioRoute.BLUETOOTH
                @Suppress("DEPRECATION")
                checkTrue(am30.isBluetoothScoOn, "isBluetoothScoOn true after successful startBluetoothSco")
                AudioFaults.throwOnStopBluetoothSco = true
                da30.preferredRoute = AudioRoute.SPEAKER
                @Suppress("DEPRECATION")
                checkTrue(!am30.isBluetoothScoOn, "isBluetoothScoOn cleared even when stopBluetoothSco throws")
                @Suppress("DEPRECATION")
                checkTrue(am30.isSpeakerphoneOn, "speakerphone enabled after switching from BT with throwing stop")
            } finally {
                da30.stop()
                Build.VERSION.SDK_INT = prevSdk
            }
        }

        // P1: Input-only external devices (isSink = false) must not hijack explicit speaker/earpiece routes.
        test("device_audio_ignores_input_only_external_devices_in_callbacks") {
            val spk = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER, id = 401, productName = "Speaker")
            val btIn = AudioDeviceInfo(AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 402, productName = "BT Input", isSink = false)
            val btOut = AudioDeviceInfo(AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 403, productName = "BT Output", isSink = true)
            val am = AudioManager().apply {
                mode = AudioManager.MODE_NORMAL
                availableCommunicationDevices = listOf(spk)
                outputDevices = arrayOf(spk)
            }
            val events = mutableListOf<String>()
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = n
            }
            val da = DeviceAudio(Context(am), io, manageAudioFocus = true)
            da.onEvent = { name, _ -> events += name }
            da.preferredRoute = AudioRoute.SPEAKER
            try {
                checkTrue(da.start(), "DeviceAudio starts")
                checkEq(401, am.communicationDevice?.id, "speaker active on start")
                events.clear()

                val cb = am.lastCallback ?: throw AssertionError("expected AudioDeviceCallback")
                cb.onAudioDevicesAdded(arrayOf(btIn))
                checkEq(401, am.communicationDevice?.id, "input-only BT add must not override explicit speaker")
                checkTrue(events.isEmpty(), "input-only BT add must not emit route event, got $events")

                cb.onAudioDevicesRemoved(arrayOf(btIn))
                checkEq(401, am.communicationDevice?.id, "input-only BT remove must keep explicit speaker")
                checkTrue(events.isEmpty(), "input-only BT remove must not emit route event, got $events")

                am.availableCommunicationDevices = listOf(spk, btOut)
                cb.onAudioDevicesAdded(arrayOf(btOut))
                checkEq(403, am.communicationDevice?.id, "sink BT add clears explicit speaker and routes to BT")
                checkTrue("route" in events, "sink BT add emits route event")
            } finally {
                da.stop()
            }
        }

        // P1: Stale audio focus listener from a previous run cannot mute a new run; AUDIOFOCUS_GAIN restores mode and route.
        test("device_audio_fences_stale_focus_callbacks_and_restores_mode_and_route_on_gain") {
            val spk = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER, id = 501, productName = "Speaker")
            val am = AudioManager().apply {
                mode = AudioManager.MODE_NORMAL
                availableCommunicationDevices = listOf(spk)
                outputDevices = arrayOf(spk)
            }
            val focusEvents = mutableListOf<String>()
            val sawNonZeroOnRun2 = AtomicBoolean(false)
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int {
                    for (i in 0 until n) {
                        if (pcm[i] != 0f) sawNonZeroOnRun2.set(true)
                    }
                    return n
                }

                override fun pullRender(out: FloatArray, n: Int): Int = n
            }
            val da = DeviceAudio(Context(am), io, manageAudioFocus = true)
            da.tap = AudioTap { render, pcm, n ->
                if (!render) pcm.fill(0.25f, 0, n)
            }
            da.onEvent = { name, info ->
                if (name == "focus") focusEvents += info["focus"].toString()
            }
            try {
                checkTrue(da.start(), "run 1 starts")
                val staleListener = am.lastFocusListener ?: throw AssertionError("expected run 1 focus listener")
                da.stop()

                checkTrue(da.start(), "run 2 starts")
                val activeListener = am.lastFocusListener ?: throw AssertionError("expected run 2 focus listener")
                checkTrue(staleListener !== activeListener, "run 2 registers a distinct focus listener")

                staleListener.onAudioFocusChange(AudioManager.AUDIOFOCUS_LOSS_TRANSIENT)
                checkTrue(focusEvents.isEmpty(), "stale focus loss must be ignored")
                val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
                while (!sawNonZeroOnRun2.get() && System.nanoTime() < deadline) {
                    Thread.sleep(5)
                }
                checkTrue(sawNonZeroOnRun2.get(), "stale focus loss must not mute run 2 capture")

                activeListener.onAudioFocusChange(AudioManager.AUDIOFOCUS_LOSS_TRANSIENT)
                checkEq(listOf("lost"), focusEvents, "active focus loss delivered")

                am.mode = AudioManager.MODE_NORMAL
                am.communicationDevice = null
                activeListener.onAudioFocusChange(AudioManager.AUDIOFOCUS_GAIN)
                checkEq(listOf("lost", "gained"), focusEvents, "active focus gain delivered")
                checkEq(AudioManager.MODE_IN_COMMUNICATION, am.mode, "AUDIOFOCUS_GAIN restores MODE_IN_COMMUNICATION")
                checkEq(501, am.communicationDevice?.id, "AUDIOFOCUS_GAIN restores communication device route")
            } finally {
                da.stop()
            }
        }

        // P1: API 24-30 honors preferredOutputDeviceId and clears it when removed from GET_DEVICES_OUTPUTS.
        test("device_audio_api_below_31_honors_and_clears_preferred_output_device_id") {
            val prevSdk = Build.VERSION.SDK_INT
            Build.VERSION.SDK_INT = 30
            AudioFaults.reset()
            val spk = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER, id = 601, productName = "Speaker")
            val ear = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_EARPIECE, id = 602, productName = "Earpiece")
            val bt = AudioDeviceInfo(AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 603, productName = "BT")
            val am = AudioManager().apply {
                outputDevices = arrayOf(spk, ear, bt)
            }
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = n
            }
            val da = DeviceAudio(Context(am), io, manageAudioFocus = true)
            try {
                checkTrue(da.start(), "DeviceAudio starts on API 30")
                @Suppress("DEPRECATION")
                checkTrue(am.isBluetoothScoOn, "auto-routes to BT SCO on API 30")

                da.setOutputDevice("601")
                @Suppress("DEPRECATION")
                checkTrue(!am.isBluetoothScoOn, "selecting speaker id disables BT SCO")
                @Suppress("DEPRECATION")
                checkTrue(am.isSpeakerphoneOn, "selecting speaker id enables speakerphone")

                da.setOutputDevice("603")
                @Suppress("DEPRECATION")
                checkTrue(am.isBluetoothScoOn, "selecting BT id enables BT SCO")
                @Suppress("DEPRECATION")
                checkTrue(!am.isSpeakerphoneOn, "selecting BT id disables speakerphone")

                da.setOutputDevice("602")
                @Suppress("DEPRECATION")
                checkTrue(!am.isBluetoothScoOn, "selecting earpiece id disables BT SCO")
                @Suppress("DEPRECATION")
                checkTrue(!am.isSpeakerphoneOn, "selecting earpiece id disables speakerphone")

                da.setOutputDevice("603")
                @Suppress("DEPRECATION")
                checkTrue(am.isBluetoothScoOn, "re-selecting BT id enables BT SCO")
                am.outputDevices = arrayOf(spk, ear)
                val cb = am.lastCallback ?: throw AssertionError("expected AudioDeviceCallback")
                cb.onAudioDevicesRemoved(arrayOf(bt))
                checkEq(null, da.preferredOutputDeviceId, "removed preferredOutputDeviceId cleared on API 30")
                @Suppress("DEPRECATION")
                checkTrue(!am.isBluetoothScoOn, "BT SCO disabled after selected BT removed")
                @Suppress("DEPRECATION")
                checkTrue(am.isSpeakerphoneOn, "falls back to speaker after selected BT removed")
            } finally {
                da.stop()
                Build.VERSION.SDK_INT = prevSdk
            }
        }

        // P1: AudioRouting.OnRoutingChangedListener emits route on async HAL updates and is fenced after stop.
        test("device_audio_emits_route_on_audio_routing_changed_and_fences_after_stop") {
            val spk = AudioDeviceInfo(AudioDeviceInfo.TYPE_BUILTIN_SPEAKER, id = 701, productName = "Speaker")
            val am = AudioManager().apply {
                availableCommunicationDevices = listOf(spk)
                outputDevices = arrayOf(spk)
            }
            val routes = mutableListOf<String>()
            val io = object : AudioIO {
                override fun pushCapture(pcm: FloatArray, n: Int): Int = n
                override fun pullRender(out: FloatArray, n: Int): Int = n
            }
            val da = DeviceAudio(Context(am), io, manageAudioFocus = true)
            da.onEvent = { name, info ->
                if (name == "route") routes += info["route"].toString()
            }
            try {
                checkTrue(da.start(), "DeviceAudio starts")
                val track = AudioFaults.lastTrack ?: throw AssertionError("expected AudioTrack")
                checkEq(1, AudioFaults.routingListenersRegistered, "routing listener registered on start")
                val staleListener = track.routingListeners.single()

                routes.clear()
                track.routedDevice = AudioDeviceInfo(AudioDeviceInfo.TYPE_BLUETOOTH_SCO, id = 702)
                track.notifyRoutingChangedForTest()
                checkEq(1, routes.size, "route event emitted on AudioRouting change")
                checkTrue(routes[0].endsWith("BLUETOOTH_SCO"), "route reflects updated track routedDevice, got ${routes[0]}")

                da.stop()
                checkEq(1, AudioFaults.routingListenersUnregistered, "routing listener unregistered on stop")
                routes.clear()
                staleListener.onRoutingChanged(track)
                checkTrue(routes.isEmpty(), "stale routing callback after stop is ignored")

                checkTrue(da.start(), "DeviceAudio restarts")
                routes.clear()
                staleListener.onRoutingChanged(track)
                checkTrue(routes.isEmpty(), "stale routing callback from prior run is ignored during new run")
            } finally {
                da.stop()
            }
        }

        // P1: Background close() sees drainScheduled.get() and waits to bump lifecycleGen while drainPendingEvents is in-flight.
        test("piccolo_client_bg_close_preserves_in_flight_drained_closed_event") {
            val client = newClient()
            val h = client.currentHandleForTest()
            val gen = client.currentLifecycleGenForTest()
            val genDuringCallback = AtomicReference<Long?>(null)
            val closedDelivered = AtomicBoolean(false)
            client.listener = PiccoloClient.Listener { ev ->
                if (ev is CallEvent.Closed) {
                    closedDelivered.set(true)
                    // pendingEvents is now empty, while drainScheduled is still true.
                    val err = AtomicReference<Throwable?>(null)
                    val bg = Thread {
                        Looper.setMyLooperForTest(null)
                        try {
                            client.close()
                        } catch (t: Throwable) {
                            err.set(t)
                        }
                    }
                    bg.start()
                    bg.join(5_000)
                    checkEq(null, err.get(), "background close threw")
                    genDuringCallback.set(client.currentLifecycleGenForTest())
                }
            }
            client.dispatchEvent(h, gen, """{"type":"closed","code":"leave"}""")
            Looper.getMainLooper().drainAll()
            checkTrue(closedDelivered.get(), "Closed event delivered on main")
            checkEq(gen, genDuringCallback.get(), "lifecycleGen must not advance while drainPendingEvents is in-flight")
            checkTrue(client.currentLifecycleGenForTest() > gen, "lifecycleGen advances after finishClosedDrain completes")
        }

        // P1: Dropping an incoming StateUpdated under critical-queue saturation triggers stateResyncNeeded.
        test("piccolo_client_state_updated_dropped_under_critical_saturation_triggers_resync") {
            val client = newClient()
            try {
                var stateUpdatedCount = 0
                var grantsCount = 0
                client.listener = PiccoloClient.Listener { ev ->
                    when (ev) {
                        is CallEvent.GrantsChanged -> grantsCount++
                        is CallEvent.StateUpdated -> stateUpdatedCount++
                        else -> Unit
                    }
                }
                val h = client.currentHandleForTest()
                val gen = client.currentLifecycleGenForTest()
                repeat(256) {
                    client.dispatchEvent(
                        h,
                        gen,
                        """{"type":"session_update","grants":{"can_publish_audio":true,"can_publish_video":false,"can_screenshare":false}}""",
                    )
                }
                // Queue is full of 256 non-droppable/non-replaceable critical events; StateUpdated is dropped.
                client.dispatchEvent(h, gen, """{"type":"state_delta"}""")
                Looper.getMainLooper().drainAll()
                checkEq(256, grantsCount, "all 256 critical grants delivered")
                checkEq(1, stateUpdatedCount, "dropped StateUpdated triggers resync snapshot after drain")
            } finally {
                client.close()
            }
        }

        // P1: Server-initiated closed shuts down tokenExecutor immediately and closes PiccoloClient handle after callListeners.
        test("piccolo_client_closed_shuts_down_token_executor_and_call_closed_closes_client") {
            val call = PiccoloCall(
                PiccoloCallConfig(
                    url = "wss://sfu.example:4433",
                    callCid = "default:server-closed",
                    auth = PiccoloAuth.token("dummy-jwt"),
                    watchNetwork = false,
                ),
            )
            try {
                var sawClosedListener = false
                var handleDuringListener = 0L
                call.onCallEvent { ev ->
                    if (ev is CallEvent.Closed) {
                        sawClosedListener = true
                        handleDuringListener = call.client.currentHandleForTest()
                    }
                }
                val h = call.client.currentHandleForTest()
                val gen = call.client.currentLifecycleGenForTest()
                call.client.dispatchEvent(h, gen, """{"type":"closed","code":"kicked"}""")
                checkTrue(call.client.isTokenExecutorShutdownForTest(), "tokenExecutor shut down on closed dispatch")
                Looper.getMainLooper().drainAll()
                checkTrue(sawClosedListener, "call listener notified of Closed")
                checkTrue(handleDuringListener != 0L, "client handle still open while call listener runs")
                checkEq(0L, call.client.currentHandleForTest(), "client handle closed after CallEvent.Closed")
                checkEq(ConnectionState.CLOSED, call.connection, "call connection is CLOSED")
            } finally {
                call.close()
            }
        }

        // P1: NetworkWatcher emits offline baseline when activeNetwork is null on start (and not if registration fails).
        test("network_watcher_emits_offline_on_start_when_no_active_network") {
            val cm = FakeConnectivityManager().apply { activeNetwork = null }
            val seen = mutableListOf<Triple<Boolean, String, String?>>()
            val watcher = NetworkWatcher(cm.context) { online, network, addresses ->
                seen += Triple(online, network, addresses)
            }
            cm.failNext = true
            expectThrows(SecurityException::class.java, "registration failure propagates") { watcher.start() }
            checkTrue(seen.isEmpty(), "must not emit offline when registerDefaultNetworkCallback fails")

            watcher.start()
            checkEq(listOf(Triple(false, "", null)), seen, "offline baseline emitted on start when activeNetwork is null")
            val wifi = Network()
            cm.callbacks.single().onAvailable(wifi)
            checkEq(
                listOf(Triple(false, "", null), Triple(true, wifi.toString(), null)),
                seen,
                "first onAvailable follows offline baseline",
            )
            watcher.stop()
        }

        println("ALL $passed ANDROID JNI TESTS PASSED")
    }
}
