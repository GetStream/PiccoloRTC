package io.getstream.piccolo

import android.content.Context
import android.media.AudioFaults
import android.media.AudioManager
import android.media.AudioRecord
import android.media.AudioTrack
import android.media.audiofx.AudioEffectFaults
import android.os.Looper
import java.io.ByteArrayInputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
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

        // 12. A14: DeviceAudio stops cleanly on ERROR_DEAD_OBJECT instead of spinning forever.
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

            AudioFaults.readReturnOverride = { AudioRecord.ERROR_DEAD_OBJECT }
            checkTrue(da.start(), "start succeeds")
            val deadline = System.currentTimeMillis() + 2_000
            while (System.currentTimeMillis() < deadline && Looper.getMainLooper().pendingCount() == 0) {
                Thread.sleep(10)
            }
            Looper.getMainLooper().drainAll()
            checkTrue(!da.running, "DeviceAudio must stop on capture ERROR_DEAD_OBJECT")
            checkTrue("error" in events, "expected error event on ERROR_DEAD_OBJECT, got $events")
            checkTrue("stopped" in events, "expected stopped event on ERROR_DEAD_OBJECT, got $events")
            checkEq(AudioManager.MODE_NORMAL, am.mode, "mode restored after ERROR_DEAD_OBJECT")
            checkEq(AudioFaults.trackCreated, AudioFaults.trackReleased, "track released after ERROR_DEAD_OBJECT")
            checkEq(AudioFaults.recordCreated, AudioFaults.recordReleased, "record released after ERROR_DEAD_OBJECT")

            // Verify playout ERROR_DEAD_OBJECT also stops cleanly.
            AudioFaults.reset()
            events.clear()
            AudioFaults.writeReturnOverride = { AudioTrack.ERROR_DEAD_OBJECT }
            checkTrue(da.start(), "restart succeeds after dead object")
            val deadline2 = System.currentTimeMillis() + 2_000
            while (System.currentTimeMillis() < deadline2 && Looper.getMainLooper().pendingCount() == 0) {
                Thread.sleep(10)
            }
            Looper.getMainLooper().drainAll()
            checkTrue(!da.running, "DeviceAudio must stop on playout ERROR_DEAD_OBJECT")
            checkTrue("error" in events && "stopped" in events, "expected error+stopped on playout ERROR_DEAD_OBJECT, got $events")
        }

        // 13. PiccoloCall high-level wrapper: auth encoding, speaker mute/route, grants, remote mute, JSON events.
        test("piccolo_call_wrapper_and_audio_driver") {
            val jsonAuth = PiccoloAuth.Json(mapOf("user_id" to "droid", "roles" to listOf("speaker")))
            val parsedAuth = org.json.JSONObject(jsonAuth.resolveInitial()!!)
            checkEq("droid", parsedAuth.optString("user_id"), "auth user_id")
            checkEq("speaker", parsedAuth.optJSONArray("roles")?.optString(0), "auth role")
            checkEq("dyn-tok", PiccoloAuth.Dynamic { "dyn-tok" }.resolveInitial(), "dynamic auth")
            checkEq("raw-tok", PiccoloAuth.Token("raw-tok").resolveInitial(), "token auth")

            var started = 0
            var stopped = 0
            val mockDriver = object : PiccoloAudioDriver {
                override var inputMuted = false
                override var outputMuted = false
                override var speakerRoute = true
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
                        speakerEnabled = true,
                        speakerRoute = true,
                        driverFactory = { mockDriver },
                    ),
                ),
            )
            checkTrue(call.audio.driver === mockDriver, "driver escape hatch")
            checkTrue(call.audio.isSpeakerEnabled && !mockDriver.outputMuted, "speaker starts enabled")
            call.audio.setSpeaker(false)
            checkTrue(!call.audio.isSpeakerEnabled && mockDriver.outputMuted, "speaker mute forwarded")
            call.audio.setSpeakerRoute(false)
            checkTrue(!call.audio.isSpeakerRoute && !mockDriver.speakerRoute, "speaker route forwarded")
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
            checkEq("quic", call.transport, "attached transport")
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

            expectThrows(IllegalStateException::class.java, "send reliable before attach") {
                call.send("chat.message", mapOf("text" to "hi"))
            }
            expectThrows(IllegalStateException::class.java, "send unreliable before attach") {
                call.send("reaction.burst", mapOf("emoji" to "🔥"), reliable = false)
            }

            // Terminal Closed clears stale session identity and publish grant.
            call.client.dispatchEvent(h, gen, """{"type":"closed","code":"kicked"}""")
            Looper.getMainLooper().drainAll()
            checkEq("closed", call.state, "closed state")
            checkEq("", call.sessionId, "sessionId cleared on closed")
            checkEq(0, call.selfParticipantId, "selfParticipantId cleared on closed")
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

        println("ALL $passed ANDROID JNI TESTS PASSED")
    }
}
