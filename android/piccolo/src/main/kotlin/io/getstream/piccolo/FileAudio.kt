package io.getstream.piccolo

import android.os.Process
import java.io.InputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Test driver instead of [DeviceAudio]: loops `samples` (48 kHz mono) into the call and
 * pulls (and discards) the playout, in 10 ms blocks paced by the monotonic clock. The
 * tap and levels work as with device audio. Use from one thread.
 */
class FileAudio(private val io: AudioIO, private val samples: FloatArray) {
    @Volatile var tap: AudioTap? = null
    @Volatile var inputMuted = false
    val levels = AudioLevels()
    @Volatile var running = false
        private set
    private var runToken: AtomicBoolean? = null
    private val threadsLock = Any()
    private val activeThreads = ArrayDeque<Thread>()

    fun start() {
        if (running || samples.isEmpty()) return
        val token = AtomicBoolean(true)
        runToken = token
        running = true
        val (worker, predecessors) = synchronized(threadsLock) {
            val prevs = activeThreads.filter { it.isAlive }
            val w = Thread({ loop(token, prevs) }, "piccolo-file-audio")
            activeThreads.addLast(w)
            w to prevs
        }
        worker.start()
    }

    fun stop() {
        val token = runToken
        runToken = null
        running = false
        token?.set(false)
        val snapshot = synchronized(threadsLock) { activeThreads.toList() }
        val deadlineNs = System.nanoTime() + 500_000_000L
        for (t in snapshot) {
            val remMs = (deadlineNs - System.nanoTime()) / 1_000_000L
            if (remMs <= 0L) break
            t.join(remMs)
        }
        for (t in snapshot) {
            if (t.isAlive) {
                t.interrupt()
            }
        }
    }

    private fun loop(token: AtomicBoolean, predecessors: List<Thread>) {
        try {
            // Wait for every still-alive predecessor worker before touching AudioIO,
            // guaranteeing zero concurrent workers even across rapid stop()/start() cycles.
            for (prev in predecessors) {
                while (prev.isAlive && token.get()) {
                    try {
                        prev.join(50)
                    } catch (_: InterruptedException) {
                        if (!token.get()) return
                    }
                }
            }
            if (!token.get()) return
            Process.setThreadPriority(Process.THREAD_PRIORITY_URGENT_AUDIO)
            val block = FloatArray(BLOCK)
            val out = FloatArray(BLOCK)
            var pos = 0
            val t0 = System.nanoTime()
            var k = 0L
            while (token.get()) {
                for (i in 0 until BLOCK) {
                    block[i] = if (inputMuted) 0f else samples[pos]
                    pos = (pos + 1) % samples.size
                }
                if (!inputMuted) tap?.process(false, block, BLOCK)
                levels.mic(block, BLOCK)
                io.pushCapture(block, BLOCK)
                if (!token.get()) break
                io.pullRender(out, BLOCK)
                tap?.process(true, out, BLOCK)
                levels.out(out, BLOCK)
                k++
                val wait = t0 + k * 10_000_000L - System.nanoTime()
                if (wait > 0) {
                    try {
                        Thread.sleep(wait / 1_000_000L, (wait % 1_000_000L).toInt())
                    } catch (_: InterruptedException) {
                        if (!token.get()) break
                    }
                }
            }
        } finally {
            val self = Thread.currentThread()
            synchronized(threadsLock) { activeThreads.remove(self) }
        }
    }

    companion object {
        private const val BLOCK = 480

        /**
         * Reads a mono 48 kHz WAV (16-bit PCM or 32-bit float) into floats. Throws on any
         * other format (no resampling here).
         */
        @JvmStatic
        fun readWav(input: InputStream): FloatArray {
            val bytes = input.readBytes()
            val b = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
            require(bytes.size >= 12 && String(bytes, 0, 4) == "RIFF" && String(bytes, 8, 4) == "WAVE") { "not a WAV file" }
            var off = 12
            var fmt = 0
            var channels = 0
            var rate = 0
            var bits = 0
            while (off + 8 <= bytes.size) {
                val id = String(bytes, off, 4)
                val len = b.getInt(off + 4)
                require(len >= 0) { "invalid WAV chunk length: $len" }
                val body = off + 8
                if (id == "fmt ") {
                    require(len >= 16 && body + 16 <= bytes.size) { "truncated WAV fmt chunk" }
                    fmt = b.getShort(body).toInt() and 0xffff
                    channels = b.getShort(body + 2).toInt()
                    rate = b.getInt(body + 4)
                    bits = b.getShort(body + 14).toInt()
                } else if (id == "data") {
                    require(channels == 1 && rate == 48_000) { "need mono 48 kHz, got $channels ch $rate Hz" }
                    val n = minOf(len, bytes.size - body)
                    return when {
                        fmt == 1 && bits == 16 -> FloatArray(n / 2) { b.getShort(body + 2 * it) / 32768f }
                        fmt == 3 && bits == 32 -> FloatArray(n / 4) { b.getFloat(body + 4 * it) }
                        else -> throw IllegalArgumentException("unsupported WAV format $fmt/$bits")
                    }
                }
                val next = body.toLong() + len.toLong() + (len and 1)
                if (next > bytes.size.toLong()) break
                off = next.toInt()
            }
            throw IllegalArgumentException("no data chunk")
        }
    }
}
