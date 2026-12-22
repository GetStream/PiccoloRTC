package android.os

import java.util.ArrayDeque

object Build {
    object VERSION {
        @JvmField var SDK_INT: Int = 34
    }
}

object Process {
    const val THREAD_PRIORITY_URGENT_AUDIO = -19
    @JvmStatic fun setThreadPriority(priority: Int) {}
}

class Looper private constructor(val isMain: Boolean) {
    private val queue = ArrayDeque<Runnable>()

    fun enqueue(r: Runnable) {
        synchronized(queue) {
            queue.addLast(r)
        }
    }

    fun drainAll() {
        while (true) {
            val next = synchronized(queue) {
                if (queue.isEmpty()) null else queue.removeFirst()
            } ?: return
            next.run()
        }
    }

    fun pendingCount(): Int = synchronized(queue) { queue.size }

    fun clear() = synchronized(queue) { queue.clear() }

    companion object {
        private val mainLooper = Looper(true)
        private val current = ThreadLocal<Looper?>()

        init {
            current.set(mainLooper)
        }

        @JvmStatic fun getMainLooper(): Looper = mainLooper
        @JvmStatic fun myLooper(): Looper? = current.get()
        @JvmStatic fun setMyLooperForTest(looper: Looper?) { current.set(looper) }
    }
}

class Handler(private val looper: Looper) {
    fun post(r: Runnable): Boolean {
        looper.enqueue(r)
        return true
    }
}
