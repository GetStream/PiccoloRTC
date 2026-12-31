package io.getstream.piccolo

import java.util.concurrent.ExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

// Reads private SDK state, so the AAR needs no test hooks.
private inline fun <reified T> Any.privateField(name: String): T =
    javaClass.getDeclaredField(name).run {
        isAccessible = true
        get(this@privateField) as T
    }

internal fun PiccoloClient.currentHandleForTest(): Long = privateField("handle")
internal fun PiccoloClient.currentLifecycleGenForTest(): Long =
    privateField<AtomicLong>("lifecycleGen").get()
internal fun PiccoloClient.isTokenExecutorShutdownForTest(): Boolean =
    privateField<ExecutorService>("tokenExecutor").isShutdown

internal val PiccoloCall.lastSubscribedTargetsForTest: List<SubscriptionTarget>?
    get() = privateField("lastSubscribedTargets")

/** Subscription changes scheduled so far; reconnecting and closing count as one each. */
internal val PiccoloCall.subscribeCountForTest: Int
    get() = privateField<Number>("subGen").toInt()

internal fun PiccoloCall.awaitSubscriptionsForTest() {
    val subLock = privateField<Any>("subLock")
    val executor = privateField<ExecutorService>("subExecutor")
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
    while (System.nanoTime() < deadline) {
        val idle = synchronized(subLock) {
            executor.isShutdown || privateField<Any?>("pendingSubscribedTargets") == null
        }
        if (idle) return
        Thread.sleep(1)
    }
}
