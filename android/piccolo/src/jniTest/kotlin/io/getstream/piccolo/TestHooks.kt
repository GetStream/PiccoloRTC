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

internal val PiccoloCall.lastSubscribedTargetsForTest: List<SubscriptionTarget>?
    get() = privateField("lastSubscribedTargets")

/** Subscription changes scheduled so far; reconnecting and closing count as one each. */
internal val PiccoloCall.subscribeCountForTest: Int
    get() = privateField<Number>("subGen").toInt()

internal fun PiccoloCall.awaitSubscriptionsForTest() {
    val executor = privateField<ExecutorService>("subExecutor")
    if (!executor.isShutdown) runCatching { executor.submit {}.get(2, TimeUnit.SECONDS) }
}
