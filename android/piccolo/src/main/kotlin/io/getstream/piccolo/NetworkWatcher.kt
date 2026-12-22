package io.getstream.piccolo

import android.content.Context
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network
import java.net.InetAddress

/**
 * Reports default-network changes (Wi-Fi to cellular, a VPN coming up, ...) to the
 * client, which then migrates or re-attaches: what the iOS host does with
 * `-networkChanged` from its path monitor. The first network seen is not a change.
 *
 * A change is a new default network, the default network coming back after it was
 * lost, or the default network losing an address or changing interface (a DHCP or
 * IPv6 renumbering keeps the same [Network]): an address the connection may be using
 * went away. Addresses that are only added (IPv6 privacy addresses) are not a change.
 */
class NetworkWatcher(context: Context, private val onNetworkChanged: () -> Unit) : AutoCloseable {
    constructor(context: Context, client: PiccoloClient) : this(context, client::networkChanged)

    private val cm = context.applicationContext.getSystemService(ConnectivityManager::class.java)
    // Callbacks run on one ConnectivityManager thread.
    @Volatile private var current: Network? = null
    @Volatile private var seen = false
    @Volatile private var started = false
    private var link: Pair<String?, Set<InetAddress>>? = null
    private val callback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            val changed = seen && network != current
            seen = true
            if (network != current) link = null
            current = network
            if (changed) onNetworkChanged()
        }

        override fun onLost(network: Network) {
            if (network == current) {
                current = null
                link = null
            }
        }

        override fun onLinkPropertiesChanged(network: Network, lp: LinkProperties) {
            if (network != current) return
            val now = lp.interfaceName to lp.linkAddresses
                .map { it.address }
                .filterNot { it.isLinkLocalAddress || it.isLoopbackAddress }
                .toSet()
            val before = link
            link = now
            if (before != null && (before.first != now.first || !now.second.containsAll(before.second))) {
                onNetworkChanged()
            }
        }
    }

    @Synchronized
    fun start() {
        if (started) return
        started = true
        try {
            cm.registerDefaultNetworkCallback(callback)
        } catch (t: Throwable) {
            started = false
            throw t
        }
    }

    @Synchronized
    fun stop() {
        if (!started) return
        started = false
        runCatching { cm.unregisterNetworkCallback(callback) }
    }

    override fun close() = stop()
}
