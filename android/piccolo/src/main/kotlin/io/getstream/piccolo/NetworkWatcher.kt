package io.getstream.piccolo

import android.content.Context
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network

/**
 * Forwards default-network callbacks to the client. The Rust core decides what counts as a
 * change, and whether to migrate, redial, or wait for the network to come back.
 */
class NetworkWatcher internal constructor(
    context: Context,
    private val onPath: (online: Boolean, network: String, addresses: String?) -> Unit,
) : AutoCloseable {
    constructor(context: Context, client: PiccoloClient) : this(context, client::networkPath)

    private val cm = context.applicationContext.getSystemService(ConnectivityManager::class.java)
    private val lock = Any()
    private var started = false
    private val callback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            synchronized(lock) {
                if (!started) return
                onPath(true, network.toString(), null)
            }
        }

        override fun onLost(network: Network) {
            synchronized(lock) {
                if (!started) return
                onPath(false, network.toString(), null)
            }
        }

        // Always follows onAvailable for the same network.
        override fun onLinkPropertiesChanged(network: Network, lp: LinkProperties) {
            synchronized(lock) {
                if (!started) return
                val addresses = lp.linkAddresses.mapNotNull { it.address.hostAddress }
                onPath(true, network.toString(), (listOfNotNull(lp.interfaceName) + addresses).joinToString(","))
            }
        }
    }

    fun start() {
        synchronized(lock) {
            if (started) return
            started = true
            try {
                cm.registerDefaultNetworkCallback(callback)
                if (cm.activeNetwork == null) {
                    onPath(false, "", null)
                }
            } catch (t: Throwable) {
                started = false
                throw t
            }
        }
    }

    fun stop() {
        synchronized(lock) {
            if (!started) return
            started = false
            runCatching { cm.unregisterNetworkCallback(callback) }
        }
    }

    override fun close() = stop()
}
