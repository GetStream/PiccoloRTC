package android.net

import java.net.InetAddress

class LinkAddress(val address: InetAddress)

class LinkProperties(
    val interfaceName: String? = null,
    val linkAddresses: List<LinkAddress> = emptyList(),
)

open class Network

open class ConnectivityManager {
    open var activeNetwork: Network? = null

    open class NetworkCallback {
        open fun onAvailable(network: Network) {}
        open fun onLost(network: Network) {}
        open fun onLinkPropertiesChanged(network: Network, lp: LinkProperties) {}
    }

    open fun registerDefaultNetworkCallback(callback: NetworkCallback) {}
    open fun unregisterNetworkCallback(callback: NetworkCallback) {}
}
