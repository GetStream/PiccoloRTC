import Foundation
import os
#if canImport(UIKit)
import UIKit
#endif

/// Tells the client when the app returns to the foreground, where its connection may have died
/// unnoticed. `PiccoloClient` watches the network path by itself, and the Rust core decides
/// what to do about either.
public final class NetworkWatcher: @unchecked Sendable {
    private weak var client: PiccoloClient?
    private let onNetworkChange: (@Sendable () -> Void)?
    private var lock = os_unfair_lock()
    private var observer: NSObjectProtocol?

    public init(client: PiccoloClient) {
        self.client = client
        self.onNetworkChange = nil
    }

    init(client: PiccoloClient, onNetworkChange: @escaping @Sendable () -> Void) {
        self.client = client
        self.onNetworkChange = onNetworkChange
    }

    deinit {
        stop()
    }

    /// Start observing (idempotent).
    public func start() {
        #if os(iOS) && canImport(UIKit)
        os_unfair_lock_lock(&lock)
        defer { os_unfair_lock_unlock(&lock) }
        guard observer == nil else { return }
        let onNetworkChange = self.onNetworkChange
        observer = NotificationCenter.default.addObserver(
            forName: UIApplication.willEnterForegroundNotification, object: nil, queue: nil
        ) { [weak client] _ in
            if let onNetworkChange {
                onNetworkChange()
            } else {
                client?.networkChanged()
            }
        }
        #endif
    }

    /// Stop observing (idempotent).
    public func stop() {
        os_unfair_lock_lock(&lock)
        let old = observer
        observer = nil
        os_unfair_lock_unlock(&lock)
        if let old {
            NotificationCenter.default.removeObserver(old)
        }
    }
}
