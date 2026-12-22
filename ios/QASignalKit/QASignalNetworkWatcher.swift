import Foundation
import Network
import os
#if canImport(UIKit)
import UIKit
#endif

/// Monitors network path transitions (Wi-Fi <-> Cellular, offline -> online, interface switches)
/// and optional foreground wakeups on iOS, triggering `onNetworkChanged` so Signal v2 performs
/// make-before-break migration or 1-RTT resume. Parity with Android's `NetworkWatcher`.
public final class QASignalNetworkWatcher: @unchecked Sendable {
    private let queue = DispatchQueue(label: "io.getstream.qasignal.netwatch")
    private let onNetworkChanged: @Sendable () -> Void
    private let observeForeground: Bool

    private var lock = os_unfair_lock()
    private var monitor: NWPathMonitor?
    private var foregroundObserver: NSObjectProtocol?
    private var running = false
    private var hasInitialPath = false
    private var lastSatisfied = false
    private var lastFingerprint = ""

    public init(observeForeground: Bool = true, onNetworkChanged: @escaping @Sendable () -> Void) {
        self.observeForeground = observeForeground
        self.onNetworkChanged = onNetworkChanged
    }

    public convenience init(client: QASignalClient, observeForeground: Bool = true) {
        self.init(observeForeground: observeForeground) { [weak client] in
            client?.networkChanged()
        }
    }

    deinit {
        stop()
    }

    /// Start monitoring path changes (idempotent). The initial path snapshot is recorded
    /// without firing `onNetworkChanged`.
    public func start() {
        os_unfair_lock_lock(&lock)
        if running {
            os_unfair_lock_unlock(&lock)
            return
        }
        running = true
        hasInitialPath = false
        lastSatisfied = false
        lastFingerprint = ""

        let m = NWPathMonitor()
        m.pathUpdateHandler = { [weak self] path in
            guard let self else { return }
            let satisfied = path.status == .satisfied
            let fp = Self.fingerprint(for: path)
            if self.evaluatePathTransition(satisfied: satisfied, fingerprint: fp) {
                self.onNetworkChanged()
            }
        }
        self.monitor = m

        #if os(iOS) && canImport(UIKit)
        var obs: NSObjectProtocol?
        if observeForeground {
            obs = NotificationCenter.default.addObserver(
                forName: UIApplication.willEnterForegroundNotification,
                object: nil,
                queue: nil
            ) { [weak self] _ in
                guard let self else { return }
                os_unfair_lock_lock(&self.lock)
                let isRunning = self.running
                os_unfair_lock_unlock(&self.lock)
                if isRunning {
                    self.onNetworkChanged()
                }
            }
        }
        self.foregroundObserver = obs
        #endif

        os_unfair_lock_unlock(&lock)
        m.start(queue: queue)
    }

    /// Stop monitoring path changes and remove notification observers (idempotent).
    public func stop() {
        os_unfair_lock_lock(&lock)
        running = false
        let m = monitor
        monitor = nil
        let obs = foregroundObserver
        foregroundObserver = nil
        os_unfair_lock_unlock(&lock)

        m?.cancel()
        if let obs {
            NotificationCenter.default.removeObserver(obs)
        }
    }

    /// Evaluate a path snapshot and return `true` iff `onNetworkChanged` should fire.
    /// - Ignores snapshots when stopped.
    /// - Records the initial snapshot without firing.
    /// - Fires on offline -> online or when a satisfied path's interface fingerprint changes.
    func evaluatePathTransition(satisfied: Bool, fingerprint: String) -> Bool {
        os_unfair_lock_lock(&lock)
        defer { os_unfair_lock_unlock(&lock) }
        guard running else { return false }
        if !hasInitialPath {
            hasInitialPath = true
            lastSatisfied = satisfied
            lastFingerprint = fingerprint
            return false
        }
        let changed: Bool
        if satisfied && !lastSatisfied {
            changed = true
        } else if satisfied && lastSatisfied && fingerprint != lastFingerprint {
            changed = true
        } else {
            changed = false
        }
        lastSatisfied = satisfied
        lastFingerprint = fingerprint
        return changed
    }

    private static func fingerprint(for path: NWPath) -> String {
        path.availableInterfaces
            .filter { path.usesInterfaceType($0.type) }
            .map { "\($0.type):\($0.name)" }
            .sorted()
            .joined(separator: ",")
    }
}
