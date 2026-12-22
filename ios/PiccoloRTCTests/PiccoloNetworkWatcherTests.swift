import XCTest
@testable import PiccoloRTC

final class NetworkWatcherTests: XCTestCase {
    func testPathTransitionsIgnoreInitialAndDeduplicateSteadyState() {
        let watcher = NetworkWatcher(observeForeground: false, useSystemMonitor: false) {}
        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0"),
                       "must ignore snapshots while stopped")

        watcher.start()
        defer { watcher.stop() }

        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0"),
                       "initial satisfied snapshot must not trigger spurious networkChanged")
        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0"),
                       "duplicate satisfied snapshot must not re-fire")
        XCTAssertTrue(watcher.evaluatePathTransition(satisfied: true, fingerprint: "cellular:pdp_ip0"),
                      "interface switch Wi-Fi -> Cellular must fire")
        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: false, fingerprint: ""),
                       "transition to unsatisfied must not fire networkChanged")
        XCTAssertTrue(watcher.evaluatePathTransition(satisfied: true, fingerprint: "cellular:pdp_ip0"),
                      "recovery from unsatisfied -> satisfied must fire")

        watcher.stop()
        watcher.stop() // idempotent
        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0"),
                       "must ignore snapshots after stop()")
    }

    func testInitialUnsatisfiedThenSatisfiedFiresOnce() {
        let watcher = NetworkWatcher(observeForeground: false, useSystemMonitor: false) {}
        watcher.start()
        defer { watcher.stop() }

        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: false, fingerprint: ""))
        XCTAssertTrue(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0"))
        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0"))
    }

    func testStaleGenerationCallbackIgnoredAfterRestart() {
        let watcher = NetworkWatcher(observeForeground: false, useSystemMonitor: false) {}
        watcher.start()
        let oldGen = watcher.currentGeneration
        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0", expectedGen: oldGen))

        watcher.stop()
        watcher.start()
        defer { watcher.stop() }
        let newGen = watcher.currentGeneration
        XCTAssertNotEqual(oldGen, newGen)

        // Late callback from old session must NOT seed or trigger the restarted session.
        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: true, fingerprint: "cellular:pdp_ip0", expectedGen: oldGen))
        // First snapshot for the restarted session is still treated as initial (no spurious fire).
        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0", expectedGen: newGen))
        XCTAssertTrue(watcher.evaluatePathTransition(satisfied: true, fingerprint: "cellular:pdp_ip0", expectedGen: newGen))
    }

    func testClientWatcherSuppressesInternalMonitorAndCoalescesRapidChanges() throws {
        let client = try PiccoloClient(options: ClientOptions(transportMode: .tcp, allowCrossHostMigrate: true))
        let watcher = NetworkWatcher(client: client, observeForeground: false)
        watcher.start()
        let activeExp = expectation(description: "external watcher active")
        client.engineQueue.async {
            XCTAssertTrue(client.core.externalNetworkWatcherActive)
            activeExp.fulfill()
        }
        wait(for: [activeExp], timeout: 2.0)

        // Rapid back-to-back networkChanged() calls must coalesce within 200ms.
        client.networkChanged()
        let firstExp = expectation(description: "first timestamp recorded")
        var firstTs: UInt64 = 0
        client.engineQueue.async {
            firstTs = client.core.lastNetworkChangedNs
            firstExp.fulfill()
        }
        wait(for: [firstExp], timeout: 2.0)
        XCTAssertNotEqual(firstTs, 0)

        client.networkChanged()
        let secondExp = expectation(description: "second call coalesced")
        client.engineQueue.async {
            XCTAssertEqual(client.core.lastNetworkChangedNs, firstTs)
            secondExp.fulfill()
        }
        wait(for: [secondExp], timeout: 2.0)

        watcher.stop()
        let inactiveExp = expectation(description: "external watcher inactive")
        client.engineQueue.async {
            XCTAssertFalse(client.core.externalNetworkWatcherActive)
            inactiveExp.fulfill()
        }
        wait(for: [inactiveExp], timeout: 2.0)
    }
}
