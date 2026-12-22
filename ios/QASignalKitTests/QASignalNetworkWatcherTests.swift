import XCTest
@testable import QuicAudioSignal

final class QASignalNetworkWatcherTests: XCTestCase {
    func testPathTransitionsIgnoreInitialAndDeduplicateSteadyState() {
        let watcher = QASignalNetworkWatcher(observeForeground: false, useSystemMonitor: false) {}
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
        let watcher = QASignalNetworkWatcher(observeForeground: false, useSystemMonitor: false) {}
        watcher.start()
        defer { watcher.stop() }

        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: false, fingerprint: ""))
        XCTAssertTrue(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0"))
        XCTAssertFalse(watcher.evaluatePathTransition(satisfied: true, fingerprint: "wifi:en0"))
    }

    func testStaleGenerationCallbackIgnoredAfterRestart() {
        let watcher = QASignalNetworkWatcher(observeForeground: false, useSystemMonitor: false) {}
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
}
