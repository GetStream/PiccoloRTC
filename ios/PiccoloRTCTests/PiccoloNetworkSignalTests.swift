import Network
import UIKit
import XCTest
@testable import PiccoloRTC

/// The Rust suites cover what the core does with each signal. These check that iOS delivers them,
/// against a server that accepts TCP and never answers TLS, so a dial stays in flight.
final class PiccoloNetworkSignalTests: XCTestCase {
    private var listener: NWListener!
    private var client: PiccoloClient!

    override func setUp() async throws {
        listener = try NWListener(using: .tcp, on: .any)
        listener.newConnectionHandler = { $0.start(queue: .global()) }
        let ready = expectation(description: "listening")
        listener.stateUpdateHandler = { if case .ready = $0 { ready.fulfill() } }
        listener.start(queue: .global())
        await fulfillment(of: [ready], timeout: 5)

        client = try PiccoloClient(options: ClientOptions(transportMode: .tcp, attachTimeoutMs: 60_000))
        let port = try XCTUnwrap(listener.port).rawValue
        // Only the paths reported by the test count.
        onQueue { $0.stopPathMonitor() }
        onQueue { $0.onPath?(true, "en0") }
        try await client.join(url: "127.0.0.1:\(port)", callCID: "default:net", token: Data("t".utf8))
        // Past the window in which a younger dial is not restarted yet.
        try await Task.sleep(nanoseconds: 300_000_000)
    }

    override func tearDown() async throws {
        await client.leave()
        listener.cancel()
    }

    private func onQueue<T>(_ body: (PiccoloTransportManager) -> T) -> T {
        client.engineQueue.sync { body(client.core.transport) }
    }

    /// IDs of the open links. A redial closes one and opens the next.
    private var links: [UInt32] { onQueue { Array($0.links.keys) } }

    private func assertRedials(
        _ expected: Bool, within seconds: Double = 0.5, _ message: String, by signal: () -> Void
    ) async throws {
        let before = links
        XCTAssertEqual(before.count, 1)
        signal()
        try await Task.sleep(nanoseconds: UInt64(seconds * 1e9))
        XCTAssertEqual(links.count, 1, message)
        XCTAssertEqual(links != before, expected, message)
    }

    func testPathUpdatesReachTheCore() async throws {
        try await assertRedials(false, "same path") { onQueue { $0.onPath?(true, "en0") } }
        try await assertRedials(true, "Wi-Fi to cellular") { onQueue { $0.onPath?(true, "pdp_ip0") } }
        try await assertRedials(false, "offline") { onQueue { $0.onPath?(false, "") } }
        try await assertRedials(true, "back online") { onQueue { $0.onPath?(true, "pdp_ip0") } }
    }

    func testBetterPathReachesTheCore() async throws {
        try await assertRedials(true, "better path") { onQueue { $0.onBetterPath?() } }
    }

    func testViabilityReachesTheCore() async throws {
        let id = try XCTUnwrap(links.first)
        try await assertRedials(false, within: 4, "within the grace period") {
            onQueue { $0.onViability?(id, false) }
        }
        try await assertRedials(true, within: 2, "after the grace period") {}
    }

    func testForegroundingReachesTheCoreOnlyWhileWatching() async throws {
        let foreground = {
            NotificationCenter.default.post(name: UIApplication.willEnterForegroundNotification, object: nil)
        }
        let watcher = NetworkWatcher(client: client)
        try await assertRedials(false, "not started", by: foreground)
        watcher.start()
        watcher.start()
        try await assertRedials(true, "foregrounded", by: foreground)
        watcher.stop()
        watcher.stop()
        try await assertRedials(false, "stopped", by: foreground)
    }

    func testTheClientWatchesThePathByItself() async throws {
        let update = expectation(description: "path update")
        update.assertForOverFulfill = false
        onQueue {
            $0.onPath = { online, interfaces in
                XCTAssertTrue(online)
                XCTAssertFalse(interfaces.isEmpty)
                update.fulfill()
            }
            $0.startPathMonitor()
        }
        await fulfillment(of: [update], timeout: 5)
    }

    func testTCPFindsAVanishedPeer() {
        let tcp = PiccoloTransportManager.tcpOptions()
        XCTAssertTrue(tcp.enableKeepalive)
        XCTAssertEqual(tcp.keepaliveIdle, 5)
        XCTAssertEqual(tcp.keepaliveInterval, 5)
        XCTAssertEqual(tcp.keepaliveCount, 2)
        XCTAssertEqual(tcp.connectionDropTime, 15)
    }
}
