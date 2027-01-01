import Network
import QuicAudioSignalCore
import UIKit
import XCTest
@testable import PiccoloRTC

/// The Rust suites cover what the core does with each signal. These check that iOS delivers them,
/// against a server that accepts TCP and never answers TLS, so a dial stays in flight.
final class PiccoloNetworkSignalTests: XCTestCase {
    private var listener: NWListener!
    private var client: PiccoloClient!

    override func setUp() async throws {
        let params = NWParameters.tcp
        params.allowLocalEndpointReuse = true
        listener = try NWListener(using: params, on: .any)
        listener.newConnectionHandler = { $0.start(queue: .global()) }
        let ready = expectation(description: "listening")
        listener.stateUpdateHandler = { if case .ready = $0 { ready.fulfill() } }
        listener.start(queue: .global())
        await fulfillment(of: [ready], timeout: 15)

        client = try PiccoloClient(options: ClientOptions(transportMode: .tcp, attachTimeoutMs: 60_000))
        let port = try XCTUnwrap(listener.port).rawValue
        // Only the paths reported by the test count.
        onQueue {
            $0.stopPathMonitor()
            client.core.tickTimer?.cancel()
            client.core.nowMs = { 1000 }
        }
        onQueue { $0.onPath?(true, "en0", nil) }
        try await client.join(url: "127.0.0.1:\(port)", callCID: "default:net", token: Data("t".utf8))
        // Past the window in which a younger dial is not restarted yet.
        advance(300)
    }

    override func tearDown() async throws {
        await client.leave()
        listener.stateUpdateHandler = nil
        listener.cancel()
    }

    private func onQueue<T>(_ body: (PiccoloTransportManager) -> T) -> T {
        client.engineQueue.sync { body(client.core.transport) }
    }

    /// IDs of the open links. A redial closes one and opens the next.
    private var links: [UInt32] { onQueue { Array($0.links.keys) } }

    private func advance(_ milliseconds: UInt64) {
        client.engineQueue.sync {
            let core = client.core
            let now = core.nowMs() + milliseconds
            core.nowMs = { now }
            qa_signal_tick(core.handle, now)
            core.drain(engineQueue: client.engineQueue)
        }
    }

    private func assertRedials(
        _ expected: Bool, within seconds: Double = 0.5, _ message: String, by signal: () -> Void
    ) {
        let before = links
        XCTAssertEqual(before.count, 1)
        signal()
        advance(UInt64(seconds * 1000))
        XCTAssertEqual(links.count, 1, message)
        XCTAssertEqual(links != before, expected, message)
    }

    func testPathUpdatesReachTheCore() async throws {
        onQueue { $0.onPath?(true, "en0", "10.0.0.1") }
        assertRedials(false, "unknown address") { onQueue { $0.onPath?(true, "en0", nil) } }
        assertRedials(true, "address changed") { onQueue { $0.onPath?(true, "en0", "10.0.0.2") } }
        assertRedials(true, "Wi-Fi to cellular") { onQueue { $0.onPath?(true, "pdp_ip0", nil) } }
        assertRedials(false, "offline") { onQueue { $0.onPath?(false, "", nil) } }
        assertRedials(true, "back online") { onQueue { $0.onPath?(true, "pdp_ip0", nil) } }
    }

    func testBetterPathReachesTheCore() async throws {
        assertRedials(true, "better path") { onQueue { $0.onBetterPath?() } }
    }

    func testViabilityReachesTheCore() async throws {
        let id = try XCTUnwrap(links.first)
        assertRedials(false, within: 4, "within the grace period") {
            onQueue { $0.onViability?(id, false) }
        }
        assertRedials(true, within: 2, "after the grace period") {}
    }

    func testForegroundingReachesTheCoreOnlyWhileWatching() async throws {
        let foreground = {
            NotificationCenter.default.post(name: UIApplication.willEnterForegroundNotification, object: nil)
        }
        let watcher = NetworkWatcher(client: client)
        assertRedials(false, "not started", by: foreground)
        watcher.start()
        watcher.start()
        assertRedials(true, "foregrounded", by: foreground)
        watcher.stop()
        watcher.stop()
        assertRedials(false, "stopped", by: foreground)
    }

    func testTheClientWatchesThePathByItself() async throws {
        let update = expectation(description: "path update")
        update.assertForOverFulfill = false
        onQueue {
            $0.onPath = { online, interfaces, _ in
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
