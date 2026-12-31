import XCTest
import Network
import PiccoloTransportBridge
@testable import PiccoloRTC

private final class LockedBox<T>: @unchecked Sendable {
    private let lock = NSLock()
    private var _value: T
    init(_ value: T) { self._value = value }
    func withValue<R>(_ body: (inout T) -> R) -> R {
        lock.lock()
        defer { lock.unlock() }
        return body(&_value)
    }
    var value: T {
        get { withValue { $0 } }
        set { withValue { $0 = newValue } }
    }
}

final class PiccoloTransportTests: XCTestCase {
    private let queue = DispatchQueue(label: "io.getstream.piccolo.tests.transport")

    private struct TCPLoopbackPair {
        let listener: NWListener
        let client: NWConnection
        let server: NWConnection
    }

    private func makeTCPLoopback(timeout: TimeInterval = 5.0) throws -> TCPLoopbackPair {
        let readyExp = expectation(description: "listener ready")
        let serverExp = expectation(description: "server accepted")
        let clientExp = expectation(description: "client ready")

        let listener = try NWListener(using: .tcp, on: .any)
        let acceptedServer = LockedBox<NWConnection?>(nil)
        let readyPort = LockedBox<NWEndpoint.Port?>(nil)
        let q = self.queue

        listener.stateUpdateHandler = { state in
            if case .ready = state, let port = listener.port {
                readyPort.value = port
                readyExp.fulfill()
            }
        }
        listener.newConnectionHandler = { conn in
            conn.stateUpdateHandler = { state in
                if case .ready = state {
                    conn.stateUpdateHandler = nil
                    serverExp.fulfill()
                }
            }
            acceptedServer.value = conn
            conn.start(queue: q)
        }
        listener.start(queue: q)
        wait(for: [readyExp], timeout: timeout)

        guard let port = readyPort.value else {
            listener.cancel()
            throw XCTSkip("loopback listener did not bind a port")
        }

        let client = NWConnection(host: "127.0.0.1", port: port, using: .tcp)
        client.stateUpdateHandler = { state in
            if case .ready = state {
                client.stateUpdateHandler = nil
                clientExp.fulfill()
            }
        }
        client.start(queue: q)

        wait(for: [serverExp, clientExp], timeout: timeout)
        guard let server = acceptedServer.value else {
            client.cancel()
            listener.cancel()
            XCTFail("server connection was not accepted")
            throw NSError(domain: "TCPLoopback", code: 1)
        }
        return TCPLoopbackPair(listener: listener, client: client, server: server)
    }

    private static func readLoop(
        _ conn: NWConnection,
        state: LockedBox<(buf: Data, sawFIN: Bool, done: Bool)>,
        shouldStop: @escaping @Sendable (Data, Bool, NWError?) -> Bool,
        exp: XCTestExpectation
    ) {
        conn.receive(minimumIncompleteLength: 1, maximumLength: 8192) { data, _, isComplete, error in
            let outcome = state.withValue { s -> (finish: Bool, keepReading: Bool) in
                if let data, !data.isEmpty { s.buf.append(data) }
                if isComplete { s.sawFIN = true }
                let stop = shouldStop(s.buf, isComplete, error)
                let finish = !s.done && stop
                if finish { s.done = true }
                return (finish, !isComplete && error == nil)
            }
            if outcome.finish {
                exp.fulfill()
                return
            }
            if outcome.keepReading {
                readLoop(conn, state: state, shouldStop: shouldStop, exp: exp)
            }
        }
    }

    private func readUntil(
        _ conn: NWConnection,
        targetBytes: Int,
        timeout: TimeInterval = 5.0
    ) -> (data: Data, sawFIN: Bool) {
        let exp = expectation(description: "read \(targetBytes) bytes")
        let state = LockedBox<(buf: Data, sawFIN: Bool, done: Bool)>((Data(), false, false))
        Self.readLoop(
            conn,
            state: state,
            shouldStop: { buf, isComplete, error in
                buf.count >= targetBytes || isComplete || error != nil
            },
            exp: exp
        )
        wait(for: [exp], timeout: timeout)
        return state.withValue { ($0.buf, $0.sawFIN) }
    }

    // MARK: - I1: Sequential TCP writes must not stall or send premature FIN

    func testSequentialTCPFramesDoNotStallOrSendPrematureFIN() throws {
        let pair = try makeTCPLoopback()
        defer {
            pair.client.cancel()
            pair.server.cancel()
            pair.listener.cancel()
        }

        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let link = PiccoloTransportManager.LinkHandle(id: 1, transport: .tcp)
        link.connection = pair.client
        link.connected = true
        queue.sync {
            manager.links[1] = link
        }

        var builtFrames: [Data] = []
        var expected = Data()
        for i in 0..<8 {
            let payloadLen = 120
            var f = Data([UInt8(payloadLen), i % 2 == 0 ? 0x2a : 0x00])
            f.append(Data(repeating: UInt8((i % 2 == 0 ? 0x40 : 0x80) + i), count: payloadLen - 1))
            builtFrames.append(f)
            expected.append(f)
        }
        let frames = builtFrames

        let sendDone = expectation(description: "all 8 frames queued")
        queue.async {
            for frame in frames {
                let res = manager.sendStream(linkID: 1, data: frame)
                XCTAssertEqual(res, .accepted)
            }
            sendDone.fulfill()
        }
        wait(for: [sendDone], timeout: 3.0)

        let firstRead = readUntil(pair.server, targetBytes: expected.count)
        XCTAssertEqual(firstRead.data.count, expected.count, "All 8 sequential frames must arrive in full without stalling")
        var receivedFrames: [Data] = []
        var offset = firstRead.data.startIndex
        for _ in 0..<8 {
            let end = firstRead.data.index(offset, offsetBy: 121)
            receivedFrames.append(Data(firstRead.data[offset..<end]))
            offset = end
        }
        XCTAssertEqual(Set(receivedFrames), Set(builtFrames), "All 8 frames must arrive uncorrupted")
        let expectedSignals = builtFrames.filter { $0[1] == 0x2a }
        let expectedMedia = builtFrames.filter { $0[1] == 0x00 }
        XCTAssertEqual(receivedFrames.filter { $0[1] == 0x2a }, expectedSignals, "Signaling frames must preserve FIFO order")
        XCTAssertEqual(receivedFrames.filter { $0[1] == 0x00 }, expectedMedia, "Media frames must preserve FIFO order")
        XCTAssertFalse(firstRead.sawFIN, "Non-final frames must not send TCP FIN")

        let tail = Data([0x20, 0x2a]) + Data(repeating: 0x5A, count: 31)
        let tailSent = expectation(description: "tail sent and link closed")
        queue.async {
            XCTAssertEqual(manager.sendStream(linkID: 1, data: tail), .accepted)
            manager.closeLink(linkID: 1)
            tailSent.fulfill()
        }
        wait(for: [tailSent], timeout: 3.0)

        let tailExp = expectation(description: "tail + FIN received")
        let tailState = LockedBox<(buf: Data, sawFIN: Bool, done: Bool)>((Data(), false, false))
        Self.readLoop(
            pair.server,
            state: tailState,
            shouldStop: { _, isComplete, error in isComplete || error != nil },
            exp: tailExp
        )
        wait(for: [tailExp], timeout: 3.0)

        let (tailBuf, sawFINAfterTail) = tailState.withValue { ($0.buf, $0.sawFIN) }
        XCTAssertEqual(tailBuf, tail)
        XCTAssertTrue(sawFINAfterTail, "closeLink must deliver TCP FIN after flushing tail frame")
    }

    func testSignalPriorityOverQueuedMediaOnTCP() throws {
        let pair = try makeTCPLoopback()
        defer {
            pair.client.cancel()
            pair.server.cancel()
            pair.listener.cancel()
        }

        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let link = PiccoloTransportManager.LinkHandle(id: 11, transport: .tcp)
        link.connection = pair.client
        link.connected = true
        queue.sync {
            manager.links[11] = link
        }

        let mediaCount = 12
        let framePayloadLen = 120
        let mediaFrames: [Data] = (0..<mediaCount).map { i in
            var f = Data([UInt8(framePayloadLen), 0x00])
            f.append(Data(repeating: UInt8(0x80 + i), count: framePayloadLen - 1))
            return f
        }
        let sigFrame = Data([UInt8(framePayloadLen), 0x2a]) + Data(repeating: 0x42, count: framePayloadLen - 1)
        let totalBytes = (mediaCount + 1) * (framePayloadLen + 1)

        let queued = expectation(description: "media + signal queued atomically")
        queue.async {
            for mf in mediaFrames {
                XCTAssertEqual(manager.sendStream(linkID: 11, data: mf), .accepted)
            }
            XCTAssertEqual(manager.sendStream(linkID: 11, data: sigFrame), .accepted)
            queued.fulfill()
        }
        wait(for: [queued], timeout: 3.0)

        let got = readUntil(pair.server, targetBytes: totalBytes)
        XCTAssertEqual(got.data.count, totalBytes)
        var frames: [Data] = []
        var pos = got.data.startIndex
        for _ in 0..<(mediaCount + 1) {
            let end = got.data.index(pos, offsetBy: framePayloadLen + 1)
            frames.append(Data(got.data[pos..<end]))
            pos = end
        }
        guard let sigIdx = frames.firstIndex(of: sigFrame) else {
            return XCTFail("Signaling frame missing from received stream")
        }
        XCTAssertEqual(sigIdx, 1, "Signaling frame queued behind in-flight media[0] must preempt queued media[1..<\(mediaCount)]")
        queue.sync { manager.closeLink(linkID: 11) }
    }

    // MARK: - I9: TCP tunnel allows full 1,400-byte payload and rejects 1,401 bytes

    func testTunneledMediaPayloadLimitsOnTCP() throws {
        let pair = try makeTCPLoopback()
        defer {
            pair.client.cancel()
            pair.server.cancel()
            pair.listener.cancel()
        }

        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let link = PiccoloTransportManager.LinkHandle(id: 7, transport: .tcp)
        link.connection = pair.client
        link.connected = true
        queue.sync {
            manager.links[7] = link
        }

        let maxPayload = Data(repeating: 0xAB, count: 1401)
        let oversizePayload = Data(repeating: 0xCD, count: 1402)

        var usable = 0
        var acceptResult: SendResult = .dropped(.closed)
        var rejectResult: SendResult = .accepted
        queue.sync {
            usable = manager.usableDatagramSize(for: 7)
            acceptResult = manager.sendDatagram(linkID: 7, data: maxPayload)
            rejectResult = manager.sendDatagram(linkID: 7, data: oversizePayload)
        }

        XCTAssertEqual(usable, 1400)
        XCTAssertEqual(acceptResult, .accepted, "1,401-byte tunneled datagram (1B FlowID + 1,400B payload) must be accepted")
        XCTAssertEqual(rejectResult, .dropped(.datagramTooLarge(size: 1402, max: 1401)))

        let expectedWire = Data([0xF9, 0x0A]) + maxPayload
        let got = readUntil(pair.server, targetBytes: expectedWire.count)
        XCTAssertEqual(got.data, expectedWire)
        XCTAssertFalse(got.sawFIN)

        queue.sync { manager.closeLink(linkID: 7) }
    }

    // MARK: - I2: Terminal QUIC datagram failure after connection notifies onClosed

    func testPostConnectionDatagramFailureNotifiesClosedOnce() throws {
        let pair = try makeTCPLoopback()
        defer {
            pair.client.cancel()
            pair.server.cancel()
            pair.listener.cancel()
        }

        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let closedEvents = LockedBox<[(UInt32, CloseCode)]>([])
        manager.onClosed = { id, code in
            closedEvents.withValue { $0.append((id, code)) }
        }

        let link = PiccoloTransportManager.LinkHandle(id: 42, transport: .quic)
        link.connection = pair.client
        link.datagramConnection = pair.server
        link.usableDatagramSize = 1200
        link.connected = true

        queue.sync {
            manager.links[42] = link
            let triggered = manager.handleDatagramTerminal(link: link, conn: pair.server, cancel: true)
            XCTAssertTrue(triggered)
            XCTAssertNil(manager.links[42])
            XCTAssertEqual(manager.usableDatagramSize(for: 42), 0)
            _ = manager.handleDatagramTerminal(link: link, conn: pair.server, cancel: false)
        }

        let events = closedEvents.value
        XCTAssertEqual(events.count, 1)
        XCTAssertEqual(events.first?.0, 42)
        XCTAssertEqual(events.first?.1, .unavailable)
    }

    func testPreConnectionDatagramFailureResolvesWithoutClosingLink() throws {
        let pair = try makeTCPLoopback()
        defer {
            pair.client.cancel()
            pair.server.cancel()
            pair.listener.cancel()
        }

        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let closedCalled = LockedBox(false)
        manager.onClosed = { _, _ in closedCalled.value = true }

        let link = PiccoloTransportManager.LinkHandle(id: 43, transport: .quic)
        link.connection = pair.client
        link.datagramConnection = pair.server
        link.usableDatagramSize = 1200
        link.connected = false

        queue.sync {
            manager.links[43] = link
            let triggered = manager.handleDatagramTerminal(link: link, conn: pair.server, cancel: true)
            XCTAssertFalse(triggered)
            XCTAssertNotNil(manager.links[43])
            XCTAssertNil(link.datagramConnection)
            XCTAssertEqual(link.usableDatagramSize, 0)
            XCTAssertTrue(link.datagramResolved)
            manager.closeLink(linkID: 43)
        }

        XCTAssertFalse(closedCalled.value)
    }

    // MARK: - Unconnected shutdown must complete cleanly without stalling

    func testUnconnectedShutdownCompletesCleanly() {
        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let closedCalled = LockedBox(false)
        manager.onClosed = { _, _ in closedCalled.value = true }

        let done = expectation(description: "unconnected dial+close completes")
        queue.async {
            manager.dial(linkID: 99, urlString: "127.0.0.1:1", transport: .tcp)
            manager.closeLink(linkID: 99)
            XCTAssertNil(manager.links[99])
            manager.stopAll()
            done.fulfill()
        }
        wait(for: [done], timeout: 2.0)
        XCTAssertFalse(closedCalled.value)
    }

    func testSendUniStreamUnavailableInvokesCompletionWithError() {
        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let exp = expectation(description: "completion called with error")
        let gotErr = LockedBox<Error?>(nil)
        queue.async {
            manager.sendUniStream(linkID: 999, data: Data([0x14, 0x01, 0x61])) { err in
                gotErr.value = err
                exp.fulfill()
            }
        }
        wait(for: [exp], timeout: 2.0)
        XCTAssertNotNil(gotErr.value, "sendUniStream must report failure via completion instead of silently succeeding")
    }

    func testFloatRingUnderflowOverflowAndWrapAroundResistance() throws {
        let ring = try XCTUnwrap(PiccoloFloatRingCreate(8))
        defer { PiccoloFloatRingDestroy(ring) }

        var out = [Float](repeating: -1, count: 16)
        // Empty read must return 0 without underflowing or modifying destination.
        XCTAssertEqual(PiccoloFloatRingAvailable(ring), 0)
        XCTAssertEqual(PiccoloFloatRingRead(ring, &out, 8), 0)
        XCTAssertEqual(out[0], -1)

        // Fill capacity (8) and confirm overflow increments without corrupting data.
        let full: [Float] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
        XCTAssertEqual(PiccoloFloatRingWrite(ring, full, full.count, 1), 8)
        XCTAssertEqual(PiccoloFloatRingAvailable(ring), 8)
        XCTAssertEqual(PiccoloFloatRingTakeOverflowCount(ring), 1)
        XCTAssertEqual(PiccoloFloatRingWrite(ring, full, 1, 1), 0)
        XCTAssertEqual(PiccoloFloatRingTakeOverflowCount(ring), 1)

        // Read 5, write 5 (forces wrap-around), read all 8 and verify exact FIFO order.
        XCTAssertEqual(PiccoloFloatRingRead(ring, &out, 5), 5)
        XCTAssertEqual(Array(out[0..<5]), [1, 2, 3, 4, 5])
        let wrap: [Float] = [9, 10, 11, 12, 13]
        XCTAssertEqual(PiccoloFloatRingWrite(ring, wrap, wrap.count, 1), 5)
        XCTAssertEqual(PiccoloFloatRingRead(ring, &out, 16), 8)
        XCTAssertEqual(Array(out[0..<8]), [6, 7, 8, 9, 10, 11, 12, 13])
        XCTAssertEqual(PiccoloFloatRingRead(ring, &out, 4), 0)

        // Reset restores empty state cleanly.
        XCTAssertEqual(PiccoloFloatRingWrite(ring, wrap, 3, 1), 3)
        PiccoloFloatRingReset(ring)
        XCTAssertEqual(PiccoloFloatRingAvailable(ring), 0)
        XCTAssertEqual(PiccoloFloatRingRead(ring, &out, 4), 0)
        XCTAssertEqual(PiccoloFloatRingTakeOverflowCount(ring), 0)
    }

    func testPreConnectionDatagramZeroFailsOverWithUnavailable() throws {
        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let closedEvents = LockedBox<[(UInt32, CloseCode)]>([])
        manager.onClosed = { id, code in
            closedEvents.withValue { $0.append((id, code)) }
        }
        let link = PiccoloTransportManager.LinkHandle(id: 55, transport: .quic)
        link.connected = false

        queue.sync {
            manager.links[55] = link
            let ok = manager.resolvePreConnectionDatagram(link: link, usableSize: 0)
            XCTAssertFalse(ok)
            XCTAssertNil(manager.links[55])
            XCTAssertTrue(link.closed)
        }

        let events = closedEvents.value
        XCTAssertEqual(events.count, 1)
        XCTAssertEqual(events.first?.0, 55)
        XCTAssertEqual(events.first?.1, .unavailable)
    }

    func testSignalQueueBoundedAndMediaMakesProgressUnderBackpressure() throws {
        let pair = try makeTCPLoopback()
        defer {
            pair.client.cancel()
            pair.server.cancel()
            pair.listener.cancel()
        }

        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let link = PiccoloTransportManager.LinkHandle(id: 77, transport: .tcp)
        link.connection = pair.client
        link.connected = true
        queue.sync {
            manager.links[77] = link
        }

        // Verify signalQueue enforces maxPendingSignalBytes and closes the stalled link.
        let chunk = Data([0x7F, 0x2a]) + Data(repeating: 0x33, count: 126) // 128 bytes
        var rejected = false
        var closedEvents: [(UInt32, CloseCode)] = []
        manager.onClosed = { id, code in closedEvents.append((id, code)) }
        queue.sync {
            link.sendInFlight = true // Hold writes queued to inspect backpressure cleanly.
            let maxCount = PiccoloTransportManager.maxPendingSignalBytes / chunk.count
            for _ in 0..<maxCount {
                XCTAssertEqual(manager.sendStream(linkID: 77, data: chunk), .accepted)
            }
            let overflow = manager.sendStream(linkID: 77, data: chunk)
            if case .dropped(.transportFailed("signal queue full")) = overflow {
                rejected = true
            }
        }
        XCTAssertTrue(rejected, "sendStream must reject signaling bytes past maxPendingSignalBytes")
        XCTAssertEqual(closedEvents.count, 1, "signal queue overflow must fail the stalled link")
        XCTAssertEqual(closedEvents.first?.0, 77)
        XCTAssertEqual(closedEvents.first?.1, .unavailable)
        queue.sync { XCTAssertNil(manager.links[77]) }
        manager.onClosed = nil

        // Verify media is not starved behind a burst of signaling frames.
        let pair2 = try makeTCPLoopback()
        defer {
            pair2.client.cancel()
            pair2.server.cancel()
            pair2.listener.cancel()
        }
        let link2 = PiccoloTransportManager.LinkHandle(id: 78, transport: .tcp)
        link2.connection = pair2.client
        link2.connected = true
        let frameLen = 120
        let sigFrames: [Data] = (0..<8).map { i in
            Data([UInt8(frameLen), 0x2a]) + Data(repeating: UInt8(0x40 + i), count: frameLen - 1)
        }
        let mediaFrame = Data([UInt8(frameLen), 0x00]) + Data(repeating: 0x99, count: frameLen - 1)
        let total = 9 * (frameLen + 1)
        queue.sync {
            manager.links[78] = link2
            for s in sigFrames {
                XCTAssertEqual(manager.sendStream(linkID: 78, data: s), .accepted)
            }
            XCTAssertEqual(manager.sendStream(linkID: 78, data: mediaFrame), .accepted)
        }
        let got = readUntil(pair2.server, targetBytes: total)
        var frames: [Data] = []
        var pos = got.data.startIndex
        for _ in 0..<9 {
            let end = got.data.index(pos, offsetBy: frameLen + 1)
            frames.append(Data(got.data[pos..<end]))
            pos = end
        }
        guard let mediaIdx = frames.firstIndex(of: mediaFrame) else {
            return XCTFail("media frame missing from received stream")
        }
        XCTAssertLessThanOrEqual(mediaIdx, 5, "media frame must make progress before exhausting all 8 queued signals")
        queue.sync {
            manager.closeLink(linkID: 77)
            manager.closeLink(linkID: 78)
        }
    }

    func testReliableEventWireBytesAndCanQueueSignal() throws {
        // Single-frame event (<= 4 KiB data): raw = 2 + name + data.
        XCTAssertEqual(
            PiccoloTransportManager.reliableEventWireBytes(nameBytes: 4, dataBytes: 10, transport: .ws),
            16
        )
        XCTAssertEqual(
            PiccoloTransportManager.reliableEventWireBytes(nameBytes: 4, dataBytes: 10, transport: .tcp),
            17 // 1-byte varint len prefix + 16
        )
        // Fragmented event (> 4 KiB data): raw = 2 + 4 + 8192 = 8198 -> chunks [4096, 4096, 6].
        // Each chunk gets a 7-byte FRAME_FRAGMENT header -> [4103, 4103, 13].
        XCTAssertEqual(
            PiccoloTransportManager.reliableEventWireBytes(nameBytes: 4, dataBytes: 8192, transport: .ws),
            4103 + 4103 + 13
        )
        // TCP adds varint prefixes: 2 bytes for 4103, 2 bytes for 4103, 1 byte for 13.
        XCTAssertEqual(
            PiccoloTransportManager.reliableEventWireBytes(nameBytes: 4, dataBytes: 8192, transport: .tcp),
            4105 + 4105 + 14
        )

        let queue = DispatchQueue(label: "test.transport.headroom")
        let manager = PiccoloTransportManager(queue: queue, pinnedAnchor: nil)
        let link = PiccoloTransportManager.LinkHandle(id: 91, transport: .tcp)
        link.connected = true
        let needed = PiccoloTransportManager.reliableEventWireBytes(nameBytes: 4, dataBytes: 8192, transport: .tcp)
        queue.sync {
            manager.links[91] = link
            link.pendingSignalBytes = PiccoloTransportManager.maxPendingSignalBytes - needed + 1
            XCTAssertFalse(manager.canQueueSignal(linkID: 91, bytes: needed))
            link.pendingSignalBytes = PiccoloTransportManager.maxPendingSignalBytes - needed
            XCTAssertTrue(manager.canQueueSignal(linkID: 91, bytes: needed))
            manager.closeLink(linkID: 91)
        }
    }
}
