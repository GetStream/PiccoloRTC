import XCTest
import Network
import QuicAudioSignalCore
@testable import PiccoloRTC

private final class ClientTestBox<T>: @unchecked Sendable {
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

final class PiccoloClientTests: XCTestCase {
    private struct TCPLoopback {
        let listener: NWListener
        let client: NWConnection
        let server: NWConnection

        func close() {
            client.cancel()
            server.cancel()
            listener.cancel()
        }
    }

    private func makeLoopback(queue: DispatchQueue) throws -> TCPLoopback {
        let readyExp = expectation(description: "listener ready")
        let serverExp = expectation(description: "server accepted")
        let clientExp = expectation(description: "client ready")

        let listener = try NWListener(using: .tcp, on: .any)
        let serverConn = ClientTestBox<NWConnection?>(nil)
        let port = ClientTestBox<NWEndpoint.Port?>(nil)

        listener.stateUpdateHandler = { state in
            if case .ready = state, let p = listener.port {
                port.value = p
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
            serverConn.value = conn
            conn.start(queue: queue)
        }
        listener.start(queue: queue)
        wait(for: [readyExp], timeout: 15.0)
        guard let boundPort = port.value else {
            listener.cancel()
            throw XCTSkip("loopback listener failed to bind")
        }

        let client = NWConnection(host: "127.0.0.1", port: boundPort, using: .tcp)
        client.stateUpdateHandler = { state in
            if case .ready = state {
                client.stateUpdateHandler = nil
                clientExp.fulfill()
            }
        }
        client.start(queue: queue)
        wait(for: [serverExp, clientExp], timeout: 5.0)
        guard let server = serverConn.value else {
            client.cancel()
            listener.cancel()
            XCTFail("no server connection")
            throw NSError(domain: "Loopback", code: 1)
        }
        return TCPLoopback(listener: listener, client: client, server: server)
    }

    // Minimal Piccolo 1-byte wire + flat proto3 helpers matching piccolo.proto.
    private func putVarint(_ value: UInt64, into dst: inout Data) {
        var v = value
        while v >= 0x80 {
            dst.append(UInt8((v & 0x7f) | 0x80))
            v >>= 7
        }
        dst.append(UInt8(v))
    }

    private func encodeFrame(type: UInt8, payload: Data) -> Data {
        var out = Data()
        putVarint(UInt64(1 + payload.count), into: &out)
        out.append(type)
        out.append(payload)
        return out
    }

    private func encodeAttachedFrame(sessionID: String = "sess-1", selfPID: UInt64 = 11) -> Data {
        var inner = Data()
        let sid = Data(sessionID.utf8)
        inner.append(0x0a)
        putVarint(UInt64(sid.count), into: &inner)
        inner.append(sid)
        inner.append(contentsOf: [0x12, 0x02, 0x10, 0x20])
        inner.append(contentsOf: [0x18, 0x78])
        inner.append(0x20)
        putVarint(selfPID, into: &inner)
        inner.append(contentsOf: [0x2d, 0x01, 0x00, 0x00, 0x00]) // epoch = 1 (fixed32, field 5)
        inner.append(contentsOf: [0x35, 0x00, 0xf1, 0x53, 0x65]) // started_at_unix (fixed32, field 6)
        return encodeFrame(type: 0x20, payload: inner)
    }

    private func encodeCloseFrame(code: UInt8) -> Data {
        encodeFrame(type: 0x24, payload: Data([0x08, code]))
    }

    private static func readLoop(
        _ conn: NWConnection,
        state: ClientTestBox<(buf: Data, done: Bool)>,
        needle: Data?,
        exp: XCTestExpectation
    ) {
        conn.receive(minimumIncompleteLength: 1, maximumLength: 4096) { data, _, isComplete, error in
            let outcome = state.withValue { s -> (finish: Bool, keepReading: Bool) in
                if let data, !data.isEmpty { s.buf.append(data) }
                let matched = needle.map { s.buf.range(of: $0) != nil } ?? false
                let stop = matched || isComplete || error != nil
                let finish = !s.done && stop
                if finish { s.done = true }
                return (finish, !isComplete && error == nil)
            }
            if outcome.finish {
                exp.fulfill()
                return
            }
            if outcome.keepReading {
                readLoop(conn, state: state, needle: needle, exp: exp)
            }
        }
    }

    private func readAllFrames(
        from conn: NWConnection,
        queue: DispatchQueue,
        stopWhenContains needle: Data? = nil,
        timeout: TimeInterval = 2.0
    ) -> Data {
        let exp = expectation(description: "read loopback bytes")
        let state = ClientTestBox<(buf: Data, done: Bool)>((Data(), false))
        let delayMs = needle == nil ? 250 : Int(timeout * 1000)
        queue.asyncAfter(deadline: .now() + .milliseconds(delayMs)) {
            let finish = state.withValue { s -> Bool in
                if s.done { return false }
                s.done = true
                return true
            }
            if finish { exp.fulfill() }
        }
        Self.readLoop(conn, state: state, needle: needle, exp: exp)
        wait(for: [exp], timeout: timeout + 1.0)
        return state.withValue { $0.buf }
    }

    private func attachLoopback(
        client: PiccoloClient,
        loopback: TCPLoopback,
        transport: TransportKind = .tcp,
        linkConnected: Bool
    ) -> UInt32 {
        var dialedLinkID: UInt32 = 0
        client.engineQueue.sync {
            let h = client.core.handle
            let rc = "127.0.0.1:443".withCString { urlPtr in
                "default:test".withCString { cidPtr in
                    "tok".data(using: .utf8)!.withUnsafeBytes { raw in
                        qa_signal_join(
                            h, urlPtr, cidPtr,
                            raw.bindMemory(to: UInt8.self).baseAddress, raw.count,
                            nil, client.core.nowMs()
                        )
                    }
                }
            }
            XCTAssertEqual(rc, 0)

            var cmd = QASignalCommand()
            while true {
                let kind = qa_signal_poll_command(h, &cmd)
                if kind == Int32(QA_SIGNAL_CMD_NONE.rawValue) { break }
                if kind == Int32(QA_SIGNAL_CMD_DIAL.rawValue) {
                    dialedLinkID = cmd.link_id
                }
            }
            XCTAssertNotEqual(dialedLinkID, 0)

            let link = PiccoloTransportManager.LinkHandle(id: dialedLinkID, transport: transport)
            link.connection = loopback.client
            link.connected = linkConnected
            link.usableDatagramSize = 0
            client.core.transport.links[dialedLinkID] = link

            qa_signal_on_link_connected(h, dialedLinkID, client.core.nowMs())
            client.core.drain(engineQueue: client.engineQueue)
        }
        return dialedLinkID
    }

    // MARK: - I7: requireMediaCapable rejection drains commands before terminal .closed

    func testRequireMediaCapableRejectionSendsCloseLeave() throws {
        let events = ClientTestBox<[CallEvent]>([])
        let closedExp = expectation(description: "closed event delivered")
        let client = try PiccoloClient(
            options: .init(transportMode: .quic, requireMediaCapable: true),
            callbacks: .init(onEvent: { ev in
                events.withValue { $0.append(ev) }
                if case .closed = ev { closedExp.fulfill() }
            })
        )
        let loopback = try makeLoopback(queue: client.engineQueue)
        defer { loopback.close() }

        // Connected QUIC link with no datagram channel (usableDatagramSize == 0) triggers
        // requireMediaCapable rejection while still flushing Close(LEAVE) over the stream.
        let linkID = attachLoopback(client: client, loopback: loopback, transport: .quic, linkConnected: true)

        let attachedFrame = encodeAttachedFrame()
        client.engineQueue.sync {
            attachedFrame.withUnsafeBytes { raw in
                qa_signal_on_stream_bytes(
                    client.core.handle, linkID,
                    raw.bindMemory(to: UInt8.self).baseAddress, raw.count,
                    client.core.nowMs()
                )
            }
            client.core.drain(engineQueue: client.engineQueue)
        }

        let closeLeaveWire = Data([0x03, 0x13, 0x08, 0x01])
        let received = readAllFrames(from: loopback.server, queue: client.engineQueue, stopWhenContains: closeLeaveWire)
        XCTAssertNotNil(
            received.range(of: closeLeaveWire),
            "requireMediaCapable rejection must drain SendStream(Close(LEAVE)) before terminal .closed; got \(Array(received))"
        )

        wait(for: [closedExp], timeout: 2.0)
        let sawMediaUnavailable = events.withValue { list in
            list.contains {
                if case let .error(code, _) = $0 { return code == "media_unavailable" }
                return false
            }
        }
        XCTAssertTrue(sawMediaUnavailable)
        XCTAssertEqual(client.state, .closed)
    }

    // MARK: - I8: Coalesced Attached + Close(DRAIN) must not cancel reconnection

    func testCoalescedAttachAndDrainDoesNotCancelReconnect() throws {
        let events = ClientTestBox<[CallEvent]>([])
        let client = try PiccoloClient(
            options: .init(transportMode: .quic, requireMediaCapable: true),
            callbacks: .init(onEvent: { ev in
                events.withValue { $0.append(ev) }
            })
        )
        let loopback = try makeLoopback(queue: client.engineQueue)
        defer { loopback.close() }

        let linkID = attachLoopback(client: client, loopback: loopback, transport: .quic, linkConnected: true)

        let coalesced = encodeAttachedFrame() + encodeCloseFrame(code: 5)
        client.engineQueue.sync {
            coalesced.withUnsafeBytes { raw in
                qa_signal_on_stream_bytes(
                    client.core.handle, linkID,
                    raw.bindMemory(to: UInt8.self).baseAddress, raw.count,
                    client.core.nowMs()
                )
            }
            client.core.drain(engineQueue: client.engineQueue)
        }

        let closeLeaveWire = Data([0x03, 0x13, 0x08, 0x01])
        let received = readAllFrames(from: loopback.server, queue: client.engineQueue, stopWhenContains: nil)
        XCTAssertNil(
            received.range(of: closeLeaveWire),
            "Coalesced Attached + Close(DRAIN) must NOT send Close(LEAVE)"
        )
        XCTAssertNotEqual(client.state, .closed, "Reconnection must not be cancelled by a drained attach")
        XCTAssertEqual(client.state, .reconnecting)

        let sawMediaUnavailable = events.withValue { list in
            list.contains {
                if case let .error(code, _) = $0 { return code == "media_unavailable" }
                return false
            }
        }
        XCTAssertFalse(sawMediaUnavailable)
    }

    // MARK: - I9: PiccoloClient.sendRTP / sendRTCP accept 1,400 bytes and reject 1,401 over TCP

    func testClientTunneledRTPLimitsOnTCP() throws {
        let client = try PiccoloClient(options: .init(transportMode: .tcp))
        let loopback = try makeLoopback(queue: client.engineQueue)
        defer { loopback.close() }

        let linkID = attachLoopback(client: client, loopback: loopback, linkConnected: true)
        let attachedFrame = encodeAttachedFrame()
        client.engineQueue.sync {
            attachedFrame.withUnsafeBytes { raw in
                qa_signal_on_stream_bytes(
                    client.core.handle, linkID,
                    raw.bindMemory(to: UInt8.self).baseAddress, raw.count,
                    client.core.nowMs()
                )
            }
            client.core.drain(engineQueue: client.engineQueue)
        }
        XCTAssertEqual(client.state, .attached)
        XCTAssertEqual(client.capabilities.usableDatagramSize, 1400)

        var rtp1400 = Data(repeating: 0x11, count: 1400)
        rtp1400[0] = 0x80
        rtp1400[1] = 96
        let rtp1401 = Data(repeating: 0x11, count: 1401)
        var rtcp1400 = Data(repeating: 0x22, count: 1400)
        rtcp1400[0] = 0x80
        rtcp1400[1] = 200
        let rtcp1401 = Data(repeating: 0x22, count: 1401)

        XCTAssertEqual(client.sendRTP(rtp1400), .accepted)
        XCTAssertEqual(client.sendRTP(rtp1401), .dropped(.datagramTooLarge(size: 1401, max: 1400)))
        XCTAssertEqual(client.sendRTCP(rtcp1400), .accepted)
        XCTAssertEqual(client.sendRTCP(rtcp1401), .dropped(.datagramTooLarge(size: 1401, max: 1400)))

        let expectedRTPWire = Data([0xF9, 0x0A, 0x00]) + rtp1400
        let received = readAllFrames(from: loopback.server, queue: client.engineQueue, stopWhenContains: expectedRTPWire)
        XCTAssertNotNil(received.range(of: expectedRTPWire))
    }

    // MARK: - I10: Embedded NUL rejected on every public C-string argument

    func testEmbeddedNULRejectedOnAllPublicStringArguments() async throws {
        let client = try PiccoloClient()

        func assertInvalidArg(_ error: Error, file: StaticString = #filePath, line: UInt = #line) {
            if case PiccoloError.invalidArgument = error { return }
            XCTFail("Expected invalidArgument, got \(error)", file: file, line: line)
        }

        do {
            try await client.join(url: "https://example.com\0evil", callCID: "default:1")
            XCTFail("url with NUL must throw")
        } catch { assertInvalidArg(error) }

        do {
            try await client.join(url: "https://example.com", callCID: "default\01")
            XCTFail("callCID with NUL must throw")
        } catch { assertInvalidArg(error) }

        do {
            try await client.join(url: "https://example.com", callCID: "default:1", unifiedSessionID: "usid\0bad")
            XCTFail("unifiedSessionID with NUL must throw")
        } catch { assertInvalidArg(error) }

        do {
            try await client.publish(tracks: [TrackSpec(trackID: 1, fmtp: "minptime=10\0x")])
            XCTFail("fmtp with NUL must throw")
        } catch { assertInvalidArg(error) }

        do {
            try await client.publish(tracks: [TrackSpec(trackID: 1, rid: "a\0b")])
            XCTFail("track rid with NUL must throw")
        } catch { assertInvalidArg(error) }

        do {
            try await client.subscribe(subscriptions: [
                Subscription(target: .session(id: "s\01", trackType: .audio))
            ])
            XCTFail("sessionID with NUL must throw")
        } catch { assertInvalidArg(error) }

        do {
            try await client.subscribe(subscriptions: [
                Subscription(target: .participant(id: 1, trackID: 1), rid: "q\0h")
            ])
            XCTFail("subscription rid with NUL must throw")
        } catch { assertInvalidArg(error) }

        do {
            try await client.sendEvent(name: "ping\0pong", data: Data())
            XCTFail("reliable event name with NUL must throw")
        } catch { assertInvalidArg(error) }

        let unrel = client.sendUnreliableEvent(name: "ping\0pong", data: Data())
        if case .dropped(.invalidArgument) = unrel {
            // expected
        } else {
            XCTFail("unreliable event name with NUL must drop with invalidArgument, got \(unrel)")
        }
    }

    // MARK: - CustomEvent bounds & wire encoding

    func testCustomEventBoundsAndReliableWireEncoding() async throws {
        let client = try PiccoloClient(options: .init(transportMode: .tcp))
        let loopback = try makeLoopback(queue: client.engineQueue)
        defer { loopback.close() }

        let linkID = attachLoopback(client: client, loopback: loopback, linkConnected: true)
        let attachedFrame = encodeAttachedFrame()
        client.engineQueue.sync {
            attachedFrame.withUnsafeBytes { raw in
                qa_signal_on_stream_bytes(
                    client.core.handle, linkID,
                    raw.bindMemory(to: UInt8.self).baseAddress, raw.count,
                    client.core.nowMs()
                )
            }
            client.core.drain(engineQueue: client.engineQueue)
        }

        for badName in ["", String(repeating: "a", count: 65)] {
            do {
                try await client.sendEvent(name: badName, data: Data())
                XCTFail("expected invalidArgument for name len \(badName.utf8.count)")
            } catch PiccoloError.invalidArgument {}
            if case .dropped(.invalidArgument) = client.sendUnreliableEvent(name: badName, data: Data()) {
                // ok
            } else {
                XCTFail("expected invalidArgument for unreliable name len \(badName.utf8.count)")
            }
        }
        do {
            try await client.sendEvent(name: "big", data: Data(repeating: 1, count: 256 * 1024 + 1))
            XCTFail("expected invalidArgument for 256 KiB + 1 reliable event")
        } catch PiccoloError.invalidArgument {}

        if case .dropped(.invalidArgument) = client.sendUnreliableEvent(name: "big", data: Data(repeating: 1, count: 1101)) {
            // ok
        } else {
            XCTFail("expected invalidArgument for 1101-byte unreliable event")
        }

        let eventName = "chat.ping"
        let eventData = Data("hello-v2".utf8)
        try await client.sendEvent(name: eventName, data: eventData)

        let rawEvent = Data([0x14, UInt8(eventName.utf8.count)]) + Data(eventName.utf8) + eventData
        let expectedFrame = Data([UInt8(rawEvent.count)]) + rawEvent
        let received = readAllFrames(from: loopback.server, queue: client.engineQueue, stopWhenContains: expectedFrame)
        XCTAssertNotNil(
            received.range(of: expectedFrame),
            "Reliable CustomEvent must encode raw [0x14][u8 name_len][name][data] on the signaling stream"
        )

        // Larger reliable event (> 4 KiB) must be sent as FrameFragment (0x30) chunks on TCP.
        let largeName = "large.payload"
        let largeData = Data(repeating: 0x5A, count: 5000)
        try await client.sendEvent(name: largeName, data: largeData)
        let fragMarker = Data([0x30])
        let fragBytes = readAllFrames(from: loopback.server, queue: client.engineQueue, stopWhenContains: Data(largeName.utf8))
        XCTAssertNotNil(fragBytes.range(of: fragMarker), "Expected 0x30 FrameFragment for 5000-byte TCP event")
        XCTAssertNotNil(fragBytes.range(of: Data(largeName.utf8)), "Expected event name inside fragment stream")
    }

    func testCoalescedAttachedAndCustomEventPreserveWireOrder() async throws {
        let received = ClientTestBox<[String]>([])
        let attachedThenCustom = expectation(description: "attached before custom event")
        let client = try PiccoloClient(
            options: ClientOptions(transportMode: .tcp),
            callbacks: ClientCallbacks(
                onEvent: { ev in
                    switch ev {
                    case .attached:
                        received.withValue { $0.append("attached") }
                    case let .customEvent(name, _):
                        received.withValue {
                            $0.append("custom:\(name)")
                            if $0.count >= 2 {
                                attachedThenCustom.fulfill()
                            }
                        }
                    default:
                        break
                    }
                },
                tokenProvider: { _, done in done(Data("jwt-tok".utf8)) }
            )
        )
        let loopback = try makeLoopback(queue: client.engineQueue)
        defer { loopback.close() }
        defer { Task { await client.leave() } }

        let linkID = attachLoopback(client: client, loopback: loopback, linkConnected: true)
        let attachedFrame = encodeAttachedFrame()
        let evName = "welcome"
        let evPayload = Data([UInt8(evName.utf8.count)]) + Data(evName.utf8) + Data("hi".utf8)
        let customFrame = encodeFrame(type: 0x25, payload: evPayload)
        let coalesced = attachedFrame + customFrame

        client.engineQueue.async {
            coalesced.withUnsafeBytes { raw in
                qa_signal_on_stream_bytes(
                    client.core.handle, linkID,
                    raw.bindMemory(to: UInt8.self).baseAddress, raw.count,
                    client.core.nowMs()
                )
            }
            client.core.drain(engineQueue: client.engineQueue)
        }
        await fulfillment(of: [attachedThenCustom], timeout: 3.0)
        let order = received.value
        let attIdx = order.firstIndex(of: "attached")
        let evIdx = order.firstIndex(of: "custom:welcome")
        XCTAssertNotNil(attIdx)
        XCTAssertNotNil(evIdx)
        XCTAssertLessThan(attIdx ?? .max, evIdx ?? -1, "Attached must be delivered before coalesced CustomEvent; got \(order)")
    }

    func testResolvePublisherSessionScopesDrainingLookupsToDrainingGeneration() throws {
        let client = try PiccoloClient(options: ClientOptions(transportMode: .tcp))
        client.engineQueue.sync {
            let core = client.core
            core.activeGeneration = 3
            core.drainingGeneration = 2
            core.sessionByPID = [10: "new-epoch-peer"]
            core.drainingSessionByPID = [10: "prev-gen-peer"]

            XCTAssertEqual(core.resolvePublisherSession(10, generation: 3), "new-epoch-peer")
            XCTAssertEqual(core.resolvePublisherSession(10, generation: 2), "prev-gen-peer")
            XCTAssertEqual(core.resolvePublisherSession(10, generation: 1), "", "Stale non-draining generation must not fall back to active or draining maps")
            XCTAssertEqual(core.resolvePublisherSession(99, generation: 2), "", "Missing draining PID must not fall back to active epoch map")
            XCTAssertEqual(core.resolvePublisherSession(99, generation: 3), "", "Missing active PID must not fall back to draining map")
        }
    }

    func testPreAttachUniFrameBufferedAndClearedOnLinkClose() throws {
        let client = try PiccoloClient(options: ClientOptions(transportMode: .quic))
        client.engineQueue.sync {
            let core = client.core
            for i in 0..<20 {
                core.bufferPreAttachUniFrame(linkID: 7, data: Data([UInt8(i)]))
            }
            XCTAssertEqual(core.pendingUniFrames[7]?.count, PiccoloClient.Core.maxPreAttachUniFramesPerLink)
            XCTAssertEqual(core.pendingUniFrames[7]?.first, Data([4]), "Pre-attach uni-stream buffer must drop oldest past bound")
            core.transport.onClosed?(7, .unavailable)
            XCTAssertNil(core.pendingUniFrames[7], "Link close must clear buffered pre-attach uni-stream frames")
        }
    }

    func testInboundMediaQueueDropsOldestWhenBounded() throws {
        let receivedSeqs = ClientTestBox<[UInt8]>([])
        let gate = DispatchSemaphore(value: 0)
        let firstEntered = expectation(description: "first RTP callback entered")
        let allDone = expectation(description: "all retained RTP callbacks drained")
        let client = try PiccoloClient(
            options: ClientOptions(transportMode: .tcp),
            callbacks: ClientCallbacks(onInboundRTP: { pkt in
                let seq = pkt.data[3]
                let count = receivedSeqs.withValue { arr -> Int in
                    arr.append(seq)
                    return arr.count
                }
                if count == 1 {
                    firstEntered.fulfill()
                    gate.wait()
                } else if count == 257 {
                    allDone.fulfill()
                }
            })
        )
        for i in 0..<300 {
            let pkt = InboundRTPPacket(
                generation: 1,
                ssrc: 1,
                payloadType: 111,
                participantID: 1,
                trackID: 1,
                receiverID: 1,
                layerIndex: 0,
                trackType: .audio,
                codec: .opus,
                isRTX: false,
                isRED: false,
                data: Data([0x80, 111, 0, UInt8(i & 0xFF)])
            )
            client.core.enqueueInboundRTP(pkt)
            if i == 0 {
                wait(for: [firstEntered], timeout: 2.0)
            }
        }
        gate.signal()
        wait(for: [allDone], timeout: 5.0)
        let seqs = receivedSeqs.value
        XCTAssertEqual(seqs.count, 257, "Expected 1 in-flight + 256 newest buffered packets")
        XCTAssertEqual(seqs.first, 0)
        XCTAssertEqual(seqs.last, UInt8(299 & 0xFF))
    }

    func testPiccoloErrorLocalizedDescription() {
        let cases: [(PiccoloError, String)] = [
            (.e2eeUnsupported, "end-to-end encryption is not supported"),
            (.initializationFailed, "failed to initialize client"),
            (.invalidArgument("bad arg"), "bad arg"),
            (.invalidState, "invalid client state"),
            (.closed, "client is closed"),
            (.mediaUnavailable(transport: .ws), "media unavailable on ws"),
            (.datagramTooLarge(size: 1401, max: 1400), "datagram too large (1401 > 1400)"),
            (.transportFailed("lost"), "lost"),
            (.audioStartFailed("busy"), "busy"),
            (.micPermissionDenied, "microphone permission denied"),
        ]
        for (err, expected) in cases {
            XCTAssertEqual(err.errorDescription, expected)
            XCTAssertEqual((err as NSError).localizedDescription, expected)
        }
    }

    func testBoundedRingOverwriteClearAndRemoveAll() {
        var ring = BoundedRing<Int>(capacity: 3)
        XCTAssertTrue(ring.isEmpty)
        XCTAssertNil(ring.pop())
        ring.pushOverwriteOldest(1)
        ring.pushOverwriteOldest(2)
        ring.pushOverwriteOldest(3)
        ring.pushOverwriteOldest(4)
        XCTAssertEqual(ring.pop(), 2)
        ring.pushOverwriteOldest(5)
        ring.removeAll { $0 % 2 == 1 }
        XCTAssertEqual(ring.pop(), 4)
        XCTAssertTrue(ring.isEmpty)
        ring.pushOverwriteOldest(9)
        ring.clear()
        XCTAssertTrue(ring.isEmpty)
        XCTAssertNil(ring.pop())
    }

    func testInboundRTPPacketMetadataPreservesPublicEquatable() {
        let data = Data([0x80, 111, 0, 1])
        let a = InboundRTPPacket(
            generation: 1, ssrc: 42, payloadType: 111,
            participantID: 2, trackID: 3, receiverID: 4, layerIndex: 0,
            trackType: .audio, codec: .opus, isRTX: false, isRED: false,
            publisherSessionID: "s1", data: data, arrivalMs: 100, isQUIC: true
        )
        let b = InboundRTPPacket(
            generation: 1, ssrc: 42, payloadType: 111,
            participantID: 2, trackID: 3, receiverID: 4, layerIndex: 0,
            trackType: .audio, codec: .opus, isRTX: false, isRED: false,
            publisherSessionID: "s1", data: data, arrivalMs: 250, isQUIC: false
        )
        XCTAssertEqual(a, b)
        XCTAssertEqual(a.arrivalMs, 100)
        XCTAssertEqual(a.isQUIC, true)
        XCTAssertEqual(b.arrivalMs, 250)
        XCTAssertEqual(b.isQUIC, false)
    }

    func testEnqueueRTPAsyncNonBlockingAndShedsStalePackets() throws {
        let client = try PiccoloClient(options: .init(transportMode: .tcp))
        let loopback = try makeLoopback(queue: client.engineQueue)
        defer { loopback.close() }
        defer { Task { await client.leave() } }

        let linkID = attachLoopback(client: client, loopback: loopback, transport: .tcp, linkConnected: true)
        let attachedFrame = encodeAttachedFrame()
        client.engineQueue.sync {
            attachedFrame.withUnsafeBytes { raw in
                qa_signal_on_stream_bytes(
                    client.core.handle, linkID,
                    raw.bindMemory(to: UInt8.self).baseAddress, raw.count,
                    client.core.nowMs()
                )
            }
            client.core.drain(engineQueue: client.engineQueue)
            client.core.updateTransportSnapshot()
        }

        let dropCount = ClientTestBox<Int>(0)
        let droppedExp = expectation(description: "stale RTP dropped")
        droppedExp.assertForOverFulfill = false
        client.setOutboundMediaDropHandler {
            let n = dropCount.withValue { val -> Int in
                val += 1
                return val
            }
            if n >= 1 { droppedExp.fulfill() }
        }

        let blocked = expectation(description: "engineQueue occupied")
        let release = DispatchSemaphore(value: 0)
        client.engineQueue.async {
            blocked.fulfill()
            _ = release.wait(timeout: .now() + 2.0)
        }
        wait(for: [blocked], timeout: 2.0)

        let pkt = Data([0x80, 111, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0x68, 1, 2, 3])
        let accepted = client.enqueueRTPAsync(pkt)
        XCTAssertTrue(accepted, "enqueueRTPAsync must return immediately while engineQueue is busy")

        // Keep engineQueue blocked past the 300 ms max outbound media age.
        let pastAge = expectation(description: "age exceeded")
        DispatchQueue.global().asyncAfter(deadline: .now() + .milliseconds(360)) {
            pastAge.fulfill()
        }
        wait(for: [pastAge], timeout: 2.0)
        release.signal()

        wait(for: [droppedExp], timeout: 3.0)
        XCTAssertGreaterThanOrEqual(dropCount.value, 1)
    }

    func testPreconnectReusesLinkAndLeaveCancelsUnusedPreconnect() async throws {
        // NUL URL rejected cleanly.
        let client = try PiccoloClient(options: ClientOptions(transportMode: .tcp))
        do {
            try await client.preconnect(url: "127.0.0.1:443\0bad")
            XCTFail("url with NUL must throw")
        } catch PiccoloError.invalidArgument {
            // expected
        }

        // Preconnect dials while remaining .idle, then join() reuses that link with no redial.
        let loopback = try makeLoopback(queue: client.engineQueue)
        defer { loopback.close() }

        let dialID = ClientTestBox<UInt32>(0)
        let extraDials = ClientTestBox<Int>(0)
        client.engineQueue.sync {
            let h = client.core.handle
            let rc = "127.0.0.1:443".withCString { urlPtr in
                qa_signal_preconnect(h, urlPtr, client.core.nowMs())
            }
            XCTAssertEqual(rc, 0)
            XCTAssertEqual(client.state, .idle)

            var cmd = QASignalCommand()
            while true {
                let kind = qa_signal_poll_command(h, &cmd)
                if kind == Int32(QA_SIGNAL_CMD_NONE.rawValue) { break }
                if kind == Int32(QA_SIGNAL_CMD_DIAL.rawValue) {
                    dialID.value = cmd.link_id
                }
            }
            XCTAssertNotEqual(dialID.value, 0)

            let link = PiccoloTransportManager.LinkHandle(id: dialID.value, transport: .tcp)
            link.connection = loopback.client
            link.connected = true
            link.usableDatagramSize = 1400
            client.core.transport.links[dialID.value] = link

            qa_signal_on_link_connected(h, dialID.value, client.core.nowMs())
            client.core.drain(engineQueue: client.engineQueue)
            XCTAssertEqual(client.state, .idle)
        }

        client.engineQueue.sync {
            let h = client.core.handle
            let rc = "127.0.0.1:443".withCString { urlPtr in
                "default:preconn".withCString { cidPtr in
                    "tok".data(using: .utf8)!.withUnsafeBytes { raw in
                        qa_signal_join(
                            h, urlPtr, cidPtr,
                            raw.bindMemory(to: UInt8.self).baseAddress, raw.count,
                            nil, client.core.nowMs()
                        )
                    }
                }
            }
            XCTAssertEqual(rc, 0)

            var cmd = QASignalCommand()
            while true {
                let kind = qa_signal_poll_command(h, &cmd)
                if kind == Int32(QA_SIGNAL_CMD_NONE.rawValue) { break }
                if kind == Int32(QA_SIGNAL_CMD_DIAL.rawValue) {
                    extraDials.withValue { $0 += 1 }
                } else if kind == Int32(QA_SIGNAL_CMD_SEND_STREAM.rawValue), cmd.link_id == dialID.value {
                    let payload = (cmd.data != nil && cmd.len > 0)
                        ? Data(bytes: cmd.data!, count: cmd.len)
                        : Data()
                    _ = client.core.transport.sendStream(linkID: cmd.link_id, data: payload)
                }
            }
        }
        XCTAssertEqual(extraDials.value, 0, "join() must reuse warm preconnect link without redialing")
        // Verify Attach frame was actually sent over the preconnected loopback socket.
        let sent = readAllFrames(from: loopback.server, queue: client.engineQueue, stopWhenContains: Data("default:preconn".utf8))
        XCTAssertNotNil(sent.range(of: Data("default:preconn".utf8)), "Attach must ride the preconnected socket")
        await client.leave()
        XCTAssertEqual(client.state, .closed)

        // leave() cancels an unused preconnect link, and preconnect() after leave() throws .closed.
        let client2 = try PiccoloClient(options: ClientOptions(transportMode: .tcp))
        let loopback2 = try makeLoopback(queue: client2.engineQueue)
        defer { loopback2.close() }

        let cancelled = expectation(description: "unused preconnect link cancelled on leave")
        let cancelledOnce = ClientTestBox<Bool>(false)
        var unusedLinkID: UInt32 = 0
        client2.engineQueue.sync {
            let h = client2.core.handle
            let rc = "127.0.0.1:443".withCString { urlPtr in
                qa_signal_preconnect(h, urlPtr, client2.core.nowMs())
            }
            XCTAssertEqual(rc, 0)
            XCTAssertEqual(client2.state, .idle)

            var cmd = QASignalCommand()
            while true {
                let kind = qa_signal_poll_command(h, &cmd)
                if kind == Int32(QA_SIGNAL_CMD_NONE.rawValue) { break }
                if kind == Int32(QA_SIGNAL_CMD_DIAL.rawValue) { unusedLinkID = cmd.link_id }
            }
            XCTAssertNotEqual(unusedLinkID, 0)

            let link = PiccoloTransportManager.LinkHandle(id: unusedLinkID, transport: .tcp)
            link.connection = loopback2.client
            link.connected = true
            client2.core.transport.links[unusedLinkID] = link
            qa_signal_on_link_connected(h, unusedLinkID, client2.core.nowMs())
            client2.core.drain(engineQueue: client2.engineQueue)
            XCTAssertEqual(client2.state, .idle)
        }

        loopback2.server.receive(minimumIncompleteLength: 1, maximumLength: 64) { _, _, isComplete, error in
            if isComplete || error != nil {
                let first = cancelledOnce.withValue { done -> Bool in
                    if done { return false }
                    done = true
                    return true
                }
                if first { cancelled.fulfill() }
            }
        }

        await client2.leave()
        await fulfillment(of: [cancelled], timeout: 2.0)
        client2.engineQueue.sync {
            XCTAssertNil(client2.core.transport.links[unusedLinkID], "leave() must remove unused preconnect link")
        }
        XCTAssertEqual(client2.state, .closed)

        do {
            try await client2.preconnect(url: "127.0.0.1:443")
            XCTFail("preconnect() after leave() must throw PiccoloError.closed")
        } catch PiccoloError.closed {
            // expected
        }
    }
}
