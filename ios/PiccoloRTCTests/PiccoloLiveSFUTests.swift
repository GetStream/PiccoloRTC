import Foundation
import Security
import XCTest

@testable import PiccoloRTC

/// Opt-in live E2E tests against a deployed Pronto (production_canary vp6)
/// video-sfu instance running Envoy :443 split listeners.
///
/// Set `PICCOLO_LIVE_MINT_URL=http://127.0.0.1:18771/mint` (from
/// `video-sfu/test/piccololive/cmd/livepeer`) to run; skipped cleanly in CI.
final class PiccoloLiveSFUTests: XCTestCase {
    private struct MintResponse: Decodable, Sendable {
        let user_id: String
        let call_cid: String
        let sfu_host: String
        let sfu_hostname: String
        let wss_url: String
        let token: String
        let companion_id: String
    }

    private final class StubAudioAdapter: PiccoloAudioAdapter, @unchecked Sendable {
        private let lock = NSLock()
        private var _rxPackets: Int = 0
        private var _rxRedPackets: Int = 0
        private var _rxRtxPackets: Int = 0
        private var _sendRTCP: (@Sendable (Data) -> Void)?
        private var _isQUIC: (@Sendable () -> Bool)?
        private var _red = true
        private var _rtx = true
        private var _rtxSSRC: UInt32 = 0
        private var _started = false
        private var _muted = false
        private var _outputMuted = false
        private var _onRTP: (@Sendable (Data) -> Void)?
        private var _ssrc: UInt32 = 0

        var currentRoute: AudioRoute { .speaker }
        var levels: AudioLevels { AudioLevels(rx: 0, tx: 0) }
        var inputDevices: [AudioDevice] { [] }
        var outputDevices: [AudioDevice] { [] }

        var rxPackets: Int { lock.withLock { _rxPackets } }
        var rxRedPackets: Int { lock.withLock { _rxRedPackets } }
        var rxRtxPackets: Int { lock.withLock { _rxRtxPackets } }
        var configuredRed: Bool { lock.withLock { _red } }
        var configuredRtx: Bool { lock.withLock { _rtx } }
        var configuredRtxSSRC: UInt32 { lock.withLock { _rtxSSRC } }

        func setMuted(_ muted: Bool) { lock.withLock { _muted = muted } }
        func setDTX(_ enabled: Bool) {}
        func setOutputMuted(_ muted: Bool) { lock.withLock { _outputMuted = muted } }
        func setInputDevice(_ id: String?) {}
        func setOutputDevice(_ id: String?) {}
        func setRoute(_ route: AudioRoute) {}
        func setEchoCancellation(_ enabled: Bool) {}
        func setProcessor(_ processor: AudioEngine.AudioProcessor?) {}

        func configureRedundancy(
            red: Bool,
            rtx: Bool,
            redPayloadType: UInt8,
            rtxPayloadType: UInt8,
            rtxSSRC: UInt32,
            isQUIC: @escaping @Sendable () -> Bool,
            sendRTCP: @escaping @Sendable (Data) -> Void
        ) {
            lock.withLock {
                _red = red
                _rtx = rtx
                _rtxSSRC = rtxSSRC
                _isQUIC = isQUIC
                _sendRTCP = sendRTCP
            }
        }

        func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Void) throws {
            lock.withLock {
                _ssrc = ssrc
                _onRTP = onRTP
                _started = true
            }
        }

        func stop() {
            lock.withLock {
                _started = false
                _onRTP = nil
            }
        }

        func enqueueInboundRTP(_ pkt: InboundRTPPacket) {
            lock.withLock {
                _rxPackets += 1
                if pkt.isRED { _rxRedPackets += 1 }
                if pkt.isRTX { _rxRtxPackets += 1 }
            }
        }

        func handleInboundRTCP(_ data: Data) {}
        func dropReceiver(sessionID: String) {}
        func qst1Snapshot() -> ([RxStats], AudioHealth) { ([], AudioHealth()) }

        func sendOpusFrame(seq: UInt16, ts: UInt32, payload: [UInt8]) {
            let (ssrc, cb, started) = lock.withLock { (_ssrc, _onRTP, _started) }
            guard started, let cb else { return }
            var buf = Data(count: 12 + payload.count)
            buf[0] = 0x80
            buf[1] = 96
            buf[2] = UInt8(seq >> 8)
            buf[3] = UInt8(seq & 0xff)
            buf[4] = UInt8((ts >> 24) & 0xff)
            buf[5] = UInt8((ts >> 16) & 0xff)
            buf[6] = UInt8((ts >> 8) & 0xff)
            buf[7] = UInt8(ts & 0xff)
            buf[8] = UInt8((ssrc >> 24) & 0xff)
            buf[9] = UInt8((ssrc >> 16) & 0xff)
            buf[10] = UInt8((ssrc >> 8) & 0xff)
            buf[11] = UInt8(ssrc & 0xff)
            for (i, b) in payload.enumerated() {
                buf[12 + i] = b
            }
            cb(buf)
        }
    }

    private func fetchMint(prefix: String) async throws -> MintResponse {
        guard let base = ProcessInfo.processInfo.environment["PICCOLO_LIVE_MINT_URL"], !base.isEmpty else {
            throw XCTSkip("PICCOLO_LIVE_MINT_URL not set; skipping live Pronto SFU test")
        }
        let url = URL(string: "\(base)?prefix=\(prefix)")!
        let (data, resp) = try await URLSession.shared.data(from: url)
        guard let http = resp as? HTTPURLResponse, (200..<300).contains(http.statusCode) else {
            XCTFail("mint failed: \(resp)")
            throw URLError(.badServerResponse)
        }
        return try JSONDecoder().decode(MintResponse.self, from: data)
    }

    private func waitUntil(timeout: TimeInterval = 10, _ pred: () -> Bool) async throws {
        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            if pred() { return }
            try await Task.sleep(nanoseconds: 50_000_000)
        }
        XCTFail("timed out waiting for condition")
    }

    /// Runs against `examples/showcase/sfu`; set `PICCOLO_SHOWCASE_CONTROL_URL=http://127.0.0.1:14545`.
    /// Pins the transport to QUIC so a TCP fallback can't hide broken datagrams or a lost LEAVE.
    func testShowcaseQUICReceivesDatagramsAndLeaveRemovesSession() async throws {
        struct Status: Decodable {
            struct Node: Decodable { let addr: String }
            struct Session: Decodable { let session_id: String }
            let call_cid: String
            let nodes: [Node]
            let sessions: [Session]
        }
        guard let base = ProcessInfo.processInfo.environment["PICCOLO_SHOWCASE_CONTROL_URL"], !base.isEmpty else {
            throw XCTSkip("PICCOLO_SHOWCASE_CONTROL_URL not set; skipping live showcase SFU test")
        }
        func status() async throws -> Status {
            try await JSONDecoder().decode(Status.self, from: URLSession.shared.data(from: URL(string: "\(base)/status")!).0)
        }
        let (der, _) = try await URLSession.shared.data(from: URL(string: "\(base)/ca.der")!)
        let anchor = try XCTUnwrap(SecCertificateCreateWithData(nil, der as CFData))
        let initial = try await status()

        for _ in 0..<5 {
            let adapter = StubAudioAdapter()
            let call = try PiccoloCall(
                config: .init(
                    options: ClientOptions(transportMode: .quic, pinnedAnchor: anchor),
                    auth: .json(["user_id": "ios-live-test"]),
                    audio: .init(startOutputMuted: true, managesAudioSession: false),
                    statsInterval: 0.5,
                    watchNetwork: false,
                    url: XCTUnwrap(initial.nodes.first).addr,
                    callCID: initial.call_cid
                ),
                audio: adapter
            )
            try await call.join()
            try await waitUntil { call.state.connection == .attached }
            XCTAssertEqual(call.state.transport, .quic)
            try await waitUntil(timeout: 5) { adapter.rxPackets >= 5 }

            let sid = call.state.sessionID
            await call.leave()
            try await Task.sleep(nanoseconds: 700_000_000)
            let remaining = try await status().sessions.map(\.session_id)
            XCTAssertFalse(remaining.contains(sid), "LEAVE never reached the SFU")
        }
    }

    /// Same server as above. Breaks the connection in every way a phone does, on each transport.
    func testShowcaseRecoversFromEveryDisruption() async throws {
        struct Status: Decodable {
            struct Node: Decodable { let addr: String; let wss_url: String }
            struct Session: Decodable { let session_id: String; let user_id: String; let connected: Bool }
            let call_cid: String
            let nodes: [Node]
            let sessions: [Session]
        }
        guard let base = ProcessInfo.processInfo.environment["PICCOLO_SHOWCASE_CONTROL_URL"], !base.isEmpty else {
            throw XCTSkip("PICCOLO_SHOWCASE_CONTROL_URL not set; skipping live showcase SFU test")
        }
        func status() async throws -> Status {
            try await JSONDecoder().decode(Status.self, from: URLSession.shared.data(from: URL(string: "\(base)/status")!).0)
        }
        func post(_ path: String, _ body: [String: String]) async throws {
            var req = URLRequest(url: URL(string: "\(base)/\(path)")!)
            req.httpMethod = "POST"
            req.setValue("application/json", forHTTPHeaderField: "Content-Type")
            req.httpBody = try JSONEncoder().encode(body)
            let (_, resp) = try await URLSession.shared.data(for: req)
            XCTAssertEqual((resp as? HTTPURLResponse)?.statusCode, 200, path)
        }
        let (der, _) = try await URLSession.shared.data(from: URL(string: "\(base)/ca.der")!)
        let anchor = try XCTUnwrap(SecCertificateCreateWithData(nil, der as CFData))
        let initial = try await status()
        let node = try XCTUnwrap(initial.nodes.first)

        for mode in [TransportMode.quic, .tcp, .ws] {
            let user = "ios-reconnect-\(mode)"
            let adapter = StubAudioAdapter()
            let call = try PiccoloCall(
                config: .init(
                    options: ClientOptions(transportMode: mode, pinnedAnchor: anchor),
                    auth: .json(["user_id": .string(user)]),
                    audio: .init(startOutputMuted: true, managesAudioSession: false),
                    statsInterval: nil,
                    watchNetwork: false,
                    url: mode == .ws ? node.wss_url : node.addr,
                    callCID: initial.call_cid
                ),
                audio: adapter
            )
            try await call.join()
            try await waitUntil { call.state.connection == .attached }
            let sid = call.state.sessionID
            let client = call.client
            func signal(_ body: (PiccoloTransportManager) -> Void) {
                client.engineQueue.sync { body(client.core.transport) }
            }
            // Only the paths reported below count.
            signal { $0.stopPathMonitor(); $0.onPath?(true, "en0") }

            let disruptions: [(String, () async throws -> Void)] = [
                ("server drops the link", { try await post("drop", ["session_id": sid]) }),
                ("Wi-Fi to cellular", { signal { $0.onPath?(true, "pdp_ip0") } }),
                ("offline, then back", {
                    signal { $0.onPath?(false, "") }
                    try await Task.sleep(nanoseconds: 500_000_000)
                    signal { $0.onPath?(true, "pdp_ip0") }
                }),
                ("app foregrounded", { call.networkChanged() }),
                ("dropped while offline", {
                    signal { $0.onPath?(false, "") }
                    try await post("drop", ["session_id": sid])
                    try await Task.sleep(nanoseconds: 1_000_000_000)
                    signal { $0.onPath?(true, "en0") }
                }),
            ]
            for (name, disrupt) in disruptions {
                let context = "\(mode): \(name)"
                let generation = call.state.generation
                try await disrupt()
                try await waitUntil { call.state.generation > generation && call.state.connection == .attached }
                let packets = adapter.rxPackets
                try await waitUntil(timeout: 5) { adapter.rxPackets >= packets + 5 }
                XCTAssertEqual(call.state.sessionID, sid, "\(context): same session")
                let mine = try await status().sessions.filter { $0.user_id == user }
                XCTAssertEqual(mine.map(\.session_id), [sid], "\(context): seen once")
                XCTAssertEqual(mine.map(\.connected), [true], "\(context): seen as connected")
            }
            await call.leave()
        }
    }

    func testLiveProntoAutoFallbackDefaultRedRtxEventsAndResume() async throws {
        let mint = try await fetchMint(prefix: "ios-tcp")
        let adapter = StubAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                auth: .token(mint.token),
                audio: .init(
                    payloadType: 96,
                    dtx: true,
                    startMuted: false,
                    startOutputMuted: true,
                    autoPublishWhenGranted: true,
                    managesAudioSession: false,
                    red: true,
                    rtx: true
                ),
                statsInterval: 0.5,
                watchNetwork: false,
                url: mint.sfu_host,
                callCID: mint.call_cid
            ),
            audio: adapter
        )
        XCTAssertTrue(adapter.configuredRed)
        XCTAssertTrue(adapter.configuredRtx)
        XCTAssertNotEqual(adapter.configuredRtxSSRC, 0)

        final class EventBox: @unchecked Sendable {
            let lock = NSLock()
            var chatReply = false
            var blobAck = false
            var reactionEcho = false
        }
        let box = EventBox()
        let off1 = call.onEvent("chat.reply") { data in
            if String(decoding: data, as: UTF8.self).contains("go-companion") {
                box.lock.withLock { box.chatReply = true }
            }
        }
        let off2 = call.onEvent("blob.ack") { data in
            let s = String(decoding: data, as: UTF8.self)
            if s.contains("12288") && s.contains("true") {
                box.lock.withLock { box.blobAck = true }
            }
        }
        let off3 = call.onEvent("reaction.echo") { data in
            if String(decoding: data, as: UTF8.self).contains("true") {
                box.lock.withLock { box.reactionEcho = true }
            }
        }
        defer { off1(); off2(); off3() }

        try await call.join()
        defer { Task { await call.leave() } }

        try await waitUntil(timeout: 12) { call.state.connection == .attached }
        XCTAssertTrue([.quic, .tcp].contains(call.state.transport ?? .ws), "expected quic or tcp fallback, got \(String(describing: call.state.transport))")
        try await waitUntil { call.state.participants.contains(where: { $0.userID == mint.companion_id }) }
        try await waitUntil { adapter.rxPackets >= 3 }
        if call.state.transport == .tcp {
            XCTAssertEqual(adapter.rxRedPackets, 0, "TCP fallback must not receive RED PT 63")
        }

        // Send live Opus frames + mute/unmute
        for i in 1...5 {
            adapter.sendOpusFrame(seq: UInt16(i), ts: UInt32(i * 960), payload: [0xf8, 0xff, 0xfe, 0x11, 0x22])
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        await call.audio.setMuted(true)
        await call.audio.setMuted(false)

        // Custom events: reliable JSON, reliable 12 KiB fragmented binary, unreliable ephemeral
        let pattern = Data("PICO-12K".utf8)
        var blob = Data(capacity: 12 * 1024)
        while blob.count < 12 * 1024 { blob.append(pattern) }
        blob = blob.prefix(12 * 1024)
        try await call.send("chat.message", json: ["text": "hello from ios"])
        try await call.send("blob.sync", data: blob)
        _ = try call.sendUnreliable("reaction.burst", json: ["emoji": "fire"])
        try await waitUntil {
            box.lock.withLock { box.chatReply && box.blobAck && box.reactionEcho }
        }

        // Live networkChanged() resume -> gen advances
        let genBefore = call.state.generation
        call.networkChanged()
        try await waitUntil(timeout: 12) {
            call.state.generation > genBefore && call.state.connection == .attached
        }
        await call.leave()
    }

    func testLiveProntoWSSOptOutAndListenerOnly() async throws {
        let mint1 = try await fetchMint(prefix: "ios-ws-optout")
        let adapter1 = StubAudioAdapter()
        let optOutCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(transportMode: .ws),
                auth: .token(mint1.token),
                audio: .init(
                    payloadType: 96,
                    startMuted: false,
                    startOutputMuted: true,
                    autoPublishWhenGranted: true,
                    managesAudioSession: false,
                    red: false,
                    rtx: false
                ),
                statsInterval: nil,
                watchNetwork: false,
                url: mint1.wss_url,
                callCID: mint1.call_cid
            ),
            audio: adapter1
        )
        XCTAssertFalse(adapter1.configuredRed)
        XCTAssertFalse(adapter1.configuredRtx)
        try await optOutCall.join()
        try await waitUntil(timeout: 12) { optOutCall.state.connection == .attached }
        XCTAssertEqual(optOutCall.state.transport, .ws)
        try await waitUntil { adapter1.rxPackets >= 3 }
        XCTAssertEqual(adapter1.rxRedPackets, 0)
        await optOutCall.leave()

        let mint2 = try await fetchMint(prefix: "ios-listen")
        let adapter2 = StubAudioAdapter()
        let listenerCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(transportMode: .ws),
                auth: .token(mint2.token),
                audio: .init(
                    payloadType: 96,
                    startMuted: true,
                    startOutputMuted: true,
                    autoPublishWhenGranted: false,
                    managesAudioSession: false,
                    red: false,
                    rtx: false
                ),
                statsInterval: nil,
                watchNetwork: false,
                url: mint2.wss_url,
                callCID: mint2.call_cid
            ),
            audio: adapter2
        )
        try await listenerCall.join()
        try await waitUntil(timeout: 12) { listenerCall.state.connection == .attached }
        XCTAssertEqual(listenerCall.state.transport, .ws)
        try await waitUntil { adapter2.rxPackets >= 3 }
        await listenerCall.leave()
    }
}
