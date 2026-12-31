import Foundation
import os
@testable import PiccoloRTC
import XCTest

private final class MockAudioAdapter: PiccoloAudioAdapter, @unchecked Sendable {
    var mutedHistory: [Bool] = []
    var outputMutedHistory: [Bool] = []
    var dtxHistory: [Bool] = []
    var captureEnabledHistory: [Bool] = []
    var enqueuedPackets: [InboundRTPPacket] = []
    var droppedReceiverSessionIDs: [String] = []
    var startError: Error?
    var started = false
    var stopped = false

    func setMuted(_ muted: Bool) { mutedHistory.append(muted) }
    func setDTX(_ enabled: Bool) { dtxHistory.append(enabled) }
    func setOutputMuted(_ muted: Bool) { outputMutedHistory.append(muted) }
    func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Bool) throws {
        try start(ssrc: ssrc, payloadType: payloadType, captureEnabled: true, onRTP: onRTP)
    }
    func start(
        ssrc: UInt32,
        payloadType: UInt8,
        captureEnabled: Bool,
        onRTP: @escaping @Sendable (Data) -> Bool
    ) throws {
        if let startError { throw startError }
        started = true
        captureEnabledHistory.append(captureEnabled)
    }
    func stop() { stopped = true }
    func enqueueInboundRTP(_ pkt: InboundRTPPacket) { enqueuedPackets.append(pkt) }
    func dropReceiver(sessionID: String) { droppedReceiverSessionIDs.append(sessionID) }
    func qst1Snapshot() -> ([RxStats], AudioHealth) {
        ([RxStats(trackID: 1, sourceEpoch: 1, playedMs: 240, underruns: 0, bufferMs: 40)], AudioHealth())
    }
}

private final class RouteLevelsMockAdapter: PiccoloAudioAdapter, @unchecked Sendable {
    var currentRoute: AudioRoute = .bluetooth
    var levels: AudioLevels = AudioLevels(rx: 0.4, tx: 0.7)
    var inputDevices: [AudioDevice] = [
        AudioDevice(id: "mic-bt", name: "AirPods Mic", kind: .input, route: .bluetooth),
    ]
    var outputDevices: [AudioDevice] = [
        AudioDevice(id: "speaker", name: "Speaker", kind: .output, route: .speaker),
        AudioDevice(id: "earpiece", name: "Earpiece", kind: .output, route: .earpiece),
        AudioDevice(id: "out-bt", name: "AirPods", kind: .output, route: .bluetooth),
    ]
    var inputDeviceHistory: [String?] = []
    var outputDeviceHistory: [String?] = []
    var routeHistory: [AudioRoute] = []
    var echoCancellationHistory: [Bool] = []
    var processorSetCount = 0
    var lastProcessorIsNil = true

    func setMuted(_ muted: Bool) {}
    func setDTX(_ enabled: Bool) {}
    func setOutputMuted(_ muted: Bool) {}
    func setInputDevice(_ id: String?) { inputDeviceHistory.append(id) }
    func setOutputDevice(_ id: String?) { outputDeviceHistory.append(id) }
    func setRoute(_ route: AudioRoute) { routeHistory.append(route) }
    func setEchoCancellation(_ enabled: Bool) { echoCancellationHistory.append(enabled) }
    func setProcessor(_ processor: AudioEngine.AudioProcessor?) {
        processorSetCount += 1
        lastProcessorIsNil = processor == nil
    }
    func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Bool) throws {}
    func stop() {}
    func enqueueInboundRTP(_ pkt: InboundRTPPacket) {}
    func qst1Snapshot() -> ([RxStats], AudioHealth) { ([], AudioHealth()) }
}

private func nextEvent(from stream: AsyncStream<CallEvent>, timeout: TimeInterval = 1.0) async -> CallEvent? {
    await withTaskGroup(of: CallEvent?.self) { group in
        group.addTask {
            var it = stream.makeAsyncIterator()
            return await it.next()
        }
        group.addTask {
            try? await Task.sleep(nanoseconds: UInt64(timeout * 1_000_000_000))
            return nil
        }
        let first = await group.next() ?? nil
        group.cancelAll()
        return first
    }
}

private func nextState(from stream: AsyncStream<PiccoloCallState>, timeout: TimeInterval = 1.0) async -> PiccoloCallState? {
    await withTaskGroup(of: PiccoloCallState?.self) { group in
        group.addTask {
            var it = stream.makeAsyncIterator()
            return await it.next()
        }
        group.addTask {
            try? await Task.sleep(nanoseconds: UInt64(timeout * 1_000_000_000))
            return nil
        }
        let first = await group.next() ?? nil
        group.cancelAll()
        return first
    }
}

private final class StateRecorder: @unchecked Sendable {
    private var lock = os_unfair_lock()
    private var items: [PiccoloCallState] = []

    func append(_ s: PiccoloCallState) {
        os_unfair_lock_lock(&lock)
        items.append(s)
        os_unfair_lock_unlock(&lock)
    }

    func all() -> [PiccoloCallState] {
        os_unfair_lock_lock(&lock)
        let copy = items
        os_unfair_lock_unlock(&lock)
        return copy
    }
}

private func makeRTPPacket(participantID: UInt32, publisherSessionID: String = "", seq: UInt8 = 1) -> InboundRTPPacket {
    InboundRTPPacket(
        generation: 1,
        ssrc: 100 + participantID,
        payloadType: 96,
        participantID: participantID,
        trackID: 1,
        receiverID: participantID,
        layerIndex: 0,
        trackType: .audio,
        codec: .opus,
        isRTX: false,
        isRED: false,
        publisherSessionID: publisherSessionID,
        data: Data([0x80, 96, 0, seq, 0, 0, 0, 0, 0, 0, 0, 1, 0xAA])
    )
}

private func makeParticipant(id: UInt32, sessionID: String) -> Participant {
    Participant(
        participantID: id,
        backstage: false,
        userID: "user-\(id)",
        sessionID: sessionID,
        tracks: [],
        metadata: nil
    )
}

private actor Counter {
    var values: [String] = []
    func append(_ s: String) { values.append(s) }
    func all() -> [String] { values }
}

private struct ChatPayload: Codable, Sendable, Equatable {
    let userName: String
    let messageText: String
}

final class PiccoloCallTests: XCTestCase {
    func testAuthEncodesTokenJSONProviderAndEncodable() async throws {
        let stringToken = PiccoloAuth.token("raw-jwt")
        let stringData = await stringToken.resolve(reason: "join")
        XCTAssertEqual(String(data: try XCTUnwrap(stringData), encoding: .utf8), "raw-jwt")

        let rawToken = PiccoloAuth.token(Data("byte-jwt".utf8))
        let rawData = await rawToken.resolve(reason: "join")
        XCTAssertEqual(String(data: try XCTUnwrap(rawData), encoding: .utf8), "byte-jwt")

        let jsonAuth: PiccoloAuth = .json([
            "user_id": "alice",
            "roles": ["speaker"],
            "level": 2,
            "pro": true,
            "note": nil,
        ])
        let resolved = await jsonAuth.resolve(reason: "join")
        let obj = try XCTUnwrap(try JSONSerialization.jsonObject(with: XCTUnwrap(resolved)) as? [String: Any])
        XCTAssertEqual(obj["user_id"] as? String, "alice")
        XCTAssertEqual(obj["roles"] as? [String], ["speaker"])
        XCTAssertEqual(obj["level"] as? Int, 2)
        XCTAssertEqual(obj["pro"] as? Bool, true)
        XCTAssertTrue(obj["note"] is NSNull)

        let stringProvider = PiccoloAuth.provider { reason in "str-\(reason)" }
        let stringProviderData = await stringProvider.resolve(reason: "refresh")
        XCTAssertEqual(String(data: try XCTUnwrap(stringProviderData), encoding: .utf8), "str-refresh")

        let dataProvider = PiccoloAuth.provider { reason in Data("bin-\(reason)".utf8) }
        let dataProviderData = await dataProvider.resolve(reason: "refresh")
        XCTAssertEqual(String(data: try XCTUnwrap(dataProviderData), encoding: .utf8), "bin-refresh")

        struct CustomPayload: Encodable {
            let user_id: String
            let roles: [String]
        }
        let encodableAuth = try PiccoloAuth.encodable(CustomPayload(user_id: "bob", roles: ["listener"]))
        let encData = await encodableAuth.resolve(reason: "join")
        let encObj = try XCTUnwrap(try JSONSerialization.jsonObject(with: XCTUnwrap(encData)) as? [String: Any])
        XCTAssertEqual(encObj["user_id"] as? String, "bob")
        XCTAssertEqual(encObj["roles"] as? [String], ["listener"])
    }

    func testCallAudioControllerControlsAndEscapeHatch() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .json(["user_id": "ios"]),
                audio: .init(dtx: true, startMuted: false, startOutputMuted: false),
                watchNetwork: false
            ),
            audio: adapter
        )

        XCTAssertTrue(call.audio.adapter === adapter)
        XCTAssertEqual(adapter.dtxHistory, [true])
        XCTAssertEqual(adapter.mutedHistory, [true]) // muted until granted
        XCTAssertEqual(adapter.outputMutedHistory, [false])
        XCTAssertFalse(call.audio.isOutputMuted)
        XCTAssertFalse(call.audio.canPublish)
        XCTAssertEqual(call.audio.playedMs, 0)
        XCTAssertEqual(call.audio.underruns, 0)

        call.audio.setOutputMuted(true)
        XCTAssertTrue(call.audio.isOutputMuted)
        XCTAssertEqual(adapter.outputMutedHistory.last, true)

        await call.audio.setMuted(true)
        XCTAssertTrue(call.audio.isMuted)
        XCTAssertEqual(adapter.mutedHistory.last, true)
    }

    func testOnEventTypedDecodableAndUnsubscribe() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .json(["user_id": "ios"]),
                watchNetwork: false
            ),
            audio: adapter
        )

        let rawHits = Counter()
        let decodedHits = Counter()

        let unsubRaw = call.onEvent("chat.message") { data in
            Task { await rawHits.append(String(decoding: data, as: UTF8.self)) }
        }
        let decoder = JSONDecoder()
        decoder.keyDecodingStrategy = .convertFromSnakeCase
        let unsubTyped = call.onEvent("chat.message", as: ChatPayload.self, decoder: decoder) { payload in
            Task { await decodedHits.append("\(payload.userName):\(payload.messageText)") }
        }

        let first = Data(#"{"user_name":"aria","message_text":"hello"}"#.utf8)
        let bad = Data("not-json".utf8)
        let second = Data(#"{"user_name":"aria","message_text":"after"}"#.utf8)

        await call.handle(.customEvent(name: "chat.message", data: first))
        await call.handle(.customEvent(name: "chat.message", data: bad))
        unsubRaw()
        unsubTyped()
        await call.handle(.customEvent(name: "chat.message", data: second))

        // Wait briefly for child Tasks appended above to finish.
        try await Task.sleep(nanoseconds: 50_000_000)
        let raws = await rawHits.all()
        let decoded = await decodedHits.all()
        XCTAssertEqual(raws.count, 2)
        XCTAssertEqual(decoded, ["aria:hello"])

        // Unreliable send before join is synchronous and returns false.
        XCTAssertFalse(call.sendUnreliable("reaction.burst", data: Data([1])))

        // Terminal .closed clears stale session identity.
        await call.handle(.attached(AttachedInfo(
            sessionID: "sess-1",
            selfParticipantID: 42,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
            generation: 1,
            url: "127.0.0.1:14543",
            transport: .quic,
            mediaCapable: true
        )))
        XCTAssertEqual(call.sessionID, "sess-1")
        XCTAssertEqual(call.selfParticipantID, 42)
        await call.handle(.closed(code: .kicked, reason: "kicked"))
        XCTAssertEqual(call.sessionID, "")
        XCTAssertEqual(call.selfParticipantID, 0)
        XCTAssertFalse(call.audio.canPublish)
    }

    func testAudioEngineControlsAreSafeBeforeStart() {
        let engine = AudioEngine()
        engine.setOutputMuted(true)
        engine.setOutputMuted(false)
        engine.setInputDevice(nil)
        engine.setOutputDevice("speaker")
        engine.setOutputDevice("earpiece")
        engine.setOutputDevice(nil)
        engine.setRoute(.earpiece)
        engine.setRoute(.speaker)
        engine.setRoute(.unknown)
        XCTAssertEqual(engine.levels, .zero)
    }

    func testAudioStartFailedAndMicPermissionDeniedEmitErrors() async throws {
        // 1. Mic permission denied emits mic_permission_denied without starting adapter.
        let deniedAdapter = MockAudioAdapter()
        let deniedCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: deniedAdapter
        )
        deniedCall.audio.requestRecordPermission = { false }
        await deniedCall.audio.ensureStartedAndPublished()
        let deniedEvent = await nextEvent(from: deniedCall.events)
        guard case let .error(code: deniedCode, message: _) = deniedEvent else {
            return XCTFail("expected .error event for mic permission denied, got \(String(describing: deniedEvent))")
        }
        XCTAssertEqual(deniedCode, "mic_permission_denied")
        XCTAssertTrue(deniedAdapter.started, "Playout-only startup must run when mic permission is denied")
        XCTAssertEqual(deniedAdapter.captureEnabledHistory, [false], "Mic capture must NOT start when permission is denied")

        // 2. adapter.start throw emits audio_start_failed with error description.
        let failingAdapter = MockAudioAdapter()
        let boom = NSError(domain: "PiccoloTest", code: 42, userInfo: [NSLocalizedDescriptionKey: "hardware busy"])
        failingAdapter.startError = boom
        let failingCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: failingAdapter
        )
        failingCall.audio.requestRecordPermission = { true }
        await failingCall.audio.ensureStartedAndPublished()
        let startEvent = await nextEvent(from: failingCall.events)
        guard case let .error(code: startCode, message: startMsg) = startEvent else {
            return XCTFail("expected .error event for audio start failure, got \(String(describing: startEvent))")
        }
        XCTAssertEqual(startCode, "audio_start_failed")
        XCTAssertTrue(startMsg.contains("hardware busy"), "unexpected message: \(startMsg)")
    }

    func testManagesAudioSessionForwardedToDefaultAudioAdapter() throws {
        let engine = AudioEngine()
        XCTAssertTrue(engine.managesAudioSession)
        let adapter = DefaultAudioAdapter(engine: engine)
        _ = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(managesAudioSession: false),
                watchNetwork: false
            ),
            audio: adapter
        )
        XCTAssertFalse(engine.managesAudioSession)
    }

    func testAudioRouteDevicesAndLevelsForwardingAndDefaults() throws {
        // Default protocol extensions keep minimal custom adapters source-compatible.
        let defaultMock = MockAudioAdapter()
        let defaultCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: defaultMock
        )
        XCTAssertEqual(defaultCall.audio.route, .unknown)
        XCTAssertEqual(defaultCall.audio.levels, .zero)
        XCTAssertTrue(defaultCall.audio.inputDevices.isEmpty)
        XCTAssertTrue(defaultCall.audio.outputDevices.isEmpty)
        defaultCall.audio.setInputDevice("any")
        defaultCall.audio.setOutputDevice("speaker")
        defaultCall.audio.setRoute(.earpiece)
        defaultCall.audio.setRoute(.speaker)

        // Custom adapter returning live route, devices, and levels forwards cleanly.
        let custom = RouteLevelsMockAdapter()
        let customCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: custom
        )
        XCTAssertEqual(customCall.audio.route, .bluetooth)
        XCTAssertEqual(customCall.audio.levels, AudioLevels(rx: 0.4, tx: 0.7))
        XCTAssertEqual(customCall.audio.inputDevices.map(\.id), ["mic-bt"])
        XCTAssertEqual(customCall.audio.outputDevices.map(\.id), ["speaker", "earpiece", "out-bt"])

        customCall.audio.setInputDevice("mic-bt")
        customCall.audio.setInputDevice(nil)
        XCTAssertEqual(custom.inputDeviceHistory, ["mic-bt", nil])

        customCall.audio.setOutputDevice("out-bt")
        customCall.audio.setOutputDevice("speaker")
        customCall.audio.setOutputDevice(nil)
        XCTAssertEqual(custom.outputDeviceHistory, ["out-bt", "speaker", nil])

        customCall.audio.setRoute(.wired)
        XCTAssertEqual(custom.routeHistory, [.wired])
    }

    func testParticipantsAndPerParticipantLocalMuteDropsInboundRTP() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )

        let p1 = makeParticipant(id: 1, sessionID: "sess-a")
        let p2 = makeParticipant(id: 2, sessionID: "sess-b")
        await call.handle(.callState(CallState(
            epoch: 1,
            version: 1,
            truncated: false,
            total: 2,
            anonymous: 0,
            pins: [],
            participants: [p1, p2]
        )))
        XCTAssertEqual(call.participants, [p1, p2])

        XCTAssertFalse(call.audio.isParticipantMuted(sessionID: "sess-a"))
        call.audio.setParticipantMuted(sessionID: "sess-a", muted: true)
        XCTAssertTrue(call.audio.isParticipantMuted(sessionID: "sess-a"))

        // Dropped via participantID -> sessionID map even when publisherSessionID is empty.
        let mutedByPID = makeRTPPacket(participantID: 1, publisherSessionID: "", seq: 1)
        // Dropped via explicit publisherSessionID.
        let mutedBySID = makeRTPPacket(participantID: 99, publisherSessionID: "sess-a", seq: 2)
        // Forwarded for unmuted participant.
        let unmuted = makeRTPPacket(participantID: 2, publisherSessionID: "", seq: 3)
        call.handleInboundRTP(mutedByPID)
        call.handleInboundRTP(mutedBySID)
        call.handleInboundRTP(unmuted)
        XCTAssertEqual(adapter.enqueuedPackets, [unmuted])

        // Unmuting restores delivery.
        call.audio.setParticipantMuted(sessionID: "sess-a", muted: false)
        XCTAssertFalse(call.audio.isParticipantMuted(sessionID: "sess-a"))
        call.handleInboundRTP(mutedByPID)
        XCTAssertEqual(adapter.enqueuedPackets, [unmuted, mutedByPID])
        XCTAssertEqual(adapter.droppedReceiverSessionIDs, ["sess-a"])

        // Muting the same session again does not double-drop; unmuting does not drop.
        call.audio.setParticipantMuted(sessionID: "sess-a", muted: true)
        call.audio.setParticipantMuted(sessionID: "sess-a", muted: true)
        call.audio.setParticipantMuted(sessionID: "sess-a", muted: false)
        XCTAssertEqual(adapter.droppedReceiverSessionIDs, ["sess-a", "sess-a"])

        // .closed clears participants and local mute state.
        call.audio.setParticipantMuted(sessionID: "sess-b", muted: true)
        await call.handle(.closed(code: .leave, reason: "bye"))
        XCTAssertTrue(call.participants.isEmpty)
        XCTAssertFalse(call.audio.isParticipantMuted(sessionID: "sess-b"))
    }

    func testCancellingClientEventsDoesNotStopCallEvents() async throws {
        let call = try PiccoloCall(config: .init(auth: .token("jwt")), audio: MockAudioAdapter())
        let stream = call.client.events
        let reader = Task { for await _ in stream {} }
        reader.cancel()
        await reader.value

        let event = CallEvent.closed(code: .leave, reason: "done")
        call.client.engineQueue.sync { call.client.core.emitEvent(event) }
        let received = await nextEvent(from: call.events)
        XCTAssertEqual(received, event)
        let finished = expectation(description: "state stream finished")
        let states = call.states
        let consumer = Task {
            for await _ in states {}
            finished.fulfill()
        }
        await fulfillment(of: [finished], timeout: 1)
        consumer.cancel()
    }

    func testClosedResetsCallStatsPlayedMsAndUnderruns() async throws {
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: MockAudioAdapter()
        )
        call.audio.recordStats(playedMs: 1200, underruns: 4)
        XCTAssertEqual(call.state.stats.playedMs, 1200)
        XCTAssertEqual(call.state.stats.underruns, 4)

        await call.handle(.closed(code: .leave, reason: "done"))
        XCTAssertEqual(call.state.stats.playedMs, 0)
        XCTAssertEqual(call.state.stats.underruns, 0)
    }

    func testAudioEngineDropReceiverPreventsUnderrunsAndPacketLoss() {
        let engine = AudioEngine()
        let pkt = makeRTPPacket(participantID: 7, publisherSessionID: "sess-drop", seq: 1)

        engine.workQueue.sync {
            engine.handleInboundRTP(pkt)
        }
        engine.flushStatsSnapshot()
        XCTAssertEqual(engine.qst1Snapshot().0.count, 1)

        engine.dropReceiver(sessionID: "sess-drop")
        engine.flushStatsSnapshot()
        XCTAssertEqual(engine.qst1Snapshot().0.count, 0)

        engine.workQueue.sync {
            for _ in 0..<20 {
                engine.mixAndQueuePlayoutFrame()
            }
        }
        let (tracks, _) = engine.qst1Snapshot()
        XCTAssertTrue(tracks.isEmpty)
        let totalUnderruns = tracks.reduce(UInt32(0)) { $0 &+ $1.underruns }
        let totalLost = tracks.reduce(UInt32(0)) { $0 &+ $1.packetsLost }
        XCTAssertEqual(totalUnderruns, 0)
        XCTAssertEqual(totalLost, 0)
    }

    func testDefaultAudioAdapterRouteChangeTriggersOnState() throws {
        let adapter = DefaultAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: adapter
        )
        let exp = expectation(description: "onState called on engine.onRouteChange")
        let unsub = call.onState { _ in exp.fulfill() }
        defer { unsub() }

        adapter.engine.onRouteChange?()
        wait(for: [exp], timeout: 1.0)
    }

    func testEchoCancellationForwardsToAdapter() throws {
        let defaultMock = RouteLevelsMockAdapter()
        let defaultCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: defaultMock
        )
        XCTAssertTrue(defaultCall.audio.isEchoCancellationEnabled)
        XCTAssertEqual(defaultMock.echoCancellationHistory, [true])

        defaultCall.audio.setEchoCancellation(false)
        XCTAssertFalse(defaultCall.audio.isEchoCancellationEnabled)
        defaultCall.audio.setEchoCancellation(true)
        XCTAssertTrue(defaultCall.audio.isEchoCancellationEnabled)
        XCTAssertEqual(defaultMock.echoCancellationHistory, [true, false, true])

        let disabledMock = RouteLevelsMockAdapter()
        let disabledCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(echoCancellation: false),
                watchNetwork: false
            ),
            audio: disabledMock
        )
        XCTAssertFalse(disabledCall.audio.isEchoCancellationEnabled)
        XCTAssertEqual(disabledMock.echoCancellationHistory, [false])
    }

    func testSetProcessorForwardsToAdapterAndRunsBeforeEncode() throws {
        // 1. Call controller forwards set/clear to adapter.
        let mock = RouteLevelsMockAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: mock
        )
        call.audio.setProcessor { _ in }
        XCTAssertEqual(mock.processorSetCount, 1)
        XCTAssertFalse(mock.lastProcessorIsNil)
        call.audio.setProcessor(nil)
        XCTAssertEqual(mock.processorSetCount, 2)
        XCTAssertTrue(mock.lastProcessorIsNil)

        // 2. AudioEngine invokes processor on workQueue with 960 samples before RMS and Opus encode.
        final class ProcessorProbe: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var callCount = 0
            var sampleCount = 0
            var ranOnWorkQueue = false
            var rtpCount = 0
            func record(count: Int, onQueue: Bool) {
                os_unfair_lock_lock(&lock)
                callCount += 1
                sampleCount = count
                ranOnWorkQueue = onQueue
                os_unfair_lock_unlock(&lock)
            }
            func recordRTP() {
                os_unfair_lock_lock(&lock)
                rtpCount += 1
                os_unfair_lock_unlock(&lock)
            }
        }

        let engine = AudioEngine()
        defer { engine.stop() }
        let probe = ProcessorProbe()
        let qKey = DispatchSpecificKey<Bool>()
        engine.workQueue.setSpecific(key: qKey, value: true)
        engine.workQueue.sync {
            engine.sendSSRC = 0x1234
            engine.captureEnabled = true
            engine.syncTxConfig(preserveClock: false)
            engine.onRTP = { _ in probe.recordRTP(); return true }
            engine.encodeScratch = [Float](repeating: 0.5, count: AudioEngine.frameSamples)
        }

        engine.setProcessor { buf in
            probe.record(count: buf.count, onQueue: DispatchQueue.getSpecific(key: qKey) == true)
            for i in 0..<buf.count { buf[i] = 0.0 }
        }
        engine.workQueue.sync {
            engine.encodeFrame()
        }
        XCTAssertEqual(probe.callCount, 1)
        XCTAssertEqual(probe.sampleCount, AudioEngine.frameSamples)
        XCTAssertTrue(probe.ranOnWorkQueue)
        XCTAssertEqual(probe.rtpCount, 1)
        XCTAssertEqual(engine.levels.tx, 0.0, accuracy: 0.0001)

        // Clearing with nil skips processor and preserves raw input RMS (~0.5).
        engine.setProcessor(nil)
        engine.workQueue.sync {
            engine.encodeScratch = [Float](repeating: 0.5, count: AudioEngine.frameSamples)
            engine.encodeFrame()
        }
        XCTAssertEqual(probe.callCount, 1)
        XCTAssertEqual(probe.rtpCount, 2)
        XCTAssertEqual(engine.levels.tx, 0.5, accuracy: 0.001)
    }

    func testZeroArgJoinThrowsInvalidArgumentWhenURLOrCallCIDMissing() async throws {
        let missingURL = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false,
                url: nil,
                callCID: "default:room-1"
            ),
            audio: MockAudioAdapter()
        )
        do {
            try await missingURL.join()
            XCTFail("expected invalidArgument for missing url")
        } catch PiccoloError.invalidArgument {
            // expected
        }

        let emptyCID = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false,
                url: "https://example.test",
                callCID: ""
            ),
            audio: MockAudioAdapter()
        )
        do {
            try await emptyCID.join()
            XCTFail("expected invalidArgument for empty callCID")
        } catch PiccoloError.invalidArgument {
            // expected
        }
    }

    func testCallStatsSnapshotAndQualityDerivation() async throws {
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: MockAudioAdapter()
        )

        let initial = call.stats
        XCTAssertEqual(initial.state, .idle)
        XCTAssertNil(initial.transport)
        XCTAssertEqual(initial.playedMs, 0)
        XCTAssertEqual(initial.underruns, 0)
        XCTAssertEqual(initial.quality, .unknown)

        await call.handle(.attached(AttachedInfo(
            sessionID: "s1",
            selfParticipantID: 7,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
            generation: 2,
            url: "127.0.0.1:4433",
            transport: .quic,
            mediaCapable: true
        )))
        XCTAssertEqual(call.stats.transport, .quic)

        // 1000 ms = 50 frames: 0 -> excellent, 1 (2%) -> good, 3 (6%) -> fair, 5 (10%) -> poor
        call.audio.recordStats(playedMs: 1000, underruns: 0)
        XCTAssertEqual(call.stats.quality, .excellent)
        XCTAssertEqual(call.stats.playedMs, 1000)

        call.audio.recordStats(playedMs: 1000, underruns: 1)
        XCTAssertEqual(call.stats.quality, .good)

        call.audio.recordStats(playedMs: 1000, underruns: 3)
        XCTAssertEqual(call.stats.quality, .fair)

        call.audio.recordStats(playedMs: 1000, underruns: 5)
        XCTAssertEqual(call.stats.quality, .poor)

        await call.handle(.closed(code: .leave, reason: "done"))
        XCTAssertNil(call.stats.transport)
    }

    func testUnifiedStateObserversAndStreamUpdates() async throws {
        let adapter = RouteLevelsMockAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.requestRecordPermission = { true }

        XCTAssertEqual(call.connection, .idle)
        XCTAssertEqual(call.state.connection, .idle)
        XCTAssertNil(call.state.transport)
        XCTAssertNil(call.state.grants)
        XCTAssertEqual(call.state.audio.route, .bluetooth)
        XCTAssertEqual(call.state.audio.levels, AudioLevels(rx: 0.4, tx: 0.7))
        XCTAssertFalse(call.state.audio.canPublish)
        XCTAssertFalse(call.state.audio.isMuted)
        XCTAssertFalse(call.state.audio.isOutputMuted)
        XCTAssertTrue(call.state.audio.mutedParticipants.isEmpty)

        let recorded = StateRecorder()
        let unsub = call.onState { recorded.append($0) }

        // 1. Attach updates transport, sessionID, selfParticipantID, and emits to stream + observer.
        await call.handle(.attached(AttachedInfo(
            sessionID: "sess-1",
            selfParticipantID: 10,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
            generation: 1,
            url: "127.0.0.1:4433",
            transport: .quic,
            mediaCapable: true
        )))
        let attachedState = await nextState(from: call.states)
        XCTAssertEqual(attachedState?.transport, .quic)
        XCTAssertEqual(attachedState?.sessionID, "sess-1")
        XCTAssertEqual(attachedState?.selfParticipantID, 10)

        // 2. CallState updates participants.
        let peer = makeParticipant(id: 20, sessionID: "sess-peer")
        await call.handle(.callState(CallState(
            epoch: 1,
            version: 1,
            truncated: false,
            total: 1,
            anonymous: 0,
            pins: [],
            participants: [peer]
        )))
        XCTAssertEqual(call.state.participants, [peer])

        // 3. Grants update grants and audio.canPublish coherently in a single snapshot.
        let grants = CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)
        await call.handle(.grantsChanged(grants))
        XCTAssertEqual(call.state.grants, grants)
        XCTAssertTrue(call.state.audio.canPublish)

        // 4. Mute, outputMuted, route, and participant mute updates.
        await call.audio.setMuted(true)
        XCTAssertTrue(call.state.audio.isMuted)
        call.audio.setOutputMuted(true)
        XCTAssertTrue(call.state.audio.isOutputMuted)
        call.audio.setRoute(.wired)
        XCTAssertEqual(adapter.routeHistory.last, .wired)
        call.audio.setParticipantMuted(sessionID: "sess-peer", muted: true)
        XCTAssertEqual(call.state.audio.mutedParticipants, ["sess-peer"])

        let beforeUnsub = recorded.all()
        XCTAssertTrue(beforeUnsub.contains { $0.sessionID == "sess-1" && $0.transport == .quic })
        XCTAssertTrue(beforeUnsub.contains { $0.participants == [peer] })
        XCTAssertTrue(beforeUnsub.contains { $0.grants == grants && $0.audio.canPublish })
        XCTAssertTrue(beforeUnsub.contains { $0.audio.isMuted })
        XCTAssertTrue(beforeUnsub.contains { $0.audio.isOutputMuted })
        XCTAssertTrue(beforeUnsub.contains { $0.audio.mutedParticipants == ["sess-peer"] })

        // 5. Unsubscribe stops observer callbacks; .closed resets state and still emits to stream.
        unsub()
        let countAfterUnsub = recorded.all().count
        await call.handle(.closed(code: .leave, reason: "bye"))
        XCTAssertEqual(recorded.all().count, countAfterUnsub)
        XCTAssertEqual(call.state.sessionID, "")
        XCTAssertNil(call.state.transport)
        XCTAssertNil(call.state.grants)
        XCTAssertTrue(call.state.participants.isEmpty)
        XCTAssertFalse(call.state.audio.canPublish)
        XCTAssertTrue(call.state.audio.mutedParticipants.isEmpty)
    }

    func testAudioConfigRedRTXDefaultsAndOptOut() throws {
        // Default AudioConfig enables RED (PT 63) and RTX (PT 112) with distinct non-zero rtxSSRC.
        let defaultCfg = PiccoloCall.AudioConfig()
        XCTAssertTrue(defaultCfg.red)
        XCTAssertTrue(defaultCfg.rtx)

        let defaultAdapter = MockAudioAdapter()
        let defaultCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: defaultCfg,
                watchNetwork: false
            ),
            audio: defaultAdapter
        )
        let spec = defaultCall.audio.makePublishTrackSpec()
        XCTAssertEqual(spec.redPayloadType, 63)
        XCTAssertEqual(spec.rtxPayloadType, UInt32(AudioEngine.defaultRTXPayloadType))
        XCTAssertNotEqual(spec.ssrc, 0)
        XCTAssertNotEqual(spec.rtxSSRC, 0)
        XCTAssertNotEqual(spec.rtxSSRC, spec.ssrc)
        XCTAssertEqual(spec.ssrc, defaultCall.audio.localSSRC)
        XCTAssertEqual(spec.rtxSSRC, defaultCall.audio.localRTXSSRC)

        // Resetting for a new join keeps rtxSSRC distinct and non-zero.
        defaultCall.audio.resetForJoin()
        let rejoinSpec = defaultCall.audio.makePublishTrackSpec()
        XCTAssertNotEqual(rejoinSpec.rtxSSRC, 0)
        XCTAssertNotEqual(rejoinSpec.rtxSSRC, rejoinSpec.ssrc)

        // Explicit opt-out sets redPayloadType, rtxPayloadType, and rtxSSRC to 0.
        let optOutCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(red: false, rtx: false),
                watchNetwork: false
            ),
            audio: MockAudioAdapter()
        )
        let optOutSpec = optOutCall.audio.makePublishTrackSpec()
        XCTAssertEqual(optOutSpec.redPayloadType, 0)
        XCTAssertEqual(optOutSpec.rtxPayloadType, 0)
        XCTAssertEqual(optOutSpec.rtxSSRC, 0)
        XCTAssertNotEqual(optOutSpec.ssrc, 0)
    }

    func testRedundancyConfigForwardedToAdapterOnInit() throws {
        final class RedundancySpyAdapter: PiccoloAudioAdapter, @unchecked Sendable {
            var calls: [(red: Bool, rtx: Bool, redPT: UInt8, rtxPT: UInt8, rtxSSRC: UInt32)] = []
            var receivedRTCP: [Data] = []
            func setMuted(_ muted: Bool) {}
            func setDTX(_ enabled: Bool) {}
            func setOutputMuted(_ muted: Bool) {}
            func configureRedundancy(
                red: Bool,
                rtx: Bool,
                redPayloadType: UInt8,
                rtxPayloadType: UInt8,
                rtxSSRC: UInt32,
                isQUIC: @escaping @Sendable () -> Bool,
                sendRTCP: @escaping @Sendable (Data) -> Bool
            ) {
                calls.append((red, rtx, redPayloadType, rtxPayloadType, rtxSSRC))
            }
            func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Bool) throws {}
            func stop() {}
            func enqueueInboundRTP(_ pkt: InboundRTPPacket) {}
            func handleInboundRTCP(_ data: Data) { receivedRTCP.append(data) }
            func qst1Snapshot() -> ([RxStats], AudioHealth) { ([], AudioHealth()) }
        }

        let spy = RedundancySpyAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                watchNetwork: false
            ),
            audio: spy
        )
        XCTAssertEqual(spy.calls.count, 1)
        XCTAssertEqual(spy.calls[0].red, true)
        XCTAssertEqual(spy.calls[0].rtx, true)
        XCTAssertEqual(spy.calls[0].redPT, 63)
        XCTAssertEqual(spy.calls[0].rtxPT, AudioEngine.defaultRTXPayloadType)
        XCTAssertEqual(spy.calls[0].rtxSSRC, call.audio.localRTXSSRC)
        XCTAssertNotEqual(spy.calls[0].rtxSSRC, call.audio.localSSRC)

        let dummyRTCP = Data([0x80, 201, 0, 1, 0, 0, 0, 0])
        call.audio.handleInboundRTCP(dummyRTCP)
        XCTAssertEqual(spy.receivedRTCP, [dummyRTCP])
    }

    func testLeaveRacingPermissionDialogDoesNotStartMic() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )

        final class Gate: @unchecked Sendable {
            private let lock = NSLock()
            private var cont: CheckedContinuation<Bool, Never>?
            private var enteredCont: CheckedContinuation<Void, Never>?
            private var entered = false

            func waitForEntry() async {
                await withCheckedContinuation { c in
                    lock.lock()
                    if entered {
                        lock.unlock()
                        c.resume()
                    } else {
                        enteredCont = c
                        lock.unlock()
                    }
                }
            }

            func block() async -> Bool {
                await withCheckedContinuation { c in
                    lock.lock()
                    entered = true
                    let ec = enteredCont
                    enteredCont = nil
                    cont = c
                    lock.unlock()
                    ec?.resume()
                }
            }

            func resolve(_ value: Bool) {
                lock.lock()
                let c = cont
                cont = nil
                lock.unlock()
                c?.resume(returning: value)
            }
        }

        let gate = Gate()
        call.audio.requestRecordPermission = { await gate.block() }

        let startup = Task { _ = await call.audio.ensureStartedAndPublished() }
        await gate.waitForEntry()

        // Leave fires while the OS permission dialog is still pending.
        await call.leave()
        let epochAfterLeave = call.audio.lifecycleEpoch
        XCTAssertGreaterThan(epochAfterLeave, 0)

        // Late permission grant after leave() must NOT start the mic.
        gate.resolve(true)
        await startup.value

        XCTAssertFalse(adapter.started)
        XCTAssertTrue(adapter.captureEnabledHistory.isEmpty)
        XCTAssertFalse(call.audio.isRunning)
    }

    func testReceiveOnlyParticipantStartsPlayoutOnlyAndReceivesInboundRTP() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )

        final class BoolFlag: @unchecked Sendable {
            private let lock = NSLock()
            private var value = false
            func set() { lock.lock(); value = true; lock.unlock() }
            func get() -> Bool { lock.lock(); defer { lock.unlock() }; return value }
        }
        let prompted = BoolFlag()
        call.audio.requestRecordPermission = {
            prompted.set()
            return true
        }

        await call.handle(.attached(AttachedInfo(
            sessionID: "viewer-sess",
            selfParticipantID: 7,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
            generation: 1,
            url: "127.0.0.1:4433",
            transport: .quic,
            mediaCapable: true
        )))

        // Receive-only viewer starts playout-only without prompting for mic permission.
        XCTAssertFalse(prompted.get())
        XCTAssertTrue(adapter.started)
        XCTAssertEqual(adapter.captureEnabledHistory, [false])
        XCTAssertTrue(call.audio.isRunning)

        // Inbound RTP continues to flow cleanly to the audio adapter.
        let pkt = makeRTPPacket(participantID: 2, publisherSessionID: "speaker-1", seq: 1)
        call.handleInboundRTP(pkt)
        XCTAssertEqual(adapter.enqueuedPackets, [pkt])

        // Later grant upgrades to capture-enabled startup.
        await call.handle(.grantsChanged(CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)))
        let deadline = Date().addingTimeInterval(2.0)
        while !adapter.captureEnabledHistory.contains(true) && Date() < deadline {
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertTrue(prompted.get())
        XCTAssertEqual(adapter.captureEnabledHistory, [false, true])
    }

    func testCallEventsContinueFlowingWhilePermissionRequestPending() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )

        final class Gate: @unchecked Sendable {
            private let lock = NSLock()
            private var cont: CheckedContinuation<Bool, Never>?
            private var enteredCont: CheckedContinuation<Void, Never>?
            private var entered = false

            func waitForEntry() async {
                await withCheckedContinuation { c in
                    lock.lock()
                    if entered {
                        lock.unlock()
                        c.resume()
                    } else {
                        enteredCont = c
                        lock.unlock()
                    }
                }
            }

            func block() async -> Bool {
                await withCheckedContinuation { c in
                    lock.lock()
                    entered = true
                    let ec = enteredCont
                    enteredCont = nil
                    cont = c
                    lock.unlock()
                    ec?.resume()
                }
            }

            func resolve(_ value: Bool) {
                lock.lock()
                let c = cont
                cont = nil
                lock.unlock()
                c?.resume(returning: value)
            }
        }

        let gate = Gate()
        call.audio.requestRecordPermission = { await gate.block() }

        // Grant triggers permission prompt inside a tracked Task (non-blocking).
        await call.handle(.grantsChanged(CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)))
        await gate.waitForEntry()

        // While permission dialog is still pending, subsequent events MUST deliver immediately.
        let receivedCustom = expectation(description: "custom event delivered during pending permission")
        let unsub = call.onEvent("chat.ping") { _ in receivedCustom.fulfill() }
        defer { unsub() }

        await call.handle(.customEvent(name: "chat.ping", data: Data("ok".utf8)))
        await fulfillment(of: [receivedCustom], timeout: 1.0)
        XCTAssertTrue(adapter.captureEnabledHistory.isEmpty)

        gate.resolve(true)
        let deadline = Date().addingTimeInterval(2.0)
        while !adapter.captureEnabledHistory.contains(true) && Date() < deadline {
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual(adapter.captureEnabledHistory, [true])
    }

    func testEngineFailureCallbackResetsIsRunningAndEmitsError() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.requestRecordPermission = { true }
        await call.audio.ensureStartedAndPublished()
        XCTAssertTrue(call.audio.isRunning)

        let boom = NSError(domain: "PiccoloTest", code: 99, userInfo: [NSLocalizedDescriptionKey: "restart failed"])
        call.audio.handleEngineFailure(boom)
        XCTAssertFalse(call.audio.isRunning)

        let errEvent = await nextEvent(from: call.events)
        guard case let .error(code: code, message: msg) = errEvent else {
            return XCTFail("expected .error event after engine failure, got \(String(describing: errEvent))")
        }
        XCTAssertEqual(code, "audio_start_failed")
        XCTAssertTrue(msg.contains("restart failed"), "unexpected message: \(msg)")
    }

    func testStaleMuteAndGrantChangedWhilePermissionPendingUsesCurrentState() async throws {
        final class Gate: @unchecked Sendable {
            private let lock = NSLock()
            private var cont: CheckedContinuation<Bool, Never>?
            private var enteredCont: CheckedContinuation<Void, Never>?
            private var entered = false

            func waitForEntry() async {
                await withCheckedContinuation { c in
                    lock.lock()
                    if entered {
                        lock.unlock()
                        c.resume()
                    } else {
                        enteredCont = c
                        lock.unlock()
                    }
                }
            }

            func block() async -> Bool {
                await withCheckedContinuation { c in
                    lock.lock()
                    entered = true
                    let ec = enteredCont
                    enteredCont = nil
                    cont = c
                    lock.unlock()
                    ec?.resume()
                }
            }

            func resolve(_ value: Bool) {
                lock.lock()
                let c = cont
                cont = nil
                lock.unlock()
                c?.resume(returning: value)
            }
        }

        // Case 1: user mutes while permission dialog is pending.
        let adapter1 = MockAudioAdapter()
        let call1 = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(startMuted: false, autoPublishWhenGranted: false),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter1
        )
        let gate1 = Gate()
        call1.audio.requestRecordPermission = { await gate1.block() }

        await call1.handle(.grantsChanged(CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)))
        await gate1.waitForEntry()
        await call1.audio.setMuted(true)
        gate1.resolve(true)

        let deadline1 = Date().addingTimeInterval(2.0)
        while !adapter1.captureEnabledHistory.contains(true) && Date() < deadline1 {
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual(adapter1.captureEnabledHistory, [true])
        XCTAssertEqual(adapter1.mutedHistory.last, true)

        // Case 2: publish grant revoked while permission dialog is pending.
        let adapter2 = MockAudioAdapter()
        let call2 = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(startMuted: false, autoPublishWhenGranted: false),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter2
        )
        let gate2 = Gate()
        call2.audio.requestRecordPermission = { await gate2.block() }

        await call2.handle(.grantsChanged(CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)))
        await gate2.waitForEntry()
        await call2.handle(.grantsChanged(CallGrants(canPublishAudio: false, canPublishVideo: false, canScreenshare: false)))
        gate2.resolve(true)

        let deadline2 = Date().addingTimeInterval(2.0)
        while !adapter2.captureEnabledHistory.contains(true) && Date() < deadline2 {
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual(adapter2.captureEnabledHistory, [true])
        XCTAssertEqual(adapter2.mutedHistory.last, true)
    }

    func testPlayoutToCaptureUpgradeFailureResetsIsRunningAndRecovers() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(autoPublishWhenGranted: false),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.requestRecordPermission = { true }

        // Start playout-only first.
        await call.handle(.attached(AttachedInfo(
            sessionID: "viewer-sess",
            selfParticipantID: 7,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
            generation: 1,
            url: "127.0.0.1:4433",
            transport: .quic,
            mediaCapable: true
        )))
        XCTAssertEqual(adapter.captureEnabledHistory, [false])
        XCTAssertTrue(call.audio.isRunning)

        // Fail upgrade from playout-only to capture-enabled.
        adapter.startError = NSError(domain: "PiccoloTest", code: 42, userInfo: [NSLocalizedDescriptionKey: "mic start failed"])
        await call.audio.ensureStartedAndPublished()
        XCTAssertFalse(call.audio.isRunning)

        // Subsequent attempt succeeds cleanly after clearing error.
        adapter.startError = nil
        await call.audio.ensureStartedAndPublished()
        XCTAssertEqual(adapter.captureEnabledHistory, [false, true])
        XCTAssertTrue(call.audio.isRunning)
    }

    func testStatsIntervalNaNInfinityAndSubNanosecondSafety() async throws {
        XCTAssertNil(PiccoloCall.statsSleepNanoseconds(for: nil))
        XCTAssertNil(PiccoloCall.statsSleepNanoseconds(for: .nan))
        XCTAssertNil(PiccoloCall.statsSleepNanoseconds(for: .infinity))
        XCTAssertNil(PiccoloCall.statsSleepNanoseconds(for: -.infinity))
        XCTAssertNil(PiccoloCall.statsSleepNanoseconds(for: 0))
        XCTAssertNil(PiccoloCall.statsSleepNanoseconds(for: -0.5))
        XCTAssertEqual(PiccoloCall.statsSleepNanoseconds(for: 1e-12), 10_000_000)
        XCTAssertEqual(PiccoloCall.statsSleepNanoseconds(for: 1e9), 3_600_000_000_000)

        let nanCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                statsInterval: .nan,
                watchNetwork: false
            ),
            audio: MockAudioAdapter()
        )
        nanCall.startStatsLoop()
        await nanCall.leave()

        let tinyCall = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                statsInterval: 1e-12,
                watchNetwork: false
            ),
            audio: MockAudioAdapter()
        )
        tinyCall.startStatsLoop()
        try await Task.sleep(nanoseconds: 30_000_000)
        await tinyCall.leave()
    }

    func testCallbackOnlyUsageAndBoundedStreams() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )

        let stateRecorder = StateRecorder()
        let unsubState = call.onState { stateRecorder.append($0) }
        defer { unsubState() }

        let customCounter = Counter()
        let unsubEvent = call.onEvent("ping") { data in
            let s = String(data: data, encoding: .utf8) ?? ""
            Task { await customCounter.append(s) }
        }
        defer { unsubEvent() }

        for i in 0..<50 {
            call.audio.setOutputMuted(i % 2 == 0)
        }
        for i in 0..<300 {
            call.audio.handleEngineFailure(
                NSError(domain: "PiccoloTest", code: i, userInfo: [NSLocalizedDescriptionKey: "err-\(i)"])
            )
        }
        await call.handle(.customEvent(name: "ping", data: Data("ok".utf8)))

        let deadline = Date().addingTimeInterval(2.0)
        while await customCounter.all().isEmpty && Date() < deadline {
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual(stateRecorder.all().count, 350)
        let gotCustom = await customCounter.all()
        XCTAssertEqual(gotCustom, ["ok"])

        // Bounded streams keep only the newest 256 events and 32 states.
        var eventIt = call.events.makeAsyncIterator()
        var bufferedEvents: [CallEvent] = []
        while let ev = await eventIt.next() {
            bufferedEvents.append(ev)
            if bufferedEvents.count == 256 { break }
        }
        XCTAssertEqual(bufferedEvents.count, 256)
        if case let .error(_, msg) = bufferedEvents.first {
            XCTAssertTrue(msg.contains("err-44"), "expected oldest kept event err-44, got \(msg)")
        } else {
            XCTFail("expected .error event, got \(String(describing: bufferedEvents.first))")
        }
        let extraEvent = await nextEvent(from: call.events, timeout: 0.05)
        XCTAssertNil(extraEvent)

        var stateIt = call.states.makeAsyncIterator()
        var bufferedStates: [PiccoloCallState] = []
        while let st = await stateIt.next() {
            bufferedStates.append(st)
            if bufferedStates.count == 32 { break }
        }
        XCTAssertEqual(bufferedStates.count, 32)
        let extraState = await nextState(from: call.states, timeout: 0.05)
        XCTAssertNil(extraState)
    }

    func testPrioritizedEventBridgePreservesCriticalAcrossBurstAndFinishesOnTerminal() async throws {
        let bridge = PrioritizedEventBridge()
        let info = AttachedInfo(
            sessionID: "s1",
            selfParticipantID: 1,
            epoch: 1,
            startedAtUnix: 0,
            e2eeEnabled: false,
            generation: 1,
            url: "wss://sfu.example",
            transport: .quic,
            mediaCapable: true
        )
        bridge.yield(.attached(info))
        for i in 0..<300 {
            bridge.yield(.customEvent(name: "burst", data: Data("\(i)".utf8)))
        }
        bridge.yield(.grantsChanged(CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)))
        bridge.finish()

        var gotAttached = false
        var gotGrants = false
        var customCount = 0
        while let ev = await bridge.next() {
            switch ev {
            case .attached: gotAttached = true
            case .grantsChanged: gotGrants = true
            case .customEvent: customCount += 1
            default: break
            }
        }
        XCTAssertTrue(gotAttached, "attached must survive custom event burst")
        XCTAssertTrue(gotGrants, "grantsChanged must survive custom event burst")
        XCTAssertEqual(customCount, 254, "single FIFO queue stays bounded at 256 total")
    }

    func testPrioritizedEventBridgeDeliversErrorBeforeClosedInFIFOOrder() async throws {
        let bridge = PrioritizedEventBridge()
        let errEvent = CallEvent.error(code: "media_unavailable", message: "no media capacity")
        let closedEvent = CallEvent.closed(code: .leave, reason: "done")
        bridge.yield(errEvent)
        bridge.yield(closedEvent)
        bridge.finish()

        let first = await bridge.next()
        let second = await bridge.next()
        let third = await bridge.next()
        XCTAssertEqual(first, errEvent)
        XCTAssertEqual(second, closedEvent)
        XCTAssertNil(third)
    }

    func testAttachedWithInitialPublishGrantStartsCaptureOnce() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(autoPublishWhenGranted: false),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.isRecordPermissionGranted = { true }
        call.audio.requestRecordPermission = { true }
        let parsed = CallEvent.parseEvents(
            json: #"{"type":"attached","session_id":"s1","self_participant_id":7,"epoch":1,"started_at_unix":1,"e2ee_enabled":false,"generation":1,"url":"127.0.0.1:4433","transport":"quic","media_capable":true,"has_session_update":true,"can_publish_audio":true}"#
        )
        guard case let .attached(info)? = parsed.first else {
            return XCTFail("expected attached event")
        }
        XCTAssertTrue(info.hasInitialPublishGrant)

        await call.handle(.attached(info))
        XCTAssertTrue(adapter.started, "attached with initial publish grant and permission must start full-duplex before yielding")
        XCTAssertEqual(adapter.captureEnabledHistory, [true], "engine must start immediately in capture-enabled mode")

        await call.handle(.grantsChanged(CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)))
        try await Task.sleep(nanoseconds: 30_000_000)
        XCTAssertEqual(adapter.captureEnabledHistory, [true], "subsequent grantsChanged must not restart the engine")
    }

    /// A call whose join is stuck dialing a port that never answers, with the mic permission granted.
    private func makeJoiningCall(
        _ adapter: MockAudioAdapter,
        micGranted: Bool = true
    ) async throws -> (PiccoloCall, Task<Void, Error>) {
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.isRecordPermissionGranted = { micGranted }
        call.audio.requestRecordPermission = { micGranted }
        let joining = Task { try await call.join(url: "192.0.2.1:443", callCID: "default:early") }
        try await waitUntil { call.connection == .connecting }
        return (call, joining)
    }

    private func waitUntil(_ cond: () -> Bool, line: UInt = #line) async throws {
        let deadline = Date().addingTimeInterval(2)
        while !cond() && Date() < deadline {
            try await Task.sleep(nanoseconds: 5_000_000)
        }
        XCTAssertTrue(cond(), "timed out", line: line)
    }

    private func attachedInfo(granted: Bool) throws -> AttachedInfo {
        let json = """
        {"type":"attached","session_id":"s1","self_participant_id":7,"epoch":1,"started_at_unix":1,\
        "e2ee_enabled":false,"generation":1,"url":"192.0.2.1:443","transport":"quic","media_capable":true,\
        "has_session_update":true,"can_publish_audio":\(granted)}
        """
        guard case let .attached(info)? = CallEvent.parseEvents(json: json).first else {
            throw PiccoloError.invalidState
        }
        return info
    }

    func testMicStartsWhileConnectingAndIsKeptWhenAttachedGrantsPublish() async throws {
        let adapter = MockAudioAdapter()
        let (call, joining) = try await makeJoiningCall(adapter)
        try await waitUntil { adapter.captureEnabledHistory == [true] && adapter.mutedHistory.last == false }
        XCTAssertEqual(call.connection, .connecting)
        XCTAssertFalse(call.audio.canPublish, "the server has not granted anything yet")

        await call.handle(.attached(try attachedInfo(granted: true)))
        XCTAssertTrue(call.audio.canPublish)
        XCTAssertEqual(adapter.captureEnabledHistory, [true], "attach must not restart the engine")
        XCTAssertEqual(adapter.mutedHistory.last, false)

        await call.leave()
        _ = await joining.result
        XCTAssertTrue(adapter.stopped)
    }

    func testMicStartedWhileConnectingClosesWhenAttachedDeniesPublish() async throws {
        let adapter = MockAudioAdapter()
        let (call, joining) = try await makeJoiningCall(adapter)
        try await waitUntil { adapter.captureEnabledHistory == [true] }

        await call.handle(.attached(try attachedInfo(granted: false)))
        XCTAssertTrue(adapter.stopped)
        XCTAssertEqual(adapter.captureEnabledHistory, [true, false], "back to listening only")
        XCTAssertEqual(adapter.mutedHistory.last, true)
        XCTAssertFalse(call.audio.canPublish)

        // The server refuses the declared track. That is not a mute: a later grant goes on air.
        await call.handle(.remoteMuted(RemoteMute(trackID: 1, reason: 2)))
        XCTAssertFalse(call.audio.isMuted)
        await call.handle(.grantsChanged(CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)))
        try await waitUntil {
            adapter.captureEnabledHistory == [true, false, true] && adapter.mutedHistory.last == false
        }

        // A revocation while on air still mutes.
        await call.handle(.remoteMuted(RemoteMute(trackID: 1, reason: 2)))
        XCTAssertTrue(call.audio.isMuted)

        await call.leave()
        _ = await joining.result
    }

    func testMutingWhileConnectingSilencesTheEarlyMic() async throws {
        let adapter = MockAudioAdapter()
        let (call, joining) = try await makeJoiningCall(adapter)
        try await waitUntil { adapter.captureEnabledHistory == [true] && adapter.mutedHistory.last == false }
        await call.audio.setMuted(true)
        XCTAssertEqual(adapter.mutedHistory.last, true)
        await call.handle(.attached(try attachedInfo(granted: true)))
        XCTAssertEqual(adapter.mutedHistory.last, true)
        await call.leave()
        _ = await joining.result
    }

    func testMicStaysClosedWhileConnectingWithoutPermission() async throws {
        let adapter = MockAudioAdapter()
        let (call, joining) = try await makeJoiningCall(adapter, micGranted: false)
        await call.handle(.attached(try attachedInfo(granted: false)))
        XCTAssertEqual(adapter.captureEnabledHistory, [false])
        await call.leave()
        _ = await joining.result
    }

    func testFailedJoinClosesTheEarlyMic() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(auth: .token("jwt"), autoSubscribe: .none, watchNetwork: false),
            audio: adapter
        )
        call.audio.isRecordPermissionGranted = { true }
        call.audio.requestRecordPermission = { true }
        do {
            try await call.join(url: "bad\0url", callCID: "default:early")
            XCTFail("join must throw")
        } catch {}
        XCTAssertTrue(adapter.stopped)
        XCTAssertFalse(call.audio.isRunning)
    }

    func testEarlyDenialWithoutRemoteMuteDoesNotSwallowLaterRevocation() async throws {
        let adapter = MockAudioAdapter()
        let (call, joining) = try await makeJoiningCall(adapter)
        try await waitUntil { adapter.captureEnabledHistory == [true] }

        // Server denies publish without sending RemoteMute(reason: 2).
        await call.handle(.attached(try attachedInfo(granted: false)))
        XCTAssertFalse(call.audio.canPublish)

        // Later the user is granted publish permission and goes on air.
        await call.handle(.grantsChanged(CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)))
        try await waitUntil {
            adapter.captureEnabledHistory == [true, false, true] && adapter.mutedHistory.last == false
        }

        // A real revocation must mute and not be eaten by a stale early-refusal flag.
        await call.handle(.remoteMuted(RemoteMute(trackID: 1, reason: 2)))
        XCTAssertTrue(call.audio.isMuted)

        await call.leave()
        _ = await joining.result
    }

    func testStartMutedDoesNotOpenMicEarly() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(startMuted: true),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.isRecordPermissionGranted = { true }
        call.audio.requestRecordPermission = { true }
        let joining = Task { try await call.join(url: "192.0.2.1:443", callCID: "default:early-muted") }
        try await waitUntil { call.connection == .connecting }
        XCTAssertTrue(adapter.captureEnabledHistory.isEmpty, "startMuted should not open the mic while dialing")
        await call.leave()
        _ = await joining.result
    }

    func testAttachedEventWaitsForFullDuplexAudioStartWhenGranted() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(autoPublishWhenGranted: false),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.isRecordPermissionGranted = { true }
        call.audio.requestRecordPermission = { true }
        let parsed = CallEvent.parseEvents(
            json: #"{"type":"attached","session_id":"s1","self_participant_id":7,"epoch":1,"started_at_unix":1,"e2ee_enabled":false,"generation":1,"url":"127.0.0.1:4433","transport":"quic","media_capable":true,"has_session_update":true,"can_publish_audio":true}"#
        )
        guard case let .attached(info)? = parsed.first else {
            return XCTFail("expected attached event")
        }
        call.eventBridge.yield(.attached(info))
        for await ev in call.events {
            if case .attached = ev {
                XCTAssertTrue(adapter.started, "audio must already be started when .attached arrives on call.events")
                XCTAssertEqual(adapter.captureEnabledHistory, [true])
                return
            }
        }
        XCTFail("expected .attached event on call.events")
    }

    func testAttachedStartupFailureEmitsErrorWithoutAttached() async throws {
        let adapter = MockAudioAdapter()
        adapter.startError = PiccoloError.audioStartFailed("device busy")
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(autoPublishWhenGranted: false),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.isRecordPermissionGranted = { true }
        call.audio.requestRecordPermission = { true }
        let parsed = CallEvent.parseEvents(
            json: #"{"type":"attached","session_id":"s1","self_participant_id":7,"epoch":1,"started_at_unix":1,"e2ee_enabled":false,"generation":1,"url":"127.0.0.1:4433","transport":"quic","media_capable":true,"has_session_update":true,"can_publish_audio":true}"#
        )
        guard case let .attached(info)? = parsed.first else {
            return XCTFail("expected attached event")
        }
        call.eventBridge.yield(.attached(info))
        for await ev in call.events {
            switch ev {
            case .attached:
                return XCTFail("must not yield .attached when full-duplex startup fails")
            case let .error(code, _):
                XCTAssertEqual(code, "audio_start_failed")
                return
            default:
                continue
            }
        }
        XCTFail("expected .error event when attached startup fails")
    }

    func testPrioritizedEventBridgeDropsLowerPriorityWhenFullOfHigherPriority() async throws {
        let bridge = PrioritizedEventBridge()
        let info = AttachedInfo(
            sessionID: "s1",
            selfParticipantID: 1,
            epoch: 1,
            startedAtUnix: 0,
            e2eeEnabled: false,
            generation: 1,
            url: "wss://sfu.example",
            transport: .quic,
            mediaCapable: true
        )
        let grants = CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)
        let mute = RemoteMute(trackID: 1, reason: 1)

        bridge.yield(.attached(info))
        bridge.yield(.grantsChanged(grants))
        bridge.yield(.remoteMuted(mute))
        for i in 0..<252 {
            bridge.yield(.error(code: "e", message: "err-\(i)"))
        }
        bridge.yield(.closed(code: .leave, reason: "done"))
        for i in 0..<50 {
            bridge.yield(.customEvent(name: "burst", data: Data("\(i)".utf8)))
        }
        bridge.yield(.stateChanged(from: .attached, to: .closed))
        bridge.finish()

        var gotAttached = false
        var gotGrants = false
        var gotRemoteMuted = false
        var gotClosed = false
        var errorCount = 0
        var droppedTypeCount = 0
        while let ev = await bridge.next() {
            switch ev {
            case .attached: gotAttached = true
            case .grantsChanged: gotGrants = true
            case .remoteMuted: gotRemoteMuted = true
            case .closed: gotClosed = true
            case .error: errorCount += 1
            case .customEvent, .callState, .stateChanged: droppedTypeCount += 1
            }
        }
        XCTAssertTrue(gotAttached, "attached must not be evicted by lower-priority events")
        XCTAssertTrue(gotGrants, "grantsChanged must not be evicted by lower-priority events")
        XCTAssertTrue(gotRemoteMuted, "remoteMuted must not be evicted by lower-priority events")
        XCTAssertTrue(gotClosed, "closed must not be evicted by lower-priority events")
        XCTAssertEqual(errorCount, 252, "error events must not be evicted by lower-priority events")
        XCTAssertEqual(droppedTypeCount, 0, "lower-priority events must be dropped when queue is full of higher-priority events")
    }

    func testAutoPublishDisabledAndHardRemoteMuteGateOutboundRTPOnPublish() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(startMuted: false, autoPublishWhenGranted: false),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.requestRecordPermission = { true }
        await call.handle(.grantsChanged(CallGrants(canPublishAudio: true, canPublishVideo: false, canScreenshare: false)))
        let deadline = Date().addingTimeInterval(2.0)
        while !adapter.captureEnabledHistory.contains(true) && Date() < deadline {
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual(adapter.mutedHistory.last, true, "Unpublished caller must keep adapter muted")

        await call.audio.setMuted(false)
        XCTAssertEqual(adapter.mutedHistory.last, true, "setMuted(false) without a published track must keep adapter muted")

        // Hard remote mute (reason 1) keeps adapter muted when user requests unmute before republish completes.
        _ = call.audio.applyRemoteMute(RemoteMute(trackID: 1, reason: 1))
        XCTAssertTrue(call.audio.isMuted)
        XCTAssertEqual(adapter.mutedHistory.last, true)
        await call.audio.setMuted(false)
        XCTAssertEqual(adapter.mutedHistory.last, true)
    }

    func testDuplicateJoinRejectedWithoutMutatingActiveState() async throws {
        final class SlowAuthGate: @unchecked Sendable {
            private let lock = NSLock()
            private var cont: CheckedContinuation<Data?, Never>?
            private var enteredCont: CheckedContinuation<Void, Never>?
            private var entered = false

            func waitEntered() async {
                await withCheckedContinuation { c in
                    lock.lock()
                    if entered {
                        lock.unlock()
                        c.resume()
                    } else {
                        enteredCont = c
                        lock.unlock()
                    }
                }
            }

            func wait() async -> Data? {
                await withCheckedContinuation { c in
                    lock.lock()
                    entered = true
                    let ec = enteredCont
                    enteredCont = nil
                    cont = c
                    lock.unlock()
                    ec?.resume()
                }
            }

            func release(_ data: Data?) {
                lock.lock()
                let c = cont
                cont = nil
                lock.unlock()
                c?.resume(returning: data)
            }
        }

        let gate = SlowAuthGate()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .provider { _ in await gate.wait() },
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: MockAudioAdapter()
        )
        call.audio.setParticipantMuted(sessionID: "peer-keep", muted: true)
        let ssrcBefore = call.audio.localSSRC

        let firstJoin = Task {
            try await call.join(url: "127.0.0.1:1", callCID: "default:dup")
        }
        await gate.waitEntered()

        do {
            try await call.join(url: "127.0.0.1:2", callCID: "default:dup2")
            XCTFail("Expected duplicate join to throw invalidState")
        } catch PiccoloError.invalidState {
            // expected
        }
        XCTAssertEqual(call.audio.localSSRC, ssrcBefore, "Rejected duplicate join must not rotate SSRC")
        XCTAssertTrue(call.audio.isParticipantMuted(sessionID: "peer-keep"), "Rejected duplicate join must not clear muted participants")

        gate.release(Data("tok".utf8))
        _ = try? await firstJoin.value
        await call.leave()
    }

    func testCaptureUpgradeFailureRestoresPlayoutOnly() async throws {
        final class UpgradeFailAdapter: PiccoloAudioAdapter, @unchecked Sendable {
            var captureHistory: [Bool] = []
            var failCapture = false
            func setMuted(_ muted: Bool) {}
            func setDTX(_ enabled: Bool) {}
            func setOutputMuted(_ muted: Bool) {}
            func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Bool) throws {}
            func start(
                ssrc: UInt32,
                payloadType: UInt8,
                captureEnabled: Bool,
                onRTP: @escaping @Sendable (Data) -> Bool
            ) throws {
                captureHistory.append(captureEnabled)
                if captureEnabled && failCapture {
                    throw PiccoloError.audioStartFailed("mic unavailable")
                }
            }
            func stop() {}
            func enqueueInboundRTP(_ pkt: InboundRTPPacket) {}
            func qst1Snapshot() -> ([RxStats], AudioHealth) { ([], AudioHealth()) }
        }

        let adapter = UpgradeFailAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                audio: .init(autoPublishWhenGranted: false),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        call.audio.requestRecordPermission = { true }

        await call.handle(.attached(AttachedInfo(
            sessionID: "viewer",
            selfParticipantID: 1,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
            generation: 1,
            url: "127.0.0.1:4433",
            transport: .quic,
            mediaCapable: true
        )))
        XCTAssertEqual(adapter.captureHistory, [false])
        XCTAssertTrue(call.audio.isRunning)

        adapter.failCapture = true
        await call.audio.ensureStartedAndPublished()
        XCTAssertEqual(adapter.captureHistory, [false, true, false])
        XCTAssertTrue(call.audio.isRunning, "Failed capture upgrade must restore playout-only mode")

        let errEvent = await nextEvent(from: call.events)
        guard case let .error(code: code, message: _) = errEvent else {
            return XCTFail("Expected audio_start_failed error, got \(String(describing: errEvent))")
        }
        XCTAssertEqual(code, "audio_start_failed")
    }

    func testAttachedHandoverGenerationCallsOnPathChanged() async throws {
        final class PathSpyAdapter: PiccoloAudioAdapter, @unchecked Sendable {
            var pathChangeCount = 0
            func setMuted(_ muted: Bool) {}
            func setDTX(_ enabled: Bool) {}
            func setOutputMuted(_ muted: Bool) {}
            func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Bool) throws {}
            func stop() {}
            func enqueueInboundRTP(_ pkt: InboundRTPPacket) {}
            func onPathChanged() { pathChangeCount += 1 }
            func qst1Snapshot() -> ([RxStats], AudioHealth) { ([], AudioHealth()) }
        }

        let adapter = PathSpyAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        await call.handle(.attached(AttachedInfo(
            sessionID: "s1",
            selfParticipantID: 1,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
            generation: 1,
            url: "127.0.0.1:4433",
            transport: .quic,
            mediaCapable: true
        )))
        XCTAssertEqual(adapter.pathChangeCount, 0)

        await call.handle(.attached(AttachedInfo(
            sessionID: "s1",
            selfParticipantID: 1,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
            generation: 2,
            url: "127.0.0.1:4433",
            transport: .quic,
            mediaCapable: true
        )))
        XCTAssertEqual(adapter.pathChangeCount, 1)
    }

    func testCallAudioLevelHandlerEnrichesIdentityReplacesAndDisables() async throws {
        final class LevelSpyAdapter: PiccoloAudioAdapter, @unchecked Sendable {
            private var lock = os_unfair_lock()
            var handler: (@Sendable ([ParticipantAudioLevel]) -> Void)?
            var lastInterval: UInt32 = 0
            func setMuted(_ muted: Bool) {}
            func setDTX(_ enabled: Bool) {}
            func setOutputMuted(_ muted: Bool) {}
            func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Bool) throws {}
            func stop() {}
            func enqueueInboundRTP(_ pkt: InboundRTPPacket) {}
            func qst1Snapshot() -> ([RxStats], AudioHealth) { ([], AudioHealth()) }
            func setAudioLevelHandler(intervalMs: UInt32, _ handler: (@Sendable ([ParticipantAudioLevel]) -> Void)?) {
                os_unfair_lock_lock(&lock)
                self.lastInterval = intervalMs
                self.handler = handler
                os_unfair_lock_unlock(&lock)
            }
            func emit(_ batch: [ParticipantAudioLevel]) {
                os_unfair_lock_lock(&lock)
                let cb = handler
                os_unfair_lock_unlock(&lock)
                cb?(batch)
            }
        }
        final class BatchBox: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var items: [[ParticipantAudioLevel]] = []
            func append(_ b: [ParticipantAudioLevel]) {
                os_unfair_lock_lock(&lock)
                items.append(b)
                os_unfair_lock_unlock(&lock)
            }
            func all() -> [[ParticipantAudioLevel]] {
                os_unfair_lock_lock(&lock)
                defer { os_unfair_lock_unlock(&lock) }
                return items
            }
        }

        let adapter = LevelSpyAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .token("jwt"),
                autoSubscribe: .none,
                watchNetwork: false
            ),
            audio: adapter
        )
        await call.handle(.attached(AttachedInfo(
            sessionID: "sess-local",
            selfParticipantID: 1,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
            generation: 1,
            url: "127.0.0.1:4433",
            transport: .quic,
            mediaCapable: true
        )))
        await call.handle(.callState(CallState(
            epoch: 1,
            version: 1,
            truncated: false,
            total: 2,
            anonymous: 0,
            pins: [],
            participants: [
                Participant(participantID: 1, backstage: false, userID: "user-me", sessionID: "sess-local", tracks: [], metadata: nil),
                Participant(participantID: 9, backstage: false, userID: "user-peer", sessionID: "sess-peer", tracks: [], metadata: nil),
            ]
        )))

        let first = BatchBox()
        let second = BatchBox()
        call.setAudioLevelHandler(intervalMs: 80) { first.append($0) }
        call.setAudioLevelHandler(intervalMs: 120) { second.append($0) }
        XCTAssertEqual(adapter.lastInterval, 120)

        adapter.emit([
            ParticipantAudioLevel(participantID: 0, userID: "", sessionID: "", trackID: 0, ssrc: 11, level: 0.7, dbov: 18, isSpeaking: true, isLocal: true, fromExtension: false),
            ParticipantAudioLevel(participantID: 9, userID: "", sessionID: "", trackID: 4, ssrc: 22, level: 0.5, dbov: 30, isSpeaking: true, isLocal: false, fromExtension: true),
        ])
        XCTAssertTrue(first.all().isEmpty, "replacing handler must suppress previous handler")
        let got = try XCTUnwrap(second.all().first)
        XCTAssertEqual(got.count, 2)
        XCTAssertEqual(got[0].participantID, 1)
        XCTAssertEqual(got[0].userID, "user-me")
        XCTAssertEqual(got[0].sessionID, "sess-local")
        XCTAssertEqual(got[0].trackID, 1)
        XCTAssertTrue(got[0].isLocal)
        XCTAssertEqual(got[1].participantID, 9)
        XCTAssertEqual(got[1].userID, "user-peer")
        XCTAssertEqual(got[1].sessionID, "sess-peer")
        XCTAssertTrue(got[1].fromExtension)

        // After participant 9 leaves the call state, their trailing zero keeps last-known identity.
        await call.handle(.callState(CallState(
            epoch: 1,
            version: 2,
            truncated: false,
            total: 1,
            anonymous: 0,
            pins: [],
            participants: [
                Participant(participantID: 1, backstage: false, userID: "user-me", sessionID: "sess-local", tracks: [], metadata: nil),
            ]
        )))
        adapter.emit([
            ParticipantAudioLevel(participantID: 9, userID: "", sessionID: "", trackID: 4, ssrc: 22, level: 0, dbov: 127, isSpeaking: false, isLocal: false, fromExtension: false),
        ])
        let departed = try XCTUnwrap(second.all().last)
        XCTAssertEqual(departed.count, 1)
        XCTAssertEqual(departed[0].userID, "user-peer")
        XCTAssertEqual(departed[0].sessionID, "sess-peer")
        XCTAssertEqual(departed[0].level, 0)

        call.setAudioLevelHandler(nil)
        XCTAssertEqual(adapter.lastInterval, 0)
        XCTAssertNil(adapter.handler)
    }

    func testSelectSubscriptionsCapsAt256AndPrioritizesAudioPublishers() {
        let audioTrack = Track(
            trackID: 1, trackType: .audio, muted: false, paused: false,
            encodings: [], layers: []
        )
        let selfParticipant = Participant(
            participantID: 1, backstage: false, userID: "me", sessionID: "aaa-self",
            tracks: [audioTrack], metadata: nil
        )
        var participants: [Participant] = [selfParticipant]
        // Lexicographically earlier non-audio participants must not crowd out audio publishers.
        for i in 0..<100 {
            participants.append(Participant(
                participantID: UInt32(10 + i), backstage: false, userID: "u-na-\(i)",
                sessionID: String(format: "no-audio-%03d", i), tracks: [], metadata: nil
            ))
        }
        for i in 0..<200 {
            participants.append(Participant(
                participantID: UInt32(1000 + i), backstage: false, userID: "u-a-\(i)",
                sessionID: String(format: "zzz-audio-%03d", i), tracks: [audioTrack], metadata: nil
            ))
        }
        let selected = PiccoloCall.selectSubscriptions(
            participants: participants,
            selfParticipantID: 1,
            selfSessionID: "aaa-self",
            predicate: { _ in true }
        )
        XCTAssertEqual(selected.count, 256)
        XCTAssertEqual(selected, selected.sorted())
        XCTAssertFalse(selected.contains("aaa-self"))
        let audioSelected = selected.filter { $0.hasPrefix("zzz-audio-") }
        let nonAudioSelected = selected.filter { $0.hasPrefix("no-audio-") }
        XCTAssertEqual(audioSelected.count, 200)
        XCTAssertEqual(nonAudioSelected.count, 56)
        XCTAssertEqual(nonAudioSelected.first, "no-audio-000")
        XCTAssertEqual(nonAudioSelected.last, "no-audio-055")

        // When more than 256 publish audio, only audio publishers are selected up to 256.
        var manyAudio: [Participant] = []
        for i in 0..<20 {
            manyAudio.append(Participant(
                participantID: UInt32(2000 + i), backstage: false, userID: "na-\(i)",
                sessionID: String(format: "aaa-na-%02d", i), tracks: [], metadata: nil
            ))
        }
        for i in 0..<280 {
            manyAudio.append(Participant(
                participantID: UInt32(3000 + i), backstage: false, userID: "a-\(i)",
                sessionID: String(format: "zzz-a-%03d", i), tracks: [audioTrack], metadata: nil
            ))
        }
        let selectedAudioOnly = PiccoloCall.selectSubscriptions(
            participants: manyAudio,
            selfParticipantID: 9999,
            selfSessionID: "self",
            predicate: { _ in true }
        )
        XCTAssertEqual(selectedAudioOnly.count, 256)
        XCTAssertTrue(selectedAudioOnly.allSatisfy { $0.hasPrefix("zzz-a-") })
        XCTAssertEqual(selectedAudioOnly.first, "zzz-a-000")
        XCTAssertEqual(selectedAudioOnly.last, "zzz-a-255")
    }
}
