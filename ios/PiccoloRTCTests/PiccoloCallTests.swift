import Foundation
@testable import PiccoloRTC
import XCTest

private final class MockAudioAdapter: PiccoloAudioAdapter, @unchecked Sendable {
    var mutedHistory: [Bool] = []
    var speakerHistory: [Bool] = []
    var speakerRouteHistory: [Bool] = []
    var dtxHistory: [Bool] = []
    var started = false
    var stopped = false

    func setMuted(_ muted: Bool) { mutedHistory.append(muted) }
    func setDTX(_ enabled: Bool) { dtxHistory.append(enabled) }
    func setSpeakerEnabled(_ enabled: Bool) { speakerHistory.append(enabled) }
    func setSpeakerRoute(_ speaker: Bool) { speakerRouteHistory.append(speaker) }
    func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Void) throws {
        started = true
    }
    func stop() { stopped = true }
    func enqueueInboundRTP(_ pkt: InboundRTPPacket) {}
    func qst1Snapshot() -> ([RxStats], AudioHealth) {
        ([RxStats(trackID: 1, sourceEpoch: 1, playedMs: 240, underruns: 0, bufferMs: 40)], AudioHealth())
    }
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
    func testAuthEncodesJSONAndCustomProvider() async throws {
        let jsonAuth = try PiccoloAuth.identity(["user_id": "alice", "roles": ["speaker"]])
        let resolved = await jsonAuth.resolve(reason: "join")
        let obj = try XCTUnwrap(try JSONSerialization.jsonObject(with: XCTUnwrap(resolved)) as? [String: Any])
        XCTAssertEqual(obj["user_id"] as? String, "alice")
        XCTAssertEqual(obj["roles"] as? [String], ["speaker"])

        let custom = PiccoloAuth.custom { reason in Data("tok-\(reason)".utf8) }
        let customData = await custom.resolve(reason: "refresh")
        XCTAssertEqual(String(data: try XCTUnwrap(customData), encoding: .utf8), "tok-refresh")
    }

    func testCallAudioControllerControlsAndEscapeHatch() async throws {
        let adapter = MockAudioAdapter()
        let call = try PiccoloCall(
            config: .init(
                options: ClientOptions(e2ee: false, requireMediaCapable: false),
                auth: .json(["user_id": "ios"]),
                audio: .init(dtx: true, startMuted: false, speakerEnabled: true),
                watchNetwork: false
            ),
            audio: adapter
        )

        XCTAssertTrue(call.audio.adapter === adapter)
        XCTAssertEqual(adapter.dtxHistory, [true])
        XCTAssertEqual(adapter.mutedHistory, [true]) // muted until granted
        XCTAssertEqual(adapter.speakerHistory, [true])
        XCTAssertTrue(call.audio.isSpeakerEnabled)
        XCTAssertFalse(call.audio.canPublish)
        XCTAssertEqual(call.audio.playedMs, 0)
        XCTAssertEqual(call.audio.underruns, 0)

        call.audio.setSpeaker(false)
        XCTAssertFalse(call.audio.isSpeakerEnabled)
        XCTAssertEqual(adapter.speakerHistory.last, false)

        call.audio.setSpeakerRoute(true)
        XCTAssertEqual(adapter.speakerRouteHistory.last, true)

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
        try await Task.sleep(for: .milliseconds(50))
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

    func testAudioEngineSpeakerToggleIsSafeBeforeStart() {
        let engine = AudioEngine()
        engine.setSpeakerEnabled(false)
        engine.setSpeakerEnabled(true)
        engine.setSpeakerRoute(true)
    }
}
