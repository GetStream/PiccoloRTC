import Foundation
import Security
import QuicAudioSignalCore

public enum QASignalTransportMode: UInt32, Sendable {
    case auto = 0
    case quic = 1
    case tcp = 2
    case ws = 3
}

public enum QASignalTransportKind: String, Sendable, Equatable {
    case quic
    case tcp
    case ws

    public var mediaCapable: Bool { true }

    var mode: QASignalTransportMode {
        switch self {
        case .quic: return .quic
        case .tcp: return .tcp
        case .ws: return .ws
        }
    }

    init?(rawTransport: UInt32) {
        switch rawTransport {
        case 1: self = .quic
        case 2: self = .tcp
        case 3: self = .ws
        default: return nil
        }
    }
}

public enum QASignalState: UInt32, Sendable, Equatable {
    case idle = 0
    case connecting = 1
    case attached = 2
    case handover = 3
    case reconnecting = 4
    case closed = 5

    init(name: String) {
        switch name {
        case "idle": self = .idle
        case "connecting": self = .connecting
        case "attached": self = .attached
        case "handover": self = .handover
        case "reconnecting": self = .reconnecting
        default: self = .closed
        }
    }
}

public enum QASignalTrackType: UInt32, Sendable, Equatable {
    case unspecified = 0
    case audio = 1
    case video = 2
    case screenShare = 3
    case screenShareAudio = 4
}

public enum QASignalCodecId: UInt32, Sendable, Equatable {
    case unspecified = 0
    case opus = 1
    case vp8 = 2
    case h264 = 3
    case vp9 = 4
    case av1 = 5
    case pcmu = 6
    case pcma = 7
}

public enum QASignalCloseCode: UInt32, Sendable, Equatable {
    case unspecified = 0
    case leave = 1
    case replaced = 2
    case kicked = 3
    case callEnded = 4
    case drain = 5
    case resumeExpired = 6
    case unauthorized = 7
    case forbidden = 8
    case callFull = 9
    case e2eeRequired = 10
    case staleGeneration = 11
    case invalid = 12
    case unavailable = 13
}

public enum QASignalError: Error, Sendable, Equatable {
    case e2eeUnsupported
    case initializationFailed
    case invalidArgument(String)
    case invalidState
    case closed
    case mediaUnavailable(transport: QASignalTransportKind?)
    case datagramTooLarge(size: Int, max: Int)
    case transportFailed(String)
    case audioStartFailed(String)
}

public enum QASignalSendResult: Sendable, Equatable {
    case accepted
    case dropped(QASignalError)
}

/// Configuration for `QASignalClient`.
/// `@unchecked Sendable` because `SecCertificate` is an immutable CoreFoundation value.
public struct QASignalOptions: @unchecked Sendable {
    public var transportMode: QASignalTransportMode
    public var includeMetadata: Bool
    public var e2ee: Bool
    public var allowCrossHostMigrate: Bool
    public var wantsStateSnapshots: Bool
    public var wantsStateDeltas: Bool
    public var reconnectBackoffMs: UInt32
    public var maxBackoffMs: UInt32
    public var maxRetries: UInt32
    public var attachTimeoutMs: UInt32
    public var tokenTimeoutMs: UInt32
    public var codecs: [QASignalCodecId]
    /// When `true`, `join` refuses non-media-capable transports (TCP/WSS fallback).
    public var requireMediaCapable: Bool
    /// Optional pinned root CA certificate for dev/enterprise TLS verification.
    /// Never uses insecure skip-verify.
    public var pinnedAnchor: SecCertificate?

    public init(
        transportMode: QASignalTransportMode = .auto,
        includeMetadata: Bool = true,
        e2ee: Bool = false,
        allowCrossHostMigrate: Bool = false,
        wantsStateSnapshots: Bool = true,
        wantsStateDeltas: Bool = false,
        reconnectBackoffMs: UInt32 = 100,
        maxBackoffMs: UInt32 = 5_000,
        maxRetries: UInt32 = 0,
        attachTimeoutMs: UInt32 = 10_000,
        tokenTimeoutMs: UInt32 = 10_000,
        codecs: [QASignalCodecId] = [.opus],
        requireMediaCapable: Bool = false,
        pinnedAnchor: SecCertificate? = nil
    ) {
        self.transportMode = transportMode
        self.includeMetadata = includeMetadata
        self.e2ee = e2ee
        self.allowCrossHostMigrate = allowCrossHostMigrate
        self.wantsStateSnapshots = wantsStateSnapshots
        self.wantsStateDeltas = wantsStateDeltas
        self.reconnectBackoffMs = reconnectBackoffMs
        self.maxBackoffMs = maxBackoffMs
        self.maxRetries = maxRetries
        self.attachTimeoutMs = attachTimeoutMs
        self.tokenTimeoutMs = tokenTimeoutMs
        self.codecs = codecs
        self.requireMediaCapable = requireMediaCapable
        self.pinnedAnchor = pinnedAnchor
    }
}

public struct QASignalTrackSpec: Sendable, Equatable {
    public var trackID: UInt32
    public var trackType: QASignalTrackType
    public var muted: Bool
    public var paused: Bool
    public var codec: QASignalCodecId
    public var payloadType: UInt32
    public var rtxPayloadType: UInt32
    public var redPayloadType: UInt32
    public var clockRate: UInt32
    public var channels: UInt32
    public var dtx: Bool
    public var ssrc: UInt32
    public var rtxSSRC: UInt32
    public var fmtp: String?
    public var rid: String?

    public init(
        trackID: UInt32,
        trackType: QASignalTrackType = .audio,
        muted: Bool = false,
        paused: Bool = false,
        codec: QASignalCodecId = .opus,
        payloadType: UInt32 = 96,
        rtxPayloadType: UInt32 = 0,
        redPayloadType: UInt32 = 0,
        clockRate: UInt32 = 48_000,
        channels: UInt32 = 1,
        dtx: Bool = false,
        ssrc: UInt32 = 0,
        rtxSSRC: UInt32 = 0,
        fmtp: String? = "minptime=10",
        rid: String? = nil
    ) {
        self.trackID = trackID
        self.trackType = trackType
        self.muted = muted
        self.paused = paused
        self.codec = codec
        self.payloadType = payloadType
        self.rtxPayloadType = rtxPayloadType
        self.redPayloadType = redPayloadType
        self.clockRate = clockRate
        self.channels = channels
        self.dtx = dtx
        self.ssrc = ssrc
        self.rtxSSRC = rtxSSRC
        self.fmtp = fmtp
        self.rid = rid
    }
}

/// Type-safe subscription target distinguishing epoch-local numeric IDs from
/// stable cross-epoch `session_id` identity.
public enum QASignalSubscriptionTarget: Sendable, Equatable {
    case participant(id: UInt32, trackID: UInt32)
    case session(id: String, trackType: QASignalTrackType)
}

public struct QASignalSubscription: Sendable, Equatable {
    public var target: QASignalSubscriptionTarget
    public var width: UInt32
    public var height: UInt32
    public var maxFPS: UInt32
    public var rid: String?

    public init(
        target: QASignalSubscriptionTarget,
        width: UInt32 = 0,
        height: UInt32 = 0,
        maxFPS: UInt32 = 0,
        rid: String? = nil
    ) {
        self.target = target
        self.width = width
        self.height = height
        self.maxFPS = maxFPS
        self.rid = rid
    }

    var participantID: UInt32 {
        if case let .participant(id, _) = target { return id }
        return 0
    }

    var trackID: UInt32 {
        if case let .participant(_, trackID) = target { return trackID }
        return 0
    }

    var trackType: QASignalTrackType {
        if case let .session(_, tt) = target { return tt }
        return .unspecified
    }

    var sessionID: String? {
        if case let .session(id, _) = target { return id }
        return nil
    }
}

public typealias QASignalTrackRouteC = QuicAudioSignalCore.QASignalTrackRoute

public struct QASignalTrackRoute: Sendable, Equatable {
    public let participantID: UInt32
    public let trackID: UInt32
    public let receiverID: UInt32
    public let layerIndex: UInt32
    public let trackType: QASignalTrackType
    public let codec: QASignalCodecId
    public let payloadType: UInt8
    public let isRTX: Bool
    public let isRED: Bool

    init(raw: QASignalTrackRouteC) {
        self.participantID = raw.participant_id
        self.trackID = raw.track_id
        self.receiverID = raw.receiver_id
        self.layerIndex = raw.layer_index
        self.trackType = QASignalTrackType(rawValue: raw.track_type) ?? .unspecified
        self.codec = QASignalCodecId(rawValue: raw.codec) ?? .unspecified
        self.payloadType = raw.payload_type
        self.isRTX = raw.is_rtx
        self.isRED = raw.is_red
    }
}

public struct QASignalRxStats: Sendable, Equatable {
    public var trackID: UInt32
    public var sourceEpoch: UInt32
    public var playedMs: UInt32
    public var concealedMs: UInt32
    public var underruns: UInt32
    public var bufferMs: UInt32
    public var packetsLost: UInt32
    public var packetsRecovered: UInt32

    public init(
        trackID: UInt32,
        sourceEpoch: UInt32,
        playedMs: UInt32 = 0,
        concealedMs: UInt32 = 0,
        underruns: UInt32 = 0,
        bufferMs: UInt32 = 0,
        packetsLost: UInt32 = 0,
        packetsRecovered: UInt32 = 0
    ) {
        self.trackID = trackID
        self.sourceEpoch = sourceEpoch
        self.playedMs = playedMs
        self.concealedMs = concealedMs
        self.underruns = underruns
        self.bufferMs = bufferMs
        self.packetsLost = packetsLost
        self.packetsRecovered = packetsRecovered
    }

    func toC() -> QASignalTrackRxStats {
        QASignalTrackRxStats(
            track_id: trackID,
            source_epoch: sourceEpoch,
            played_ms: playedMs,
            concealed_ms: concealedMs,
            underruns: underruns,
            buffer_ms: bufferMs,
            packets_lost: packetsLost,
            packets_recovered: packetsRecovered
        )
    }
}

public struct QASignalAudioHealth: Sendable, Equatable {
    public var maxGlitchMs: UInt32
    public var uplinkDrops: UInt32

    public init(maxGlitchMs: UInt32 = 0, uplinkDrops: UInt32 = 0) {
        self.maxGlitchMs = maxGlitchMs
        self.uplinkDrops = uplinkDrops
    }

    func toC() -> QASignalAudioHealthStats {
        QASignalAudioHealthStats(max_glitch_ms: maxGlitchMs, uplink_drops: uplinkDrops)
    }
}

public struct QASignalInboundRTPPacket: Sendable, Equatable {
    public let generation: UInt32
    public let ssrc: UInt32
    public let payloadType: UInt8
    public let participantID: UInt32
    public let trackID: UInt32
    public let receiverID: UInt32
    public let layerIndex: UInt32
    public let trackType: QASignalTrackType
    public let codec: QASignalCodecId
    public let isRTX: Bool
    public let isRED: Bool
    public let data: Data
}

public struct QASignalAttachedInfo: Sendable, Equatable {
    public let sessionID: String
    public let selfParticipantID: UInt32
    public let epoch: UInt32
    public let stateVersion: UInt32
    public let startedAtUnix: UInt32
    public let e2eeEnabled: Bool
    public let generation: UInt32
    public let url: String
    public let transport: QASignalTransportKind
    public let mediaCapable: Bool
    public let hasSessionUpdate: Bool
}

public struct QASignalLiveParticipant: Sendable, Equatable {
    public let participantID: UInt32
    public let connQuality: UInt8
    public let isSpeaking: Bool
    public let audioLevel: UInt8
}

public struct QASignalInboundTrackInfo: Sendable, Equatable {
    public let receiverID: UInt32
    public let participantID: UInt32
    public let trackID: UInt32
    public let paused: Bool
    public let ssrc: UInt32
    public let rtxSSRC: UInt32
}

public struct QASignalSessionUpdateEvent: Sendable, Equatable {
    public let rawJSON: String
    public let inboundTracksSnapshot: Bool?
    public let inboundTracks: [QASignalInboundTrackInfo]
    public let removedReceiverIDs: [UInt32]
    public let resumeTokenRotated: Bool
    public let resumeTTLSeconds: UInt32
}

public struct QASignalCallSnapshot: Sendable, Equatable {
    public let epoch: UInt32
    public let version: UInt32
    public let rawJSON: String
}

public struct QASignalTransportCapabilities: Sendable, Equatable {
    public let transport: QASignalTransportKind?
    public let mediaCapable: Bool
    public let usableDatagramSize: Int
    public let url: String
}

public enum QASignalEvent: Sendable, Equatable {
    case stateChanged(from: QASignalState, to: QASignalState)
    case attached(QASignalAttachedInfo)
    case sessionUpdate(QASignalSessionUpdateEvent)
    case stateSnapshot(epoch: UInt32, version: UInt32, rawJSON: String)
    case stateDelta(epoch: UInt32, version: UInt32, rawJSON: String)
    case liveState(seq: UInt32, dominantSpeakerID: UInt32, participants: [QASignalLiveParticipant])
    case customEvent(name: String, data: Data)
    case closed(code: QASignalCloseCode, reason: String)
    case error(code: String, message: String)
    case raw(type: String, json: String)

    public var eventType: String {
        switch self {
        case .stateChanged: return "state_changed"
        case .attached: return "attached"
        case .sessionUpdate: return "session_update"
        case .stateSnapshot: return "state_snapshot"
        case .stateDelta: return "state_delta"
        case .liveState: return "live_state"
        case .customEvent: return "custom_event"
        case .closed: return "closed"
        case .error: return "error"
        case let .raw(type, _): return type
        }
    }

    static func parse(json: String) -> QASignalEvent {
        guard let data = json.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let type = obj["type"] as? String else {
            return .raw(type: "unknown", json: json)
        }
        switch type {
        case "state_changed":
            let from = QASignalState(name: obj["from"] as? String ?? "closed")
            let to = QASignalState(name: obj["to"] as? String ?? "closed")
            return .stateChanged(from: from, to: to)
        case "attached":
            let transportStr = obj["transport"] as? String ?? "ws"
            let transport = QASignalTransportKind(rawValue: transportStr) ?? .ws
            return .attached(QASignalAttachedInfo(
                sessionID: obj["session_id"] as? String ?? "",
                selfParticipantID: uint32(obj["self_participant_id"]),
                epoch: uint32(obj["epoch"]),
                stateVersion: uint32(obj["state_version"]),
                startedAtUnix: uint32(obj["started_at_unix"]),
                e2eeEnabled: obj["e2ee_enabled"] as? Bool ?? false,
                generation: uint32(obj["generation"]),
                url: obj["url"] as? String ?? "",
                transport: transport,
                mediaCapable: obj["media_capable"] as? Bool ?? transport.mediaCapable,
                hasSessionUpdate: obj["has_session_update"] as? Bool ?? false
            ))
        case "session_update":
            var tracks: [QASignalInboundTrackInfo] = []
            var removed: [UInt32] = []
            var isSnap: Bool?
            if let it = obj["inbound_tracks"] as? [String: Any] {
                isSnap = it["is_snapshot"] as? Bool
                if let rawTracks = it["tracks"] as? [[String: Any]] {
                    tracks.reserveCapacity(rawTracks.count)
                    for t in rawTracks {
                        tracks.append(QASignalInboundTrackInfo(
                            receiverID: uint32(t["receiver_id"]),
                            participantID: uint32(t["participant_id"]),
                            trackID: uint32(t["track_id"]),
                            paused: t["paused"] as? Bool ?? false,
                            ssrc: uint32(t["ssrc"]),
                            rtxSSRC: uint32(t["rtx_ssrc"])
                        ))
                    }
                }
                if let rawRem = it["removed_receiver_ids"] as? [NSNumber] {
                    removed = rawRem.map(\.uint32Value)
                }
            }
            return .sessionUpdate(QASignalSessionUpdateEvent(
                rawJSON: json,
                inboundTracksSnapshot: isSnap,
                inboundTracks: tracks,
                removedReceiverIDs: removed,
                resumeTokenRotated: obj["resume_token_rotated"] as? Bool ?? false,
                resumeTTLSeconds: uint32(obj["resume_ttl_seconds"])
            ))
        case "state_snapshot":
            return .stateSnapshot(epoch: uint32(obj["epoch"]), version: uint32(obj["version"]), rawJSON: json)
        case "state_delta":
            return .stateDelta(epoch: uint32(obj["epoch"]), version: uint32(obj["version"]), rawJSON: json)
        case "live_state":
            var participants: [QASignalLiveParticipant] = []
            if let list = obj["participants"] as? [[String: Any]] {
                participants.reserveCapacity(list.count)
                for p in list {
                    participants.append(QASignalLiveParticipant(
                        participantID: uint32(p["participant_id"]),
                        connQuality: UInt8(truncatingIfNeeded: uint32(p["conn_quality"])),
                        isSpeaking: p["is_speaking"] as? Bool ?? false,
                        audioLevel: UInt8(truncatingIfNeeded: uint32(p["audio_level"]))
                    ))
                }
            }
            return .liveState(
                seq: uint32(obj["seq"]),
                dominantSpeakerID: uint32(obj["dominant_speaker_id"]),
                participants: participants
            )
        case "custom_event":
            let name = obj["name"] as? String ?? ""
            let b64 = obj["data_b64"] as? String ?? ""
            let payload = b64.isEmpty ? Data() : (Data(base64Encoded: b64) ?? Data())
            return .customEvent(name: name, data: payload)
        case "closed":
            let code = QASignalCloseCode(rawValue: uint32(obj["code"])) ?? .unspecified
            let reason = obj["reason"] as? String ?? "unspecified"
            return .closed(code: code, reason: reason)
        case "error":
            return .error(
                code: obj["code"] as? String ?? "unknown",
                message: obj["message"] as? String ?? ""
            )
        default:
            return .raw(type: type, json: json)
        }
    }

    private static func uint32(_ val: Any?) -> UInt32 {
        (val as? NSNumber)?.uint32Value ?? 0
    }
}

/// Immutable, thread-safe callback bundle delivered on a dedicated serial callback queue.
public struct QASignalCallbacks: Sendable {
    public var onEvent: (@Sendable (QASignalEvent) -> Void)?
    public var onInboundRTP: (@Sendable (QASignalInboundRTPPacket) -> Void)?
    public var onInboundRTCP: (@Sendable (Data) -> Void)?
    public var onDatagramDropped: (@Sendable (QASignalError) -> Void)?
    /// Async JWT provider invoked with `(reason, reqID, completion)`.
    /// Call `completion` with fresh UTF-8 JWT bytes or `nil` on failure.
    public var tokenProvider: (@Sendable (String, @escaping @Sendable (Data?) -> Void) -> Void)?

    public init(
        onEvent: (@Sendable (QASignalEvent) -> Void)? = nil,
        onInboundRTP: (@Sendable (QASignalInboundRTPPacket) -> Void)? = nil,
        onInboundRTCP: (@Sendable (Data) -> Void)? = nil,
        onDatagramDropped: (@Sendable (QASignalError) -> Void)? = nil,
        tokenProvider: (@Sendable (String, @escaping @Sendable (Data?) -> Void) -> Void)? = nil
    ) {
        self.onEvent = onEvent
        self.onInboundRTP = onInboundRTP
        self.onInboundRTCP = onInboundRTCP
        self.onDatagramDropped = onDatagramDropped
        self.tokenProvider = tokenProvider
    }
}
