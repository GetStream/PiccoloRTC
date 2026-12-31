import Foundation
import os
import Security
import QuicAudioSignalCore

public enum TransportMode: UInt32, Sendable {
    case auto = 0
    case quic = 1
    case tcp = 2
    case ws = 3
}

public enum TransportKind: String, Sendable, Equatable {
    case quic
    case tcp
    case ws

    public var mediaCapable: Bool { true }

    init?(rawTransport: UInt32) {
        switch rawTransport {
        case 1: self = .quic
        case 2: self = .tcp
        case 3: self = .ws
        default: return nil
        }
    }
}

public enum ConnectionState: UInt32, Sendable, Equatable {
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

public enum TrackType: UInt32, Sendable, Equatable {
    case unspecified = 0
    case audio = 1
    case video = 2
    case screenShare = 3
    case screenShareAudio = 4
}

public enum CodecId: UInt32, Sendable, Equatable {
    case unspecified = 0
    case opus = 1
    case vp8 = 2
    case h264 = 3
    case vp9 = 4
    case av1 = 5
    case pcmu = 6
    case pcma = 7
}

public enum CloseCode: UInt32, Sendable, Equatable {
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

public enum PiccoloError: Error, LocalizedError, Sendable, Equatable {
    case e2eeUnsupported
    case initializationFailed
    case invalidArgument(String)
    case invalidState
    case closed
    case mediaUnavailable(transport: TransportKind?)
    case datagramTooLarge(size: Int, max: Int)
    case transportFailed(String)
    case audioStartFailed(String)
    case micPermissionDenied

    public var errorDescription: String? { eventMessage }

    var eventCode: String {
        switch self {
        case .e2eeUnsupported: return "e2ee_unsupported"
        case .initializationFailed: return "initialization_failed"
        case .invalidArgument: return "invalid_argument"
        case .invalidState: return "invalid_state"
        case .closed: return "closed"
        case .mediaUnavailable: return "media_unavailable"
        case .datagramTooLarge: return "datagram_too_large"
        case .transportFailed: return "transport_failed"
        case .audioStartFailed: return "audio_start_failed"
        case .micPermissionDenied: return "mic_permission_denied"
        }
    }

    var eventMessage: String {
        switch self {
        case .e2eeUnsupported: return "end-to-end encryption is not supported"
        case .initializationFailed: return "failed to initialize client"
        case let .invalidArgument(msg): return msg
        case .invalidState: return "invalid client state"
        case .closed: return "client is closed"
        case let .mediaUnavailable(transport):
            return transport.map { "media unavailable on \($0.rawValue)" } ?? "media unavailable"
        case let .datagramTooLarge(size, max):
            return "datagram too large (\(size) > \(max))"
        case let .transportFailed(msg): return msg
        case let .audioStartFailed(msg): return msg
        case .micPermissionDenied: return "microphone permission denied"
        }
    }
}

public enum AudioRoute: String, Sendable, Equatable {
    case speaker
    case earpiece
    case bluetooth
    case wired
    case unknown
}

public enum AudioDeviceKind: String, Sendable, Equatable {
    case input
    case output
}

public struct AudioDevice: Sendable, Equatable, Identifiable {
    public let id: String
    public let name: String
    public let kind: AudioDeviceKind
    public let route: AudioRoute

    public init(id: String, name: String, kind: AudioDeviceKind, route: AudioRoute) {
        self.id = id
        self.name = name
        self.kind = kind
        self.route = route
    }
}

public struct AudioState: Sendable, Equatable {
    public let canPublish: Bool
    public let isMuted: Bool
    public let isOutputMuted: Bool
    public let route: AudioRoute
    public let inputDevices: [AudioDevice]
    public let outputDevices: [AudioDevice]
    public let levels: AudioLevels
    public let mutedParticipants: Set<String>

    public init(
        canPublish: Bool,
        isMuted: Bool,
        isOutputMuted: Bool,
        route: AudioRoute,
        inputDevices: [AudioDevice],
        outputDevices: [AudioDevice],
        levels: AudioLevels,
        mutedParticipants: Set<String>
    ) {
        self.canPublish = canPublish
        self.isMuted = isMuted
        self.isOutputMuted = isOutputMuted
        self.route = route
        self.inputDevices = inputDevices
        self.outputDevices = outputDevices
        self.levels = levels
        self.mutedParticipants = mutedParticipants
    }
}

public struct PiccoloCallState: Sendable, Equatable {
    public let connection: ConnectionState
    public let transport: TransportKind?
    public let sessionID: String
    public let selfParticipantID: UInt32
    public let generation: UInt32
    public let participants: [Participant]
    public let grants: CallGrants?
    public let stats: CallStats
    public let audio: AudioState

    public init(
        connection: ConnectionState,
        transport: TransportKind?,
        sessionID: String,
        selfParticipantID: UInt32,
        generation: UInt32,
        participants: [Participant],
        grants: CallGrants?,
        stats: CallStats,
        audio: AudioState
    ) {
        self.connection = connection
        self.transport = transport
        self.sessionID = sessionID
        self.selfParticipantID = selfParticipantID
        self.generation = generation
        self.participants = participants
        self.grants = grants
        self.stats = stats
        self.audio = audio
    }
}

public struct AudioLevels: Sendable, Equatable {
    public let rx: Float
    public let tx: Float

    public static let zero = AudioLevels(rx: 0, tx: 0)

    public init(rx: Float, tx: Float) {
        self.rx = rx
        self.tx = tx
    }
}

public struct ParticipantAudioLevel: Sendable, Equatable {
    public let participantID: UInt32
    public let userID: String
    public let sessionID: String
    public let trackID: UInt32
    public let ssrc: UInt32
    public let level: Float
    public let dbov: UInt8
    public let isSpeaking: Bool
    public let isLocal: Bool
    public let fromExtension: Bool

    public init(
        participantID: UInt32,
        userID: String,
        sessionID: String,
        trackID: UInt32,
        ssrc: UInt32,
        level: Float,
        dbov: UInt8,
        isSpeaking: Bool,
        isLocal: Bool,
        fromExtension: Bool
    ) {
        self.participantID = participantID
        self.userID = userID
        self.sessionID = sessionID
        self.trackID = trackID
        self.ssrc = ssrc
        self.level = level
        self.dbov = dbov
        self.isSpeaking = isSpeaking
        self.isLocal = isLocal
        self.fromExtension = fromExtension
    }
}

public enum ConnectionQuality: String, Sendable, Equatable {
    case excellent
    case good
    case fair
    case poor
    case unknown
}

public struct CallStats: Sendable, Equatable {
    public let state: ConnectionState
    public let transport: TransportKind?
    public let generation: UInt32
    public let playedMs: UInt32
    public let underruns: UInt32
    public let quality: ConnectionQuality

    public init(
        state: ConnectionState,
        transport: TransportKind?,
        generation: UInt32,
        playedMs: UInt32,
        underruns: UInt32,
        quality: ConnectionQuality
    ) {
        self.state = state
        self.transport = transport
        self.generation = generation
        self.playedMs = playedMs
        self.underruns = underruns
        self.quality = quality
    }
}

public enum SendResult: Sendable, Equatable {
    case accepted
    case dropped(PiccoloError)
}

/// Configuration for `PiccoloClient`.
/// `@unchecked Sendable` because `SecCertificate` is an immutable CoreFoundation value.
public struct ClientOptions: @unchecked Sendable {
    public var transportMode: TransportMode
    public var includeMetadata: Bool
    public var e2ee: Bool
    public var allowCrossHostMigrate: Bool
    var wantsStateSnapshots: Bool
    var wantsStateDeltas: Bool
    public var reconnectBackoffMs: UInt32
    public var maxBackoffMs: UInt32
    public var maxRetries: UInt32
    public var attachTimeoutMs: UInt32
    public var tokenTimeoutMs: UInt32
    public var codecs: [CodecId]
    /// When `true`, `join` refuses non-media-capable transports (TCP/WSS fallback).
    public var requireMediaCapable: Bool
    /// Optional pinned root CA certificate for dev/enterprise TLS verification.
    /// Never uses insecure skip-verify.
    public var pinnedAnchor: SecCertificate?

    public init(
        transportMode: TransportMode = .auto,
        includeMetadata: Bool = true,
        e2ee: Bool = false,
        allowCrossHostMigrate: Bool = false,
        reconnectBackoffMs: UInt32 = 100,
        maxBackoffMs: UInt32 = 5_000,
        maxRetries: UInt32 = 0,
        attachTimeoutMs: UInt32 = 10_000,
        tokenTimeoutMs: UInt32 = 10_000,
        codecs: [CodecId] = [.opus],
        requireMediaCapable: Bool = false,
        pinnedAnchor: SecCertificate? = nil
    ) {
        self.transportMode = transportMode
        self.includeMetadata = includeMetadata
        self.e2ee = e2ee
        self.allowCrossHostMigrate = allowCrossHostMigrate
        self.wantsStateSnapshots = true
        self.wantsStateDeltas = false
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

public struct TrackSpec: Sendable, Equatable {
    public var trackID: UInt32
    public var trackType: TrackType
    public var muted: Bool
    public var paused: Bool
    public var codec: CodecId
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
        trackType: TrackType = .audio,
        muted: Bool = false,
        paused: Bool = false,
        codec: CodecId = .opus,
        payloadType: UInt32 = UInt32(AudioEngine.defaultPayloadType),
        rtxPayloadType: UInt32 = 0,
        redPayloadType: UInt32 = 0,
        clockRate: UInt32 = 48_000,
        channels: UInt32 = 1,
        dtx: Bool = false,
        ssrc: UInt32 = 0,
        rtxSSRC: UInt32 = 0,
        fmtp: String? = AudioEngine.defaultOpusFmtp,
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
public enum SubscriptionTarget: Sendable, Equatable {
    case participant(id: UInt32, trackID: UInt32)
    case session(id: String, trackType: TrackType)
}

public struct Subscription: Sendable, Equatable {
    public var target: SubscriptionTarget
    public var width: UInt32
    public var height: UInt32
    public var maxFPS: UInt32
    public var rid: String?

    public init(
        target: SubscriptionTarget,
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

    var trackType: TrackType {
        if case let .session(_, tt) = target { return tt }
        return .unspecified
    }

    var sessionID: String? {
        if case let .session(id, _) = target { return id }
        return nil
    }
}

public struct TrackRoute: Sendable, Equatable {
    public let participantID: UInt32
    public let trackID: UInt32
    public let receiverID: UInt32
    public let layerIndex: UInt32
    public let trackType: TrackType
    public let codec: CodecId
    public let payloadType: UInt8
    public let isRTX: Bool
    public let isRED: Bool

    init(raw: QASignalTrackRoute) {
        self.participantID = raw.participant_id
        self.trackID = raw.track_id
        self.receiverID = raw.receiver_id
        self.layerIndex = raw.layer_index
        self.trackType = TrackType(rawValue: raw.track_type) ?? .unspecified
        self.codec = CodecId(rawValue: raw.codec) ?? .unspecified
        self.payloadType = raw.payload_type
        self.isRTX = raw.is_rtx
        self.isRED = raw.is_red
    }
}

public struct RxStats: Sendable, Equatable {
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

public struct AudioHealth: Sendable, Equatable {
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

public struct InboundRTPPacket: Sendable, Equatable {
    public let generation: UInt32
    public let ssrc: UInt32
    public let payloadType: UInt8
    public let participantID: UInt32
    public let trackID: UInt32
    public let receiverID: UInt32
    public let layerIndex: UInt32
    public let trackType: TrackType
    public let codec: CodecId
    public let isRTX: Bool
    public let isRED: Bool
    public let publisherSessionID: String
    /// Raw RTP packet bytes. May be a `Data` slice with a non-zero `startIndex`;
    /// index relative to `data.startIndex` or read via `withUnsafeBytes`.
    public let data: Data
    let arrivalMs: UInt64
    let isQUIC: Bool?

    public static func == (lhs: InboundRTPPacket, rhs: InboundRTPPacket) -> Bool {
        lhs.generation == rhs.generation &&
            lhs.ssrc == rhs.ssrc &&
            lhs.payloadType == rhs.payloadType &&
            lhs.participantID == rhs.participantID &&
            lhs.trackID == rhs.trackID &&
            lhs.receiverID == rhs.receiverID &&
            lhs.layerIndex == rhs.layerIndex &&
            lhs.trackType == rhs.trackType &&
            lhs.codec == rhs.codec &&
            lhs.isRTX == rhs.isRTX &&
            lhs.isRED == rhs.isRED &&
            lhs.publisherSessionID == rhs.publisherSessionID &&
            lhs.data == rhs.data
    }

    public init(
        generation: UInt32,
        ssrc: UInt32,
        payloadType: UInt8,
        participantID: UInt32,
        trackID: UInt32,
        receiverID: UInt32,
        layerIndex: UInt32,
        trackType: TrackType,
        codec: CodecId,
        isRTX: Bool,
        isRED: Bool,
        publisherSessionID: String = "",
        data: Data
    ) {
        self.init(
            generation: generation,
            ssrc: ssrc,
            payloadType: payloadType,
            participantID: participantID,
            trackID: trackID,
            receiverID: receiverID,
            layerIndex: layerIndex,
            trackType: trackType,
            codec: codec,
            isRTX: isRTX,
            isRED: isRED,
            publisherSessionID: publisherSessionID,
            data: data,
            arrivalMs: 0,
            isQUIC: nil
        )
    }

    init(
        generation: UInt32,
        ssrc: UInt32,
        payloadType: UInt8,
        participantID: UInt32,
        trackID: UInt32,
        receiverID: UInt32,
        layerIndex: UInt32,
        trackType: TrackType,
        codec: CodecId,
        isRTX: Bool,
        isRED: Bool,
        publisherSessionID: String = "",
        data: Data,
        arrivalMs: UInt64,
        isQUIC: Bool?
    ) {
        self.generation = generation
        self.ssrc = ssrc
        self.payloadType = payloadType
        self.participantID = participantID
        self.trackID = trackID
        self.receiverID = receiverID
        self.layerIndex = layerIndex
        self.trackType = trackType
        self.codec = codec
        self.isRTX = isRTX
        self.isRED = isRED
        self.publisherSessionID = publisherSessionID
        self.data = data
        self.arrivalMs = arrivalMs
        self.isQUIC = isQUIC
    }
}

public struct AttachedInfo: Sendable, Equatable {
    public let sessionID: String
    public let selfParticipantID: UInt32
    public let epoch: UInt32
    public let startedAtUnix: UInt32
    public let e2eeEnabled: Bool
    public let generation: UInt32
    public let url: String
    public let transport: TransportKind
    public let mediaCapable: Bool
    let hasInitialPublishGrant: Bool

    public static func == (lhs: AttachedInfo, rhs: AttachedInfo) -> Bool {
        lhs.sessionID == rhs.sessionID &&
            lhs.selfParticipantID == rhs.selfParticipantID &&
            lhs.epoch == rhs.epoch &&
            lhs.startedAtUnix == rhs.startedAtUnix &&
            lhs.e2eeEnabled == rhs.e2eeEnabled &&
            lhs.generation == rhs.generation &&
            lhs.url == rhs.url &&
            lhs.transport == rhs.transport &&
            lhs.mediaCapable == rhs.mediaCapable
    }

    init(
        sessionID: String,
        selfParticipantID: UInt32,
        epoch: UInt32,
        startedAtUnix: UInt32,
        e2eeEnabled: Bool,
        generation: UInt32,
        url: String,
        transport: TransportKind,
        mediaCapable: Bool,
        hasInitialPublishGrant: Bool = false
    ) {
        self.sessionID = sessionID
        self.selfParticipantID = selfParticipantID
        self.epoch = epoch
        self.startedAtUnix = startedAtUnix
        self.e2eeEnabled = e2eeEnabled
        self.generation = generation
        self.url = url
        self.transport = transport
        self.mediaCapable = mediaCapable
        self.hasInitialPublishGrant = hasInitialPublishGrant
    }
}

public struct TrackEncoding: Sendable, Equatable {
    public let codec: CodecId
    public let payloadType: UInt32
    public let rtxPayloadType: UInt32
    public let redPayloadType: UInt32
    public let clockRate: UInt32
    public let channels: UInt32
    public let dtx: Bool
    public let fmtp: String?
}

public struct TrackLayer: Sendable, Equatable {
    public let ssrc: UInt32
    public let rtxSSRC: UInt32
    public let rid: String?
    public let width: UInt32
    public let height: UInt32
    public let fps: UInt32
    public let maxBitrateBps: UInt32
    public let inactive: Bool
}

public struct Track: Sendable, Equatable {
    public let trackID: UInt32
    public let trackType: TrackType
    public let muted: Bool
    public let paused: Bool
    public let encodings: [TrackEncoding]
    public let layers: [TrackLayer]
}

public struct ParticipantMetadata: Sendable, Equatable {
    public let name: String
    public let image: String
    public let roles: [String]
    public let joinedAtOffsetSeconds: UInt32
    public let custom: Data?
}

public struct Participant: Sendable, Equatable {
    public let participantID: UInt32
    public let backstage: Bool
    public let userID: String
    public let sessionID: String
    public let tracks: [Track]
    public let metadata: ParticipantMetadata?
}

public struct CallState: Sendable, Equatable {
    public let epoch: UInt32
    public let version: UInt32
    public let truncated: Bool
    public let total: UInt32
    public let anonymous: UInt32
    public let pins: [UInt32]
    public let participants: [Participant]
}

public struct CallGrants: Sendable, Equatable {
    public let canPublishAudio: Bool
    public let canPublishVideo: Bool
    public let canScreenshare: Bool

    public init(canPublishAudio: Bool, canPublishVideo: Bool, canScreenshare: Bool) {
        self.canPublishAudio = canPublishAudio
        self.canPublishVideo = canPublishVideo
        self.canScreenshare = canScreenshare
    }
}

public struct RemoteMute: Sendable, Equatable {
    public let trackID: UInt32
    public let reason: UInt32

    public init(trackID: UInt32, reason: UInt32) {
        self.trackID = trackID
        self.reason = reason
    }
}

public struct TransportCapabilities: Sendable, Equatable {
    public let transport: TransportKind?
    public let mediaCapable: Bool
    public let usableDatagramSize: Int
    public let url: String
}

public enum CallEvent: Sendable, Equatable {
    case stateChanged(from: ConnectionState, to: ConnectionState)
    case attached(AttachedInfo)
    case callState(CallState)
    case grantsChanged(CallGrants)
    case remoteMuted(RemoteMute)
    case customEvent(name: String, data: Data)
    case closed(code: CloseCode, reason: String)
    case error(code: String, message: String)

    public var eventType: String {
        switch self {
        case .stateChanged: return "state_changed"
        case .attached: return "attached"
        case .callState: return "call_state"
        case .grantsChanged: return "grants_changed"
        case .remoteMuted: return "remote_muted"
        case .customEvent: return "custom_event"
        case .closed: return "closed"
        case .error: return "error"
        }
    }

    static func decodeCustomEvent(bytes: Data) -> CallEvent? {
        guard bytes.count >= 2 else { return nil }
        let start = bytes.startIndex
        let nameLen = Int(bytes[start])
        guard nameLen >= 1, nameLen <= 64, 1 + nameLen <= bytes.count else { return nil }
        let nameStart = bytes.index(after: start)
        let nameEnd = bytes.index(nameStart, offsetBy: nameLen)
        let nameBytes = bytes[nameStart..<nameEnd]
        guard !nameBytes.contains(0),
              let name = String(bytes: nameBytes, encoding: .utf8) else {
            return nil
        }
        let data = nameEnd < bytes.endIndex ? Data(bytes[nameEnd...]) : Data()
        return .customEvent(name: name, data: data)
    }

    static func parseEvents(json: String) -> [CallEvent] {
        guard let data = json.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let type = obj["type"] as? String else {
            return []
        }
        switch type {
        case "state_changed":
            let from = ConnectionState(name: obj["from"] as? String ?? "closed")
            let to = ConnectionState(name: obj["to"] as? String ?? "closed")
            return [.stateChanged(from: from, to: to)]
        case "attached":
            let transportStr = obj["transport"] as? String ?? "ws"
            let transport = TransportKind(rawValue: transportStr) ?? .ws
            return [.attached(AttachedInfo(
                sessionID: obj["session_id"] as? String ?? "",
                selfParticipantID: uint32(obj["self_participant_id"]),
                epoch: uint32(obj["epoch"]),
                startedAtUnix: uint32(obj["started_at_unix"]),
                e2eeEnabled: obj["e2ee_enabled"] as? Bool ?? false,
                generation: uint32(obj["generation"]),
                url: obj["url"] as? String ?? "",
                transport: transport,
                mediaCapable: obj["media_capable"] as? Bool ?? transport.mediaCapable,
                hasInitialPublishGrant: obj["can_publish_audio"] as? Bool ?? false
            ))]
        case "state_snapshot":
            return [.callState(parseCallState(obj))]
        case "session_update":
            var out: [CallEvent] = []
            if let g = obj["grants"] as? [String: Any] {
                out.append(.grantsChanged(CallGrants(
                    canPublishAudio: g["can_publish_audio"] as? Bool ?? false,
                    canPublishVideo: g["can_publish_video"] as? Bool ?? false,
                    canScreenshare: g["can_screenshare"] as? Bool ?? false
                )))
            }
            if let mutes = obj["remote_mutes"] as? [[String: Any]] {
                for m in mutes {
                    out.append(.remoteMuted(RemoteMute(
                        trackID: uint32(m["track_id"]),
                        reason: uint32(m["reason"])
                    )))
                }
            }
            return out
        case "closed":
            let code = CloseCode(rawValue: uint32(obj["code"])) ?? .unspecified
            let reason = obj["reason"] as? String ?? "unspecified"
            return [.closed(code: code, reason: reason)]
        case "error":
            return [.error(
                code: obj["code"] as? String ?? "unknown",
                message: obj["message"] as? String ?? ""
            )]
        default:
            return []
        }
    }

    private static func parseCallState(_ obj: [String: Any]) -> CallState {
        let pins = (obj["pins"] as? [NSNumber])?.map(\.uint32Value) ?? []
        var parts: [Participant] = []
        if let rawParts = obj["participants"] as? [[String: Any]] {
            parts.reserveCapacity(rawParts.count)
            for p in rawParts {
                var tracks: [Track] = []
                if let rawTracks = p["tracks"] as? [[String: Any]] {
                    tracks.reserveCapacity(rawTracks.count)
                    for t in rawTracks {
                        var encs: [TrackEncoding] = []
                        if let rawEncs = t["encodings"] as? [[String: Any]] {
                            encs.reserveCapacity(rawEncs.count)
                            for e in rawEncs {
                                encs.append(TrackEncoding(
                                    codec: CodecId(rawValue: uint32(e["codec"])) ?? .unspecified,
                                    payloadType: uint32(e["payload_type"]),
                                    rtxPayloadType: uint32(e["rtx_payload_type"]),
                                    redPayloadType: uint32(e["red_payload_type"]),
                                    clockRate: uint32(e["clock_rate"]),
                                    channels: uint32(e["channels"]),
                                    dtx: e["dtx"] as? Bool ?? false,
                                    fmtp: e["fmtp"] as? String
                                ))
                            }
                        }
                        var layers: [TrackLayer] = []
                        if let rawLayers = t["layers"] as? [[String: Any]] {
                            layers.reserveCapacity(rawLayers.count)
                            for l in rawLayers {
                                layers.append(TrackLayer(
                                    ssrc: uint32(l["ssrc"]),
                                    rtxSSRC: uint32(l["rtx_ssrc"]),
                                    rid: l["rid"] as? String,
                                    width: uint32(l["width"]),
                                    height: uint32(l["height"]),
                                    fps: uint32(l["fps"]),
                                    maxBitrateBps: uint32(l["max_bitrate_bps"]),
                                    inactive: l["inactive"] as? Bool ?? false
                                ))
                            }
                        }
                        tracks.append(Track(
                            trackID: uint32(t["track_id"]),
                            trackType: TrackType(rawValue: uint32(t["track_type"])) ?? .unspecified,
                            muted: t["muted"] as? Bool ?? false,
                            paused: t["paused"] as? Bool ?? false,
                            encodings: encs,
                            layers: layers
                        ))
                    }
                }
                var md: ParticipantMetadata?
                if let m = p["metadata"] as? [String: Any] {
                    var customData: Data?
                    if let customStr = m["custom"] as? String {
                        customData = customStr.data(using: .utf8)
                    } else if let b64 = m["custom_b64"] as? String {
                        customData = Data(base64Encoded: b64)
                    }
                    md = ParticipantMetadata(
                        name: m["name"] as? String ?? "",
                        image: m["image"] as? String ?? "",
                        roles: m["roles"] as? [String] ?? [],
                        joinedAtOffsetSeconds: uint32(m["joined_at_offset_seconds"]),
                        custom: customData
                    )
                }
                parts.append(Participant(
                    participantID: uint32(p["participant_id"]),
                    backstage: p["backstage"] as? Bool ?? false,
                    userID: p["user_id"] as? String ?? "",
                    sessionID: p["session_id"] as? String ?? "",
                    tracks: tracks,
                    metadata: md
                ))
            }
        }
        return CallState(
            epoch: uint32(obj["epoch"]),
            version: uint32(obj["version"]),
            truncated: obj["truncated"] as? Bool ?? false,
            total: uint32(obj["total"]),
            anonymous: uint32(obj["anonymous"]),
            pins: pins,
            participants: parts
        )
    }

    private static func uint32(_ val: Any?) -> UInt32 {
        (val as? NSNumber)?.uint32Value ?? 0
    }
}

/// Immutable, thread-safe callback bundle delivered on a dedicated serial callback queue.
public struct ClientCallbacks: Sendable {
    public var onEvent: (@Sendable (CallEvent) -> Void)?
    public var onInboundRTP: (@Sendable (InboundRTPPacket) -> Void)?
    /// Invoked with raw inbound RTCP bytes. May be a `Data` slice with a non-zero `startIndex`;
    /// index relative to `data.startIndex` or read via `withUnsafeBytes`.
    public var onInboundRTCP: (@Sendable (Data) -> Void)?
    public var onDatagramDropped: (@Sendable (PiccoloError) -> Void)?
    /// Async JWT provider invoked with `(reason, completion)`.
    /// Call `completion` with fresh UTF-8 JWT bytes or `nil` on failure.
    public var tokenProvider: (@Sendable (String, @escaping @Sendable (Data?) -> Void) -> Void)?

    public init(
        onEvent: (@Sendable (CallEvent) -> Void)? = nil,
        onInboundRTP: (@Sendable (InboundRTPPacket) -> Void)? = nil,
        onInboundRTCP: (@Sendable (Data) -> Void)? = nil,
        onDatagramDropped: (@Sendable (PiccoloError) -> Void)? = nil,
        tokenProvider: (@Sendable (String, @escaping @Sendable (Data?) -> Void) -> Void)? = nil
    ) {
        self.onEvent = onEvent
        self.onInboundRTP = onInboundRTP
        self.onInboundRTCP = onInboundRTCP
        self.onDatagramDropped = onDatagramDropped
        self.tokenProvider = tokenProvider
    }
}

struct BoundedRing<Element> {
    private var buffer: [Element?]
    private var head = 0
    private var count = 0
    let capacity: Int

    init(capacity: Int) {
        self.capacity = max(1, capacity)
        self.buffer = Array(repeating: nil, count: self.capacity)
    }

    mutating func pushOverwriteOldest(_ element: Element) {
        if count == capacity {
            buffer[head] = element
            head = (head + 1) % capacity
        } else {
            buffer[(head + count) % capacity] = element
            count += 1
        }
    }

    mutating func pop() -> Element? {
        guard count > 0 else { return nil }
        let element = buffer[head]
        buffer[head] = nil
        head = (head + 1) % capacity
        count -= 1
        return element
    }

    var isEmpty: Bool { count == 0 }
    var isFull: Bool { count == capacity }

    mutating func clear() {
        guard count > 0 else {
            head = 0
            return
        }
        for i in 0..<count {
            buffer[(head + i) % capacity] = nil
        }
        head = 0
        count = 0
    }

    mutating func removeAll(where predicate: (Element) -> Bool) {
        guard count > 0 else { return }
        var kept: [Element] = []
        kept.reserveCapacity(count)
        for i in 0..<count {
            let idx = (head + i) % capacity
            if let item = buffer[idx] {
                if !predicate(item) {
                    kept.append(item)
                }
                buffer[idx] = nil
            }
        }
        head = 0
        count = kept.count
        for (i, item) in kept.enumerated() {
            buffer[i] = item
        }
    }
}

/// Heap-allocated `os_unfair_lock` wrapper compatible with iOS 15+.
/// Avoids taking `&self.lock` on an inline stored property (Swift exclusivity UB).
final class UnfairLock: @unchecked Sendable {
    private let storage: UnsafeMutablePointer<os_unfair_lock>

    init() {
        storage = .allocate(capacity: 1)
        storage.initialize(to: os_unfair_lock())
    }

    deinit {
        storage.deinitialize(count: 1)
        storage.deallocate()
    }

    @inline(__always)
    func withLock<T>(_ body: () throws -> T) rethrows -> T {
        os_unfair_lock_lock(storage)
        defer { os_unfair_lock_unlock(storage) }
        return try body()
    }
}
