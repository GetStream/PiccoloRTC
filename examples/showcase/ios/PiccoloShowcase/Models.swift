import Foundation
import PiccoloRTC
import SwiftUI

// MARK: - Transport & Quality Controls

enum TransportChoice: String, CaseIterable, Identifiable, Sendable {
    case auto
    case quic
    case tcp
    case wss

    var id: String { rawValue }

    var label: String {
        switch self {
        case .auto: return "Auto"
        case .quic: return "QUIC"
        case .tcp: return "TCP"
        case .wss: return "WSS"
        }
    }

    var sdkMode: TransportMode {
        switch self {
        case .auto: return .auto
        case .quic: return .quic
        case .tcp: return .tcp
        case .wss: return .ws
        }
    }

    static var migrationChoices: [TransportChoice] {
        [.quic, .tcp, .wss]
    }
}

enum QualityLevel: String, CaseIterable, Identifiable, Sendable {
    case excellent
    case good
    case fair
    case poor

    var id: String { rawValue }

    var label: String {
        rawValue.capitalized
    }

    var tint: Color {
        switch self {
        case .excellent: return .green
        case .good: return .teal
        case .fair: return .orange
        case .poor: return .red
        }
    }

    static func from(connQuality: UInt8) -> QualityLevel {
        switch connQuality {
        case 3: return .excellent
        case 2: return .good
        case 1: return .fair
        default: return .poor
        }
    }
}

enum ModerationAction: String, CaseIterable, Identifiable, Sendable {
    case mute
    case unmute
    case pin
    case unpin
    case backstageOn = "backstage_on"
    case backstageOff = "backstage_off"
    case kick

    var id: String { rawValue }

    var label: String {
        switch self {
        case .mute: return "Mute"
        case .unmute: return "Unmute"
        case .pin: return "Pin"
        case .unpin: return "Unpin"
        case .backstageOn: return "Backstage On"
        case .backstageOff: return "Backstage Off"
        case .kick: return "Kick"
        }
    }

    var systemImage: String {
        switch self {
        case .mute: return "mic.slash.fill"
        case .unmute: return "mic.fill"
        case .pin: return "pin.fill"
        case .unpin: return "pin.slash"
        case .backstageOn: return "theatermasks.fill"
        case .backstageOff: return "person.wave.2.fill"
        case .kick: return "xmark.octagon.fill"
        }
    }

    var isDestructive: Bool { self == .kick }
}

enum PermissionDecision: String, Sendable {
    case approve
    case deny
}

struct CallTelemetryParticipant: Decodable, Sendable, Equatable {
    let participantID: UInt32
    let connQuality: UInt8
    let isSpeaking: Bool
    let audioLevel: UInt8

    enum CodingKeys: String, CodingKey {
        case participantID = "participant_id"
        case connQuality = "conn_quality"
        case isSpeaking = "is_speaking"
        case audioLevel = "audio_level"
    }

    init(participantID: UInt32, connQuality: UInt8, isSpeaking: Bool, audioLevel: UInt8) {
        self.participantID = participantID
        self.connQuality = connQuality
        self.isSpeaking = isSpeaking
        self.audioLevel = audioLevel
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        participantID = try c.decodeIfPresent(UInt32.self, forKey: .participantID) ?? 0
        connQuality = try c.decodeIfPresent(UInt8.self, forKey: .connQuality) ?? 3
        isSpeaking = try c.decodeIfPresent(Bool.self, forKey: .isSpeaking) ?? false
        audioLevel = try c.decodeIfPresent(UInt8.self, forKey: .audioLevel) ?? 0
    }
}

struct CallTelemetryPayload: Decodable, Sendable {
    let seq: UInt32
    let dominantSpeakerID: UInt32
    let participants: [CallTelemetryParticipant]

    enum CodingKeys: String, CodingKey {
        case seq
        case dominantSpeakerID = "dominant_speaker_id"
        case participants
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        seq = try c.decodeIfPresent(UInt32.self, forKey: .seq) ?? 0
        dominantSpeakerID = try c.decodeIfPresent(UInt32.self, forKey: .dominantSpeakerID) ?? 0
        participants = try c.decodeIfPresent([CallTelemetryParticipant].self, forKey: .participants) ?? []
    }
}

// MARK: - Materialized Call Participant

struct CallParticipant: Identifiable, Sendable, Equatable {
    let participantID: UInt32
    let sessionID: String
    let userID: String
    let displayName: String
    let roles: [String]
    let backstage: Bool
    let isMuted: Bool
    let isPinned: Bool
    let isSelf: Bool
    let isDominantSpeaker: Bool
    let isSpeaking: Bool
    let audioLevel: UInt8      // 0...31
    let connQuality: UInt8     // 0...3
    let hasAudioTrack: Bool
    let nodeName: String?
    let transportName: String?

    var id: String {
        sessionID.isEmpty ? "pid-\(participantID)" : sessionID
    }
}

// MARK: - Control Plane HTTP API DTOs

enum FlexibleJSONValue: Decodable, Sendable, Equatable {
    case string(String)
    case int(Int64)
    case double(Double)
    case bool(Bool)
    case object([String: FlexibleJSONValue])
    case array([FlexibleJSONValue])
    case null

    init(from decoder: Decoder) throws {
        let single = try decoder.singleValueContainer()
        if single.decodeNil() {
            self = .null
        } else if let b = try? single.decode(Bool.self) {
            self = .bool(b)
        } else if let i = try? single.decode(Int64.self) {
            self = .int(i)
        } else if let d = try? single.decode(Double.self) {
            self = .double(d)
        } else if let s = try? single.decode(String.self) {
            self = .string(s)
        } else if let a = try? single.decode([FlexibleJSONValue].self) {
            self = .array(a)
        } else if let o = try? single.decode([String: FlexibleJSONValue].self) {
            self = .object(o)
        } else {
            self = .null
        }
    }

    var compactDescription: String {
        switch self {
        case let .string(s): return s
        case let .int(i): return "\(i)"
        case let .double(d): return String(format: "%.2f", d)
        case let .bool(b): return b ? "true" : "false"
        case let .array(a): return "[\(a.map(\.compactDescription).joined(separator: ", "))]"
        case let .object(o):
            let pairs = o.keys.sorted().map { "\($0): \(o[$0]?.compactDescription ?? "null")" }
            return pairs.joined(separator: ", ")
        case .null: return "null"
        }
    }

    var intValue: Int? {
        switch self {
        case let .int(i): return Int(i)
        case let .double(d): return Int(d)
        default: return nil
        }
    }

    var boolValue: Bool? {
        if case let .bool(b) = self { return b }
        return nil
    }

    var stringValue: String? {
        switch self {
        case let .string(s): return s
        case let .int(i): return "\(i)"
        case let .double(d): return "\(d)"
        default: return nil
        }
    }

    subscript(key: String) -> FlexibleJSONValue? {
        if case let .object(dict) = self { return dict[key] }
        return nil
    }
}

struct ControlStatusResponse: Decodable, Sendable {
    let callCID: String
    let nodes: [ControlNodeInfo]
    let qualityOverride: String?
    let sessions: [ControlSessionInfo]
    let pendingPermissions: [PendingPermissionInfo]

    enum CodingKeys: String, CodingKey {
        case callCID = "call_cid"
        case nodes
        case qualityOverride = "quality_override"
        case sessions
        case pendingPermissions = "pending_permissions"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        callCID = try c.decodeIfPresent(String.self, forKey: .callCID) ?? "default:showcase"
        nodes = try c.decodeIfPresent([ControlNodeInfo].self, forKey: .nodes) ?? []
        qualityOverride = try c.decodeIfPresent(String.self, forKey: .qualityOverride)
        sessions = try c.decodeIfPresent([ControlSessionInfo].self, forKey: .sessions) ?? []
        pendingPermissions = try c.decodeIfPresent([PendingPermissionInfo].self, forKey: .pendingPermissions) ?? []
    }
}

struct ControlNodeInfo: Decodable, Sendable, Identifiable, Equatable {
    let name: String
    let url: String?
    let wsURL: String?

    var id: String { name }

    enum CodingKeys: String, CodingKey {
        case name, id, url, addr
        case listenAddr = "listen_addr"
        case quicAddr = "quic_addr"
        case tcpAddr = "tcp_addr"
        case wsURL = "ws_url"
        case wssURL = "wss_url"
    }

    init(name: String, url: String?, wsURL: String? = nil) {
        self.name = name
        self.url = url
        self.wsURL = wsURL
    }

    init(from decoder: Decoder) throws {
        if let single = try? decoder.singleValueContainer(), let s = try? single.decode(String.self) {
            self.name = s
            self.url = nil
            self.wsURL = nil
            return
        }
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let n = (try? c.decodeIfPresent(String.self, forKey: .name))
            ?? (try? c.decodeIfPresent(String.self, forKey: .id))
            ?? "sfu"
        var resolvedURL: String?
        for key in [CodingKeys.url, .addr, .listenAddr, .quicAddr, .tcpAddr] {
            if let candidate = try? c.decodeIfPresent(String.self, forKey: key), !candidate.isEmpty {
                resolvedURL = candidate
                break
            }
        }
        var resolvedWS: String?
        for key in [CodingKeys.wssURL, .wsURL] {
            if let candidate = try? c.decodeIfPresent(String.self, forKey: key), !candidate.isEmpty {
                resolvedWS = candidate
                break
            }
        }
        self.name = n
        self.url = resolvedURL
        self.wsURL = resolvedWS
    }
}

struct ControlSessionInfo: Decodable, Sendable, Identifiable, Equatable {
    let sessionID: String
    let participantID: UInt32
    let userID: String
    let name: String
    let roles: [String]
    let node: String
    let transport: String
    let generation: UInt32
    let backstage: Bool
    let muted: Bool
    let pinned: Bool
    let canPublishAudio: Bool
    let audioLevel: UInt8
    let isSpeaking: Bool
    let connQuality: UInt8
    let publishedTracksCount: Int
    let lastQST1: FlexibleJSONValue?

    var id: String { sessionID }

    enum CodingKeys: String, CodingKey {
        case sessionID = "session_id"
        case participantID = "participant_id"
        case userID = "user_id"
        case name, roles, node, transport, generation, backstage, muted, pinned
        case canPublishAudio = "can_publish_audio"
        case audioLevel = "audio_level"
        case isSpeaking = "is_speaking"
        case connQuality = "conn_quality"
        case publishedTracks = "published_tracks"
        case lastQST1 = "last_qst1"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        sessionID = try c.decodeIfPresent(String.self, forKey: .sessionID) ?? ""
        participantID = try c.decodeIfPresent(UInt32.self, forKey: .participantID) ?? 0
        userID = try c.decodeIfPresent(String.self, forKey: .userID) ?? ""
        name = try c.decodeIfPresent(String.self, forKey: .name) ?? ""
        roles = try c.decodeIfPresent([String].self, forKey: .roles) ?? []
        node = try c.decodeIfPresent(String.self, forKey: .node) ?? ""
        transport = try c.decodeIfPresent(String.self, forKey: .transport) ?? ""
        generation = try c.decodeIfPresent(UInt32.self, forKey: .generation) ?? 0
        backstage = try c.decodeIfPresent(Bool.self, forKey: .backstage) ?? false
        muted = try c.decodeIfPresent(Bool.self, forKey: .muted) ?? false
        pinned = try c.decodeIfPresent(Bool.self, forKey: .pinned) ?? false
        canPublishAudio = try c.decodeIfPresent(Bool.self, forKey: .canPublishAudio) ?? true
        audioLevel = try c.decodeIfPresent(UInt8.self, forKey: .audioLevel) ?? 0
        isSpeaking = try c.decodeIfPresent(Bool.self, forKey: .isSpeaking) ?? false
        connQuality = try c.decodeIfPresent(UInt8.self, forKey: .connQuality) ?? 3
        if let rawTracks = try c.decodeIfPresent(FlexibleJSONValue.self, forKey: .publishedTracks) {
            switch rawTracks {
            case let .int(count): publishedTracksCount = Int(count)
            case let .array(arr): publishedTracksCount = arr.count
            default: publishedTracksCount = 0
            }
        } else {
            publishedTracksCount = 0
        }
        lastQST1 = try c.decodeIfPresent(FlexibleJSONValue.self, forKey: .lastQST1)
    }
}

struct PendingPermissionInfo: Decodable, Sendable, Identifiable, Equatable {
    let sessionID: String
    let participantID: UInt32
    let userID: String
    let name: String
    let reason: String
    let requestedAt: String

    var id: String { sessionID }

    enum CodingKeys: String, CodingKey {
        case sessionID = "session_id"
        case participantID = "participant_id"
        case userID = "user_id"
        case name, reason
        case requestedAt = "requested_at"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        sessionID = try c.decodeIfPresent(String.self, forKey: .sessionID) ?? ""
        participantID = try c.decodeIfPresent(UInt32.self, forKey: .participantID) ?? 0
        userID = try c.decodeIfPresent(String.self, forKey: .userID) ?? ""
        name = try c.decodeIfPresent(String.self, forKey: .name) ?? ""
        reason = try c.decodeIfPresent(String.self, forKey: .reason) ?? ""
        if let raw = try c.decodeIfPresent(FlexibleJSONValue.self, forKey: .requestedAt) {
            requestedAt = raw.stringValue ?? ""
        } else {
            requestedAt = ""
        }
    }
}

// MARK: - QST1 & Timeline Display Models

struct LocalQST1Display: Sendable, Equatable {
    var seq: UInt64 = 0
    var lastIsFinal: Bool = false
    var tracks: [RxStats] = []
    var health: AudioHealth = .init()
    var lastSentAt: Date?
}

struct SFUQST1Display: Sendable, Equatable {
    let seq: Int?
    let isFinal: Bool?
    let maxGlitchMs: Int?
    let uplinkDrops: Int?
    let trackCount: Int?
    let rawSummary: String

    init?(from value: FlexibleJSONValue?) {
        guard let value, value != .null else { return nil }
        seq = value["seq"]?.intValue
        isFinal = value["is_final"]?.boolValue ?? value["final"]?.boolValue
        maxGlitchMs = value["max_glitch_ms"]?.intValue
            ?? value["health"]?["max_glitch_ms"]?.intValue
        uplinkDrops = value["uplink_drops"]?.intValue
            ?? value["health"]?["uplink_drops"]?.intValue
        if case let .array(arr) = value["tracks"] {
            trackCount = arr.count
        } else {
            trackCount = nil
        }
        rawSummary = value.compactDescription
    }
}

enum TimelineCategory: String, Sendable {
    case state
    case signal
    case custom
    case control
    case live
    case error

    var label: String {
        rawValue.uppercased()
    }

    var tint: Color {
        switch self {
        case .state: return .blue
        case .signal: return .indigo
        case .custom: return .purple
        case .control: return .teal
        case .live: return .green
        case .error: return .red
        }
    }
}

struct TimelineEntry: Identifiable, Sendable, Equatable {
    let id = UUID()
    let timestamp: Date
    let category: TimelineCategory
    let title: String
    let detail: String
}

// MARK: - Helpers

extension ConnectionState {
    var displayName: String {
        switch self {
        case .idle: return "Idle"
        case .connecting: return "Connecting"
        case .attached: return "Attached"
        case .handover: return "Handover"
        case .reconnecting: return "Reconnecting"
        case .closed: return "Closed"
        }
    }

    var tint: Color {
        switch self {
        case .idle: return .secondary
        case .connecting: return .orange
        case .attached: return .green
        case .handover: return .purple
        case .reconnecting: return .yellow
        case .closed: return .red
        }
    }
}

extension TransportKind {
    var displayLabel: String {
        switch self {
        case .quic: return "QUIC"
        case .tcp: return "TCP"
        case .ws: return "WSS"
        }
    }
}
