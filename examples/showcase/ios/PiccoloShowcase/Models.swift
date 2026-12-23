import Foundation
import PiccoloRTC
import SwiftUI

enum TransportChoice: String, CaseIterable, Identifiable, Sendable {
    case auto, quic, tcp, wss
    var id: String { rawValue }
    var label: String { self == .auto ? "Auto" : rawValue.uppercased() }
    var sdkMode: TransportMode {
        switch self {
        case .auto: return .auto
        case .quic: return .quic
        case .tcp: return .tcp
        case .wss: return .ws
        }
    }
    static let migrationChoices: [TransportChoice] = [.quic, .tcp, .wss]
}

enum QualityLevel: String, CaseIterable, Identifiable, Sendable {
    case auto = ""
    case excellent, good, fair, poor
    var id: String { rawValue }
    var label: String {
        switch self {
        case .auto: return "Auto"
        case .excellent: return "Exc"
        case .good: return "Good"
        case .fair: return "Fair"
        case .poor: return "Poor"
        }
    }
}

struct ControlQST1: Decodable, Sendable, Equatable {
    let seq: UInt64
    let isFinal: Bool
    let rttMs: Double
    let maxGlitchMs: UInt32
    let uplinkDrops: UInt32

    enum CodingKeys: String, CodingKey {
        case seq
        case isFinal = "final"
        case rttMs = "rtt_ms"
        case maxGlitchMs = "max_glitch_ms"
        case uplinkDrops = "uplink_drops"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        seq = try c.decodeIfPresent(UInt64.self, forKey: .seq) ?? 0
        isFinal = try c.decodeIfPresent(Bool.self, forKey: .isFinal) ?? false
        rttMs = try c.decodeIfPresent(Double.self, forKey: .rttMs) ?? 0
        maxGlitchMs = try c.decodeIfPresent(UInt32.self, forKey: .maxGlitchMs) ?? 0
        uplinkDrops = try c.decodeIfPresent(UInt32.self, forKey: .uplinkDrops) ?? 0
    }
}

struct ControlContinuity: Decodable, Sendable, Equatable {
    let prewarmsCompleted: UInt64
    let migrationsCompleted: UInt64
    let uplinkDupsDeduped: UInt64

    enum CodingKeys: String, CodingKey {
        case prewarmsCompleted = "prewarms_completed"
        case migrationsCompleted = "migrations_completed"
        case uplinkDupsDeduped = "uplink_dups_deduped"
    }

    init(prewarmsCompleted: UInt64 = 0, migrationsCompleted: UInt64 = 0, uplinkDupsDeduped: UInt64 = 0) {
        self.prewarmsCompleted = prewarmsCompleted
        self.migrationsCompleted = migrationsCompleted
        self.uplinkDupsDeduped = uplinkDupsDeduped
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        prewarmsCompleted = try c.decodeIfPresent(UInt64.self, forKey: .prewarmsCompleted) ?? 0
        migrationsCompleted = try c.decodeIfPresent(UInt64.self, forKey: .migrationsCompleted) ?? 0
        uplinkDupsDeduped = try c.decodeIfPresent(UInt64.self, forKey: .uplinkDupsDeduped) ?? 0
    }
}

struct ControlNodeInfo: Decodable, Sendable, Identifiable, Equatable {
    let id: String
    let addr: String
    let wssURL: String
    let sessionCount: Int
    let replicatedTracks: Int

    enum CodingKeys: String, CodingKey {
        case id, addr
        case wssURL = "wss_url"
        case sessionCount = "session_count"
        case replicatedTracks = "replicated_tracks"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decodeIfPresent(String.self, forKey: .id) ?? "sfu"
        addr = try c.decodeIfPresent(String.self, forKey: .addr) ?? ""
        wssURL = try c.decodeIfPresent(String.self, forKey: .wssURL) ?? ""
        sessionCount = try c.decodeIfPresent(Int.self, forKey: .sessionCount) ?? 0
        replicatedTracks = try c.decodeIfPresent(Int.self, forKey: .replicatedTracks) ?? 0
    }
}

struct ControlPublishedTrack: Decodable, Sendable, Equatable {
    let trackID: UInt32
    enum CodingKeys: String, CodingKey { case trackID = "track_id" }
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
    let publishedTracks: [ControlPublishedTrack]
    let lastQST1: ControlQST1?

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
        canPublishAudio = try c.decodeIfPresent(Bool.self, forKey: .canPublishAudio) ?? false
        audioLevel = try c.decodeIfPresent(UInt8.self, forKey: .audioLevel) ?? 0
        isSpeaking = try c.decodeIfPresent(Bool.self, forKey: .isSpeaking) ?? false
        connQuality = try c.decodeIfPresent(UInt8.self, forKey: .connQuality) ?? 3
        publishedTracks = try c.decodeIfPresent([ControlPublishedTrack].self, forKey: .publishedTracks) ?? []
        lastQST1 = try c.decodeIfPresent(ControlQST1.self, forKey: .lastQST1)
    }
}

struct PendingPermissionInfo: Decodable, Sendable, Identifiable, Equatable {
    let sessionID: String
    let participantID: UInt32
    let userID: String
    let name: String
    let reason: String
    var id: String { sessionID }

    enum CodingKeys: String, CodingKey {
        case sessionID = "session_id"
        case participantID = "participant_id"
        case userID = "user_id"
        case name, reason
    }
}

struct ControlStatusResponse: Decodable, Sendable {
    let callCID: String
    let nodes: [ControlNodeInfo]
    let qualityOverride: String
    let sessions: [ControlSessionInfo]
    let pendingPermissions: [PendingPermissionInfo]
    let continuity: ControlContinuity

    enum CodingKeys: String, CodingKey {
        case callCID = "call_cid"
        case nodes
        case qualityOverride = "quality_override"
        case sessions
        case pendingPermissions = "pending_permissions"
        case continuity
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        callCID = try c.decodeIfPresent(String.self, forKey: .callCID) ?? "default:piccolo-showcase"
        nodes = try c.decodeIfPresent([ControlNodeInfo].self, forKey: .nodes) ?? []
        qualityOverride = try c.decodeIfPresent(String.self, forKey: .qualityOverride) ?? ""
        sessions = try c.decodeIfPresent([ControlSessionInfo].self, forKey: .sessions) ?? []
        pendingPermissions = try c.decodeIfPresent([PendingPermissionInfo].self, forKey: .pendingPermissions) ?? []
        continuity = try c.decodeIfPresent(ControlContinuity.self, forKey: .continuity) ?? ControlContinuity()
    }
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
}

struct CallParticipant: Identifiable, Sendable, Equatable {
    let participantID: UInt32
    let sessionID: String
    let userID: String
    let displayName: String
    let node: String
    let transport: String
    let generation: UInt32
    let rttMs: Double?
    let backstage: Bool
    let isMuted: Bool
    let isPinned: Bool
    let isSelf: Bool
    let isAria: Bool
    let isSpeaking: Bool
    let audioLevel: UInt8
    let connQuality: UInt8
    let hasPendingPermission: Bool
    var id: String { sessionID.isEmpty ? "pid-\(participantID)" : sessionID }
}

struct ChatMessage: Identifiable, Sendable, Equatable {
    enum Kind: Sendable, Equatable { case selfUser, aria, peer }
    let id = UUID()
    let author: String
    let text: String
    let kind: Kind
}

enum LogCategory: String, Sendable {
    case state, signal, event, control, error
    var tint: Color {
        switch self {
        case .state: return .blue
        case .signal: return .indigo
        case .event: return .purple
        case .control: return .teal
        case .error: return .red
        }
    }
}

struct TimelineEntry: Identifiable, Sendable, Equatable {
    let id = UUID()
    let timestamp = Date()
    let category: LogCategory
    let title: String
    let detail: String
}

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
    var displayLabel: String { self == .ws ? "WSS" : rawValue.uppercased() }
}
