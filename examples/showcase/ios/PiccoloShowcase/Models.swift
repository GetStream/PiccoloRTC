import Foundation
import PiccoloRTC
import SwiftUI

let snakeDecoder: JSONDecoder = {
    let d = JSONDecoder()
    d.keyDecodingStrategy = .convertFromSnakeCase
    return d
}()

enum TransportChoice: String, CaseIterable, Identifiable, Sendable {
    case auto, quic, tcp, wss
    var id: String { rawValue }
    static var supportsQUIC: Bool {
        if #available(iOS 16.0, *) { return true }
        return false
    }
    var isSupported: Bool { self != .quic || Self.supportsQUIC }
    var label: String { self == .auto ? "Auto" : rawValue.uppercased() }
    var sdkMode: TransportMode {
        switch self {
        case .auto: .auto
        case .quic: .quic
        case .tcp: .tcp
        case .wss: .ws
        }
    }
    static var joinChoices: [TransportChoice] {
        supportsQUIC ? allCases : [.auto, .tcp, .wss]
    }
    static var migrationChoices: [TransportChoice] {
        supportsQUIC ? [.quic, .tcp, .wss] : [.tcp, .wss]
    }
}

enum QualityLevel: String, CaseIterable, Identifiable, Sendable {
    case auto = "", excellent, good, fair, poor
    var id: String { rawValue }
    var label: String { self == .auto ? "Auto" : (self == .excellent ? "Exc" : rawValue.capitalized) }
}

struct ControlQST1: Decodable, Sendable, Equatable {
    var seq: UInt64?
    var rttMs: Double?
    var maxGlitchMs: UInt32?
    var uplinkDrops: UInt32?
}

struct ControlContinuity: Decodable, Sendable, Equatable {
    var prewarmsCompleted: UInt64 = 0
    var migrationsCompleted: UInt64 = 0
    var uplinkDupsDeduped: UInt64 = 0
}

struct ControlNode: Decodable, Sendable, Identifiable, Equatable {
    var id: String
    var addr: String?
    var wssUrl: String?
    var sessionCount: Int?
}

struct ControlSession: Decodable, Sendable, Identifiable, Equatable {
    var sessionId: String
    var participantId: UInt32?
    var userId: String?
    var name: String?
    var node: String?
    var transport: String?
    var generation: UInt32?
    var backstage: Bool?
    var muted: Bool?
    var pinned: Bool?
    var canPublishAudio: Bool?
    var audioLevel: UInt8?
    var isSpeaking: Bool?
    var connQuality: UInt8?
    var rxBytes: UInt64?
    var txBytes: UInt64?
    var rxPackets: UInt64?
    var txPackets: UInt64?
    var uplinkJitterMs: Double?
    var lastQst1: ControlQST1?
    var id: String { sessionId }
}

struct PendingPerm: Decodable, Sendable, Identifiable, Equatable {
    var sessionId: String
    var reason: String?
    var id: String { sessionId }
}

struct ControlStatus: Decodable, Sendable {
    var callCid: String?
    var nodes: [ControlNode]?
    var qualityOverride: String?
    var sessions: [ControlSession]?
    var pendingPermissions: [PendingPerm]?
    var continuity: ControlContinuity?
}

struct CallTelemetryPart: Decodable, Sendable, Equatable {
    var participantId: UInt32
    var connQuality: UInt8
    var isSpeaking: Bool
    var audioLevel: UInt8
}

struct CallTelemetry: Decodable, Sendable {
    var seq: UInt32
    var dominantSpeakerId: UInt32
    var participants: [CallTelemetryPart]
}

struct CallParticipant: Identifiable, Sendable, Equatable {
    let pid: UInt32
    let sessionId: String
    let name: String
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
    let hasPendingPerm: Bool
    var id: String { sessionId.isEmpty ? "pid-\(pid)" : sessionId }
}

struct ChatMsg: Identifiable, Sendable, Equatable {
    enum Kind: Sendable, Equatable { case selfUser, aria, peer }
    let id = UUID()
    let author: String
    let text: String
    let kind: Kind
}

struct LogEntry: Identifiable, Sendable, Equatable {
    let id = UUID()
    let timestamp: String
    let tag: String
    let text: String
    let tint: Color
}

extension ConnectionState {
    var label: String {
        switch self {
        case .idle: "Idle"
        case .connecting: "Connecting"
        case .attached: "Attached"
        case .handover: "Handover"
        case .reconnecting: "Reconnecting"
        case .closed: "Closed"
        }
    }
    var tint: Color {
        switch self {
        case .idle: .secondary
        case .connecting: .orange
        case .attached: .green
        case .handover: .purple
        case .reconnecting: .yellow
        case .closed: .red
        }
    }
}

extension TransportKind {
    var displayLabel: String { self == .ws ? "WSS" : rawValue.uppercased() }
}
