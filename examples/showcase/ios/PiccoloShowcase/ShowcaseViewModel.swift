import Foundation
import PiccoloRTC
import Security
import SwiftUI

@MainActor
final class ShowcaseViewModel: ObservableObject {
    /// Mac running the showcase; set via the `SHOWCASE_HOST` build setting for physical devices.
    private static let host = (Bundle.main.object(forInfoDictionaryKey: "ShowcaseHost") as? String)?.nonEmpty ?? "127.0.0.1"
    @Published var controlURL = "http://\(ShowcaseViewModel.host):14545"
    @Published var displayName = "iOS Showcase"
    @Published var callCid = "default:piccolo-showcase"
    @Published var listenOnly = false
    @Published var transportMode: TransportChoice = .auto
    @Published var callState: PiccoloCallState?
    @Published var activeNode = "—"
    @Published var isJoining = false
    @Published var errorBanner: String?
    @Published var pinnedIds: Set<UInt32> = []
    @Published var liveTelemetry: [UInt32: CallTelemetryPart] = [:]
    @Published var controlReachable = false
    @Published var nodes: [ControlNode] = []
    @Published var sessions: [ControlSession] = []
    @Published var pendingPerms: [PendingPerm] = []
    @Published var continuity = ControlContinuity()
    @Published var quality: QualityLevel = .auto
    @Published var micPending = false
    @Published var isSpeakerOn = true
    @Published var chat: [ChatMsg] = []
    @Published var chatDraft = ""
    @Published var lastReaction: String?
    @Published var largeEvStatus: String?
    @Published var logs: [LogEntry] = []

    @Published var rttMs: Double?
    @Published var jitterMs: Double?
    @Published var rxKbps: Double = 0
    @Published var txKbps: Double = 0

    private var call: PiccoloCall?
    private var stateTask: Task<Void, Never>?
    private var eventTask: Task<Void, Never>?
    private var pollTask: Task<Void, Never>?
    private var pingTask: Task<Void, Never>?
    private var pingSeq: UInt64 = 0
    private var pendingPings: [UInt64: Date] = [:]
    private var disconnectStartedAt: Date?
    private var prevRxBytes: UInt64?
    private var prevTxBytes: UInt64?
    private var prevSampleAt: Date?
    private static let handledEvents: Set<String> = [
        "call.telemetry", "aria.reply", "chat.message", "aria.reaction", "reaction.burst",
        "permission.requested", "permission.granted", "permission.denied",
        "metrics.ping", "metrics.pong",
    ]
    private static let logFormatter: DateFormatter = {
        let f = DateFormatter()
        f.dateFormat = "HH:mm:ss.SSS"
        return f
    }()

    var fsmState: ConnectionState { callState?.connection ?? .idle }
    var activeTransport: TransportKind? { callState?.transport }
    var generation: UInt32 { callState?.generation ?? 0 }
    var selfSessionId: String { callState?.sessionID ?? "" }
    var selfPid: UInt32 { callState?.selfParticipantID ?? 0 }
    var canPublishAudio: Bool { callState?.audio.canPublish ?? false }
    var isMicMuted: Bool { callState?.audio.isMuted ?? false }
    var playedMs: UInt32 { callState?.stats.playedMs ?? 0 }
    var underruns: UInt32 { callState?.stats.underruns ?? 0 }
    var rxLevel: Float { callState?.audio.levels.rx ?? 0 }
    var txLevel: Float { callState?.audio.levels.tx ?? 0 }
    var isActive: Bool { [.connecting, .attached, .handover, .reconnecting].contains(fsmState) }
    var selfPending: Bool { micPending || (!selfSessionId.isEmpty && pendingPerms.contains { $0.sessionId == selfSessionId }) }
    var sfuRttMs: Double? { sessions.first { $0.sessionId == selfSessionId }?.lastQst1?.rttMs }
    var displayRttMs: Double? { rttMs ?? sfuRttMs }
    var statusPill: String {
        guard isActive else { return fsmState.label }
        if fsmState == .reconnecting || fsmState == .handover {
            return "\(fsmState.label.uppercased()) · g\(generation)"
        }
        return generation > 0 ? "\(activeNode) · \(activeTransport?.displayLabel ?? transportMode.label) · g\(generation)" : fsmState.label
    }

    var participants: [CallParticipant] {
        let ctrl = Dictionary(uniqueKeysWithValues: sessions.map { ($0.sessionId, $0) })
        let pend = Set(pendingPerms.map(\.sessionId))
        let sdk = callState?.participants ?? []

        func row(
            _ pid: UInt32,
            _ sid: String,
            _ uid: String,
            _ name: String?,
            _ back: Bool,
            _ muted: Bool?,
            _ pinned: Bool,
            _ c: ControlSession?
        ) -> CallParticipant {
            let isSelf = (pid > 0 && pid == selfPid) || (!selfSessionId.isEmpty && sid == selfSessionId)
            return CallParticipant(
                pid: pid,
                sessionId: sid,
                name: name?.nonEmpty ?? c?.name?.nonEmpty ?? uid.nonEmpty ?? (!sdk.isEmpty ? "#\(pid)" : sid),
                node: c?.node?.nonEmpty ?? "—",
                transport: (c?.transport ?? "—").uppercased(),
                generation: c?.generation ?? 0,
                rttMs: c?.lastQst1?.rttMs,
                backstage: back,
                isMuted: muted ?? c?.muted ?? (isSelf && isMicMuted),
                isModeratorMuted: c?.moderatorMuted ?? false,
                isPinned: pinned || (c?.pinned ?? false),
                isSelf: isSelf,
                isAria: uid == "aria",
                isConnected: isSelf ? fsmState == .attached || fsmState == .handover : c?.connected ?? true,
                isSpeaking: (pid > 0 ? liveTelemetry[pid]?.isSpeaking : nil) ?? c?.isSpeaking ?? false,
                hasPendingPerm: pend.contains(sid)
            )
        }

        let rows = !sdk.isEmpty
            ? sdk.map {
                row(
                    $0.participantID,
                    $0.sessionID,
                    $0.userID,
                    $0.metadata?.name,
                    $0.backstage,
                    $0.tracks.first { $0.trackType == .audio }?.muted,
                    pinnedIds.contains($0.participantID),
                    ctrl[$0.sessionID]
                )
            }
            : sessions.map {
                row(
                    $0.participantId ?? 0,
                    $0.sessionId,
                    $0.userId ?? "",
                    $0.name,
                    $0.backstage ?? false,
                    $0.muted,
                    false,
                    $0
                )
            }
        // The SFU keeps lost sessions resumable for a while; to everyone else they are gone.
        return rows.filter { $0.isSelf || $0.isConnected }.sorted { ($0.isPinned ? 0 : 1, $0.isSelf ? 0 : 1, $0.pid) < ($1.isPinned ? 0 : 1, $1.isSelf ? 0 : 1, $1.pid) }
    }

    var onlineCount: Int { isActive ? participants.filter(\.isConnected).count : sessions.filter { $0.connected ?? true }.count }

    /// Swiping the app away gives us a moment to leave; without it the SFU waits for the link to time out.
    func leaveBeforeTermination() {
        guard let call else { return }
        var done = false
        Task {
            await call.leave()
            done = true
        }
        let deadline = Date().addingTimeInterval(1)
        while !done, Date() < deadline {
            RunLoop.main.run(mode: .default, before: Date().addingTimeInterval(0.02))
        }
        RunLoop.main.run(until: Date().addingTimeInterval(0.2)) // let the close reach the network
    }

    func startPolling() {
        guard pollTask == nil else { return }
        pollTask = Task { [weak self] in
            while !Task.isCancelled, let self {
                await self.refreshStatus()
                try? await Task.sleep(nanoseconds: 1_500_000_000)
            }
        }
    }

    func stopPolling() {
        pollTask?.cancel()
        pollTask = nil
    }

    func refreshStatus() async {
        guard let url = endpoint("/status"),
              let (data, resp) = try? await URLSession.shared.data(from: url),
              let http = resp as? HTTPURLResponse,
              (200...299).contains(http.statusCode),
              let st = try? snakeDecoder.decode(ControlStatus.self, from: data) else {
            controlReachable = false
            return
        }
        controlReachable = true
        callCid = st.callCid?.nonEmpty ?? callCid
        nodes = st.nodes ?? []
        sessions = st.sessions ?? []
        pendingPerms = st.pendingPermissions ?? []
        continuity = st.continuity ?? ControlContinuity()
        quality = QualityLevel(rawValue: (st.qualityOverride ?? "").lowercased()) ?? .auto
        if let selfSess = sessions.first(where: { $0.sessionId == selfSessionId }) {
            if let n = selfSess.node?.nonEmpty {
                activeNode = n
            }
            jitterMs = selfSess.uplinkJitterMs
            let now = Date()
            if let rx = selfSess.rxBytes, let tx = selfSess.txBytes {
                if let prevAt = prevSampleAt, let pRx = prevRxBytes, let pTx = prevTxBytes {
                    let dtMs = max(1, now.timeIntervalSince(prevAt) * 1000)
                    let dRx = rx >= pRx ? rx - pRx : 0
                    let dTx = tx >= pTx ? tx - pTx : 0
                    rxKbps = Double(dRx * 8) / dtMs
                    txKbps = Double(dTx * 8) / dtMs
                }
                prevRxBytes = rx
                prevTxBytes = tx
                prevSampleAt = now
            }
        }
    }

    func joinCall() async {
        guard !isJoining else { return }
        isJoining = true
        errorBanner = nil
        defer { isJoining = false }
        if call != nil {
            await teardown()
        }
        guard let caURL = endpoint("/ca.der"),
              let (caData, resp) = try? await URLSession.shared.data(from: caURL),
              (resp as? HTTPURLResponse)?.statusCode == 200,
              let cert = SecCertificateCreateWithData(nil, caData as CFData) else {
            errorBanner = "Cannot fetch CA cert from \(controlURL)/ca.der"
            return log("ERR", errorBanner!, .red)
        }
        await refreshStatus()
        let first = nodes.first { $0.id == "sfu-a" } ?? nodes.first
        let target = (transportMode == .wss ? first?.wssUrl : first?.addr)?.nonEmpty ?? first?.wssUrl ?? "\(Self.host):14543"
        let name = displayName.trimmingCharacters(in: .whitespacesAndNewlines).nonEmpty ?? "iOS Showcase"
        var identity: [String: PiccoloJSON] = ["user_id": "ios-user", "name": .string(name)]
        if listenOnly {
            identity["roles"] = ["listener"]
        }
        do {
            let c = try PiccoloCall(config: .init(
                options: ClientOptions(
                    transportMode: transportMode.sdkMode,
                    includeMetadata: true,
                    e2ee: false,
                    allowCrossHostMigrate: true,
                    codecs: [.opus],
                    requireMediaCapable: false,
                    pinnedAnchor: cert
                ),
                auth: .json(identity),
                audio: .init(dtx: true, startMuted: false, startOutputMuted: !isSpeakerOn),
                autoSubscribe: .all,
                statsInterval: 1.0,
                watchNetwork: true,
                url: target,
                callCID: callCid
            ))
            call = c
            callState = c.state
            micPending = false
            activeNode = inferNode(target)
            log("JOIN", "\(target) (\(transportMode.label))", .teal)
            bindCall(c)
            try await c.join()
        } catch {
            errorBanner = "Join failed: \(error.localizedDescription)"
            log("ERR", errorBanner!, .red)
            await teardown()
        }
    }

    private func bindCall(_ c: PiccoloCall) {
        stateTask?.cancel()
        stateTask = Task { [weak self] in
            for await s in c.states {
                guard !Task.isCancelled, let self, self.call === c else { break }
                let prev = self.callState
                self.callState = s
                if let prev, prev.connection != s.connection {
                    if s.connection == .reconnecting || s.connection == .handover {
                        if self.disconnectStartedAt == nil { self.disconnectStartedAt = Date() }
                    }
                    self.log("STATE", "\(prev.connection.label) → \(s.connection.label)", .blue)
                }
                if s.audio.canPublish, !(prev?.audio.canPublish ?? false) {
                    self.micPending = false
                    self.log("GRANT", "Mic granted", .green)
                }
            }
        }
        c.onEvent("metrics.pong", as: PingEvent.self, decoder: snakeDecoder) { [weak self] m in
            self?.dispatch(c) { vm in
                guard let sentAt = vm.pendingPings.removeValue(forKey: m.seq) else { return }
                vm.rttMs = max(0.1, Date().timeIntervalSince(sentAt) * 1000)
            }
        }
        c.onEvent("call.telemetry", as: CallTelemetry.self, decoder: snakeDecoder) { [weak self] t in
            self?.dispatch(c) {
                $0.liveTelemetry = Dictionary(uniqueKeysWithValues: t.participants.map { ($0.participantId, $0) })
            }
        }
        for (ev, aria) in [("aria.reply", true), ("chat.message", false)] {
            c.onEvent(ev, as: TextEvent.self, decoder: snakeDecoder) { [weak self] m in
                self?.dispatch(c) { vm in
                    let author = aria ? "Aria" : (m.from?.nonEmpty ?? "Peer")
                    vm.addChat(ChatMsg(author: author, text: m.text ?? "", kind: aria ? .aria : .peer))
                    vm.log("CHAT", "\(author): \(m.text ?? "")", .purple)
                }
            }
        }
        for (ev, aria) in [("aria.reaction", true), ("reaction.burst", false)] {
            c.onEvent(ev, as: ReactionEvent.self, decoder: snakeDecoder) { [weak self] m in
                self?.dispatch(c) { vm in
                    let emoji = m.emoji ?? "✨"
                    let who = aria ? "Aria" : m.from
                    vm.lastReaction = who.map { "\($0) \(emoji)" } ?? emoji
                    vm.log("REACT", vm.lastReaction!, .purple)
                }
            }
        }
        for ev in ["permission.requested", "permission.granted", "permission.denied"] {
            c.onEvent(ev) { [weak self] _ in
                self?.dispatch(c) { vm in
                    if ev == "permission.denied" {
                        vm.micPending = false
                    }
                    vm.log("PERM", ev, .blue)
                    Task { await vm.refreshStatus() }
                }
            }
        }
        eventTask = Task { [weak self] in
            for await ev in c.events {
                guard let self, self.call === c else { break }
                switch ev {
                case let .attached(info):
                    self.activeNode = self.inferNode(info.url)
                    if let started = self.disconnectStartedAt {
                        let ms = Int(Date().timeIntervalSince(started) * 1000)
                        self.disconnectStartedAt = nil
                        self.log("RECONN", "\(ms)ms → \(self.activeNode) · \(info.transport.displayLabel) · g\(info.generation)", .green)
                    } else {
                        self.log("ATTACH", "\(self.activeNode) · \(info.transport.displayLabel) · g\(info.generation)", .indigo)
                    }
                    self.startPingLoop(for: c)
                    await self.refreshStatus()
                case let .callState(s):
                    let alive = Set(s.participants.map(\.participantID))
                    self.pinnedIds = Set(s.pins)
                    self.liveTelemetry = self.liveTelemetry.filter { alive.contains($0.key) }
                case let .grantsChanged(g):
                    self.log("GRANT", "audio=\(g.canPublishAudio)", .green)
                case let .remoteMuted(m):
                    self.log("MUTE", "track=\(m.trackID) reason=\(m.reason)", .orange)
                    await c.audio.setMuted(true) // publish it, so lifting the mute doesn't show us as live
                case let .customEvent(name, data) where data.count > 4096 || !Self.handledEvents.contains(name):
                    if data.count > 4096 {
                        self.largeEvStatus = "rx \(data.count / 1024) KiB"
                    }
                    self.log("EVENT", "\(name) (\(data.count)B)", .purple)
                case let .error(code, msg):
                    self.errorBanner = "\(code): \(msg)"
                    self.log("ERR", self.errorBanner!, .red)
                case let .closed(code, reason):
                    self.errorBanner = code == .leave ? nil : "Closed: \(reason)"
                    self.log("CLOSE", reason, .red)
                    await self.teardown()
                    await self.refreshStatus()
                default:
                    break
                }
            }
        }
    }

    private nonisolated func dispatch(_ c: PiccoloCall, _ body: @escaping @MainActor @Sendable (ShowcaseViewModel) -> Void) {
        Task { @MainActor [weak self] in
            guard let self, self.call === c else { return }
            body(self)
        }
    }

    func leaveCall() async {
        await teardown()
        await refreshStatus()
    }

    func networkSwitch() {
        call?.networkChanged()
        log("NET", "networkChanged()", .teal)
    }

    func dropLink() async {
        guard !selfSessionId.isEmpty else { return }
        log("DROP", "cutting transport for \(selfSessionId)", .orange)
        await post("/drop", ["session_id": selfSessionId], "Drop \(selfSessionId)")
    }

    func toggleSpeaker() {
        isSpeakerOn.toggle()
        call?.audio.setOutputMuted(!isSpeakerOn)
    }

    private func startPingLoop(for c: PiccoloCall) {
        pingTask?.cancel()
        pingTask = Task { [weak self] in
            while !Task.isCancelled, let self, self.call === c {
                if c.state.connection == .attached {
                    self.pingSeq &+= 1
                    let seq = self.pingSeq
                    self.pendingPings[seq] = Date()
                    if self.pendingPings.count > 16, let oldest = self.pendingPings.keys.min() {
                        self.pendingPings.removeValue(forKey: oldest)
                    }
                    _ = try? c.sendUnreliable("metrics.ping", json: ["seq": seq])
                }
                try? await Task.sleep(nanoseconds: 1_000_000_000)
            }
        }
    }

    private func teardown() async {
        pingTask?.cancel()
        pingTask = nil
        stateTask?.cancel()
        stateTask = nil
        eventTask?.cancel()
        eventTask = nil
        if let call {
            await call.leave()
        }
        call = nil
        callState = nil
        activeNode = "—"
        pinnedIds = []
        liveTelemetry = [:]
        micPending = false
        rttMs = nil
        jitterMs = nil
        rxKbps = 0
        txKbps = 0
        pendingPings = [:]
        disconnectStartedAt = nil
        prevRxBytes = nil
        prevTxBytes = nil
        prevSampleAt = nil
    }

    func toggleMic() async {
        guard let call, isActive else { return }
        if !canPublishAudio {
            if selfPending { return }
            micPending = true
            do {
                try await call.send("permission.request", json: ["reason": "Mic request from \(displayName)"])
                await refreshStatus()
            } catch {
                micPending = false
                errorBanner = error.localizedDescription
            }
            return
        }
        await call.audio.setMuted(!isMicMuted)
    }

    func sendChat() async {
        let text = chatDraft.trimmingCharacters(in: .whitespacesAndNewlines)
        let from = displayName.trimmingCharacters(in: .whitespacesAndNewlines).nonEmpty ?? "iOS Showcase"
        guard !text.isEmpty, let call, isActive else { return }
        chatDraft = ""
        addChat(ChatMsg(author: "\(from) (You)", text: text, kind: .selfUser))
        do {
            try await call.send("chat.message", json: ["text": text, "from": from])
        } catch {
            errorBanner = "Chat failed: \(error.localizedDescription)"
        }
    }

    func sendReaction(_ emoji: String) {
        guard let call, isActive else { return }
        let from = displayName.trimmingCharacters(in: .whitespacesAndNewlines).nonEmpty ?? "iOS Showcase"
        _ = try? call.sendUnreliable("reaction.burst", json: ["emoji": emoji, "from": from])
        lastReaction = "\(from) \(emoji)"
    }

    func sendLarge48KiB() async {
        guard let call, isActive else { return }
        var bytes = Data(count: 48 * 1024)
        bytes.withUnsafeMutableBytes { raw in
            for i in 0..<raw.count {
                raw[i] = UInt8((i * 31 + 7) & 0xff)
            }
        }
        let t0 = Date()
        largeEvStatus = "sending…"
        do {
            try await call.send("large.from-ios", data: bytes)
            largeEvStatus = "48 KiB · \(max(1, Int(Date().timeIntervalSince(t0) * 1000)))ms"
        } catch {
            largeEvStatus = "failed"
            errorBanner = error.localizedDescription
        }
    }

    func migrate(to node: String) async {
        if !selfSessionId.isEmpty { await migrate(sessionId: selfSessionId, to: node) }
    }

    func migrate(sessionId: String, to node: String) async {
        await post("/migrate", ["session_id": sessionId, "target": node, "transport": "auto"], "Migrate → \(node)")
    }

    func drain(_ node: String) async {
        await post("/drain", ["node": node, "transport": "auto"], "Drain \(node)")
    }

    func moderate(_ sid: String, _ action: String) async {
        await post("/moderate", ["session_id": sid, "action": action], action)
    }

    func decidePerm(_ sid: String, approve: Bool) async {
        await post("/permission", ["session_id": sid, "action": approve ? "approve" : "deny"], approve ? "Approve" : "Deny")
    }

    func setQuality(_ q: QualityLevel) async {
        quality = q
        await post("/quality", ["level": q.rawValue], "Quality \(q.label)")
    }

    private func post(_ path: String, _ body: [String: String], _ label: String) async {
        guard let url = endpoint(path) else { return }
        var req = URLRequest(url: url)
        req.httpMethod = "POST"
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.httpBody = try? JSONSerialization.data(withJSONObject: body)
        do {
            let (d, r) = try await URLSession.shared.data(for: req)
            guard let h = r as? HTTPURLResponse, (200...299).contains(h.statusCode) else {
                throw URLError(.badServerResponse, userInfo: [NSLocalizedDescriptionKey: String(data: d, encoding: .utf8) ?? "error"])
            }
            errorBanner = nil
            log("CTRL", label, .teal)
            await refreshStatus()
        } catch {
            errorBanner = "\(path): \(error.localizedDescription)"
            log("ERR", errorBanner!, .red)
        }
    }

    private func inferNode(_ url: String) -> String {
        let strip = { (s: String) in
            s.replacingOccurrences(of: "wss://", with: "").replacingOccurrences(of: "/signal/v2", with: "")
        }
        let target = strip(url)
        return nodes.first { strip($0.addr ?? "") == target || strip($0.wssUrl ?? "") == target }?.id ?? target
    }

    private func endpoint(_ path: String) -> URL? {
        URL(string: controlURL + path)
    }

    private func addChat(_ m: ChatMsg) {
        chat.append(m)
        if chat.count > 40 {
            chat.removeFirst(chat.count - 40)
        }
    }

    private func log(_ tag: String, _ text: String, _ tint: Color) {
        let ts = Self.logFormatter.string(from: Date())
        logs.insert(LogEntry(timestamp: ts, tag: tag, text: text, tint: tint), at: 0)
        if logs.count > 100 {
            logs.removeLast(logs.count - 100)
        }
    }
}

private struct PingEvent: Decodable, Sendable {
    var seq: UInt64
}

private struct TextEvent: Decodable, Sendable {
    var text: String?
    var from: String?
}

private struct ReactionEvent: Decodable, Sendable {
    var emoji: String?
    var from: String?
}

private extension String {
    var nonEmpty: String? { isEmpty ? nil : self }
}
