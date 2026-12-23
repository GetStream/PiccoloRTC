import AVFoundation
import Foundation
import Observation
import PiccoloRTC
import Security
import SwiftUI

@Observable
@MainActor
final class ShowcaseViewModel {
    var controlURL = "http://127.0.0.1:14545"
    var displayName = "iOS Showcase"
    var transportMode: TransportChoice = .auto
    var migrateVia: TransportChoice = .quic

    var fsmState: ConnectionState = .idle
    var activeNode = "—"
    var activeTransport: TransportKind?
    var generation: UInt32 = 0
    var selfSessionId = ""
    var selfPid: UInt32 = 0
    var callCid = "default:piccolo-showcase"
    var isJoining = false
    var errorBanner: String?

    var participantsById: [UInt32: Participant] = [:]
    var pinnedIds: Set<UInt32> = []
    var liveTelemetry: [UInt32: CallTelemetryPart] = [:]
    var controlReachable = false
    var nodes: [ControlNode] = []
    var sessions: [ControlSession] = []
    var pendingPerms: [PendingPerm] = []
    var continuity = ControlContinuity()
    var quality: QualityLevel = .auto

    var canPublishAudio = false
    var micPending = false
    var isMicMuted = false
    var isAudioRunning = false
    var playedMs: UInt32 = 0
    var underruns: UInt32 = 0

    var chat: [ChatMsg] = []
    var chatDraft = ""
    var lastReaction: String?
    var largeEvStatus: String?
    var logs: [LogEntry] = []

    private var client: PiccoloClient?
    private var audio: AudioEngine?
    private var watcher: NetworkWatcher?
    private var eventTask: Task<Void, Never>?
    private var statsTask: Task<Void, Never>?
    private var pollTask: Task<Void, Never>?
    private var qst1Seq: UInt64 = 0
    private var localSSRC: UInt32 = 0
    private var published = false
    private var subbedSids: [String] = []
    private let trackId: UInt32 = 1

    var isActive: Bool { [.connecting, .attached, .handover, .reconnecting].contains(fsmState) }
    var selfPending: Bool { micPending || (!selfSessionId.isEmpty && pendingPerms.contains { $0.sessionId == selfSessionId }) }
    var sfuRttMs: Double? { sessions.first { $0.sessionId == selfSessionId }?.lastQst1?.rttMs }
    var statusPill: String {
        guard isActive else { return fsmState.label }
        return generation > 0 ? "\(activeNode) · \((activeTransport?.displayLabel ?? transportMode.label)) · g\(generation)" : fsmState.label
    }

    var participants: [CallParticipant] {
        let ctrlMap = Dictionary(uniqueKeysWithValues: sessions.map { ($0.sessionId, $0) })
        let pendSet = Set(pendingPerms.map(\.sessionId))
        let rows: [CallParticipant] = !participantsById.isEmpty ? participantsById.values.map { raw in
            let c = ctrlMap[raw.sessionID], t = liveTelemetry[raw.participantID]
            let isSelf = raw.participantID == selfPid || (!selfSessionId.isEmpty && raw.sessionID == selfSessionId)
            return CallParticipant(
                pid: raw.participantID, sessionId: raw.sessionID,
                name: raw.metadata?.name.nonEmpty ?? c?.name?.nonEmpty ?? raw.userID.nonEmpty ?? "#\(raw.participantID)",
                node: c?.node ?? "—", transport: (c?.transport ?? "—").uppercased(),
                generation: c?.generation ?? 0, rttMs: c?.lastQst1?.rttMs,
                backstage: raw.backstage,
                isMuted: raw.tracks.first { $0.trackType == .audio }?.muted ?? c?.muted ?? (isSelf && isMicMuted),
                isPinned: pinnedIds.contains(raw.participantID) || (c?.pinned ?? false),
                isSelf: isSelf, isAria: raw.userID == "aria",
                isSpeaking: t?.isSpeaking ?? c?.isSpeaking ?? false,
                hasPendingPerm: pendSet.contains(raw.sessionID)
            )
        } : sessions.map { c in
            CallParticipant(
                pid: c.participantId ?? 0, sessionId: c.sessionId,
                name: c.name?.nonEmpty ?? c.userId?.nonEmpty ?? c.sessionId,
                node: c.node?.nonEmpty ?? "—", transport: (c.transport ?? "—").uppercased(),
                generation: c.generation ?? 0, rttMs: c.lastQst1?.rttMs,
                backstage: c.backstage ?? false, isMuted: c.muted ?? false, isPinned: c.pinned ?? false,
                isSelf: !selfSessionId.isEmpty && c.sessionId == selfSessionId,
                isAria: c.userId == "aria", isSpeaking: c.isSpeaking ?? false,
                hasPendingPerm: pendSet.contains(c.sessionId)
            )
        }
        return rows.sorted { ($0.isPinned ? 0 : 1, $0.isSelf ? 0 : 1, $0.pid) < ($1.isPinned ? 0 : 1, $1.isSelf ? 0 : 1, $1.pid) }
    }

    func startPolling() {
        guard pollTask == nil else { return }
        pollTask = Task { [weak self] in
            while !Task.isCancelled {
                guard let self else { break }
                await self.refreshStatus()
                try? await Task.sleep(for: .milliseconds(1500))
            }
        }
    }

    func stopPolling() { pollTask?.cancel(); pollTask = nil }

    func refreshStatus() async {
        guard let url = endpoint("/status"),
              let (data, resp) = try? await URLSession.shared.data(from: url),
              let http = resp as? HTTPURLResponse, (200...299).contains(http.statusCode),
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
        if let mine = sessions.first(where: { $0.sessionId == selfSessionId }), let n = mine.node?.nonEmpty {
            activeNode = n
        }
    }

    func joinCall() async {
        guard !isJoining else { return }
        isJoining = true; errorBanner = nil
        defer { isJoining = false }
        if client != nil { await teardown(finalStats: false) }

        guard let caURL = endpoint("/ca.der"),
              let (caData, resp) = try? await URLSession.shared.data(from: caURL),
              (resp as? HTTPURLResponse)?.statusCode == 200,
              let cert = SecCertificateCreateWithData(nil, caData as CFData) else {
            errorBanner = "Cannot fetch CA cert from \(controlURL)/ca.der"
            return log("ERR", errorBanner!, .red)
        }
        await refreshStatus()
        let first = nodes.first { $0.id == "sfu-a" } ?? nodes.first
        let target = (transportMode == .wss ? first?.wssUrl : first?.addr)?.nonEmpty ?? first?.wssUrl ?? "127.0.0.1:14543"
        let name = displayName.trimmingCharacters(in: .whitespacesAndNewlines).nonEmpty ?? "iOS Showcase"
        let token = (try? JSONSerialization.data(withJSONObject: ["user_id": "ios-user", "name": name])) ?? Data()
        let eng = AudioEngine(); eng.setDTX(true); eng.setMuted(true)
        let opts = ClientOptions(transportMode: transportMode.sdkMode, includeMetadata: true, e2ee: false,
                                 allowCrossHostMigrate: true, codecs: [.opus], requireMediaCapable: false, pinnedAnchor: cert)
        let cbs = ClientCallbacks(onInboundRTP: { eng.enqueueInboundRTP($0) }, tokenProvider: { _, done in done(token) })
        do {
            let cli = try PiccoloClient(options: opts, callbacks: cbs)
            let w = NetworkWatcher(client: cli, observeForeground: true); w.start()
            client = cli; audio = eng; watcher = w; localSSRC = .random(in: 1...UInt32.max)
            published = false; canPublishAudio = false; micPending = false; isMicMuted = false
            subbedSids = []; qst1Seq = 0; playedMs = 0; underruns = 0
            activeNode = inferNode(target)
            log("JOIN", "\(target) (\(transportMode.label))", .teal)
            eventTask = Task { [weak self] in
                for await ev in cli.events { guard let self else { break }; await self.handle(ev) }
            }
            try await cli.join(url: target, callCID: callCid, token: token)
            startStats()
        } catch {
            errorBanner = "Join failed: \(error.localizedDescription)"
            log("ERR", errorBanner!, .red)
            await teardown(finalStats: false)
        }
    }

    func leaveCall() async { await teardown(finalStats: true); await refreshStatus() }
    func networkSwitch() { client?.networkChanged(); log("NET", "networkChanged()", .teal) }

    private func teardown(finalStats: Bool) async {
        statsTask?.cancel(); statsTask = nil
        if finalStats, let client, let audio {
            qst1Seq &+= 1
            let (t, h) = audio.qst1Snapshot()
            _ = client.sendStats(seq: qst1Seq, isFinal: true, tracks: t, health: h)
        }
        audio?.stop(); audio = nil; isAudioRunning = false
        watcher?.stop(); watcher = nil
        eventTask?.cancel(); eventTask = nil
        if let client { await client.leave() }
        client = nil; fsmState = .idle; activeTransport = nil; activeNode = "—"; generation = 0
        selfSessionId = ""; selfPid = 0; participantsById = [:]; pinnedIds = []; liveTelemetry = [:]
        canPublishAudio = false; micPending = false; isMicMuted = false; published = false; subbedSids = []
    }

    private func handle(_ ev: CallEvent) async {
        switch ev {
        case let .stateChanged(from, to):
            fsmState = to
            log("STATE", "\(from.label) → \(to.label)", .blue)
            if to == .attached { syncCaps() }
        case let .attached(info):
            fsmState = .attached; selfSessionId = info.sessionID; selfPid = info.selfParticipantID
            generation = info.generation; activeTransport = info.transport; activeNode = inferNode(info.url)
            syncCaps()
            log("ATTACH", "\(activeNode) · \(info.transport.displayLabel) · g\(info.generation)", .indigo)
            await startAudioAndPublish()
            await refreshStatus()
        case let .callState(s):
            participantsById = Dictionary(uniqueKeysWithValues: s.participants.map { ($0.participantID, $0) })
            pinnedIds = Set(s.pins)
            liveTelemetry = liveTelemetry.filter { participantsById[$0.key] != nil }
            await syncSubs()
        case let .grantsChanged(g):
            let prev = canPublishAudio; canPublishAudio = g.canPublishAudio
            if !g.canPublishAudio {
                published = false; isMicMuted = true; audio?.setMuted(true)
            } else if !prev {
                micPending = false; isMicMuted = false; audio?.setMuted(false)
                log("GRANT", "Mic granted", .green)
                Task { [weak self] in await self?.startAudioAndPublish() }
            }
        case let .remoteMuted(rm):
            if rm.trackID == trackId || rm.trackID == 0 {
                isMicMuted = true; audio?.setMuted(true)
                if rm.reason == 1 { published = false }
                log("MUTE", "Remote mute (reason=\(rm.reason))", .orange)
            }
        case let .customEvent(name, data):
            handleCustom(name, data)
        case let .closed(code, reason):
            errorBanner = code == .leave ? nil : "Closed: \(reason)"
            log("CLOSE", reason, .red)
            await teardown(finalStats: false); fsmState = .closed; await refreshStatus()
        case let .error(code, msg):
            errorBanner = "\(code): \(msg)"; log("ERR", errorBanner!, .red)
        }
    }

    private func handleCustom(_ name: String, _ data: Data) {
        if name == "call.telemetry", let t = try? snakeDecoder.decode(CallTelemetry.self, from: data) {
            liveTelemetry = Dictionary(uniqueKeysWithValues: t.participants.map { ($0.participantId, $0) })
            return
        }
        if name == "chat.message" || name == "aria.reply" {
            let obj = (try? JSONSerialization.jsonObject(with: data) as? [String: Any]) ?? [:]
            let text = (obj["text"] as? String) ?? String(data: data, encoding: .utf8) ?? ""
            let isAria = name == "aria.reply"
            let author = isAria ? "Aria" : ((obj["from"] as? String)?.nonEmpty ?? "Peer")
            addChat(ChatMsg(author: author, text: text, kind: isAria ? .aria : .peer))
            return log("CHAT", "\(author): \(text)", .purple)
        }
        if name == "reaction.burst" || name == "aria.reaction" {
            let obj = (try? JSONSerialization.jsonObject(with: data) as? [String: Any]) ?? [:]
            let emoji = (obj["emoji"] as? String) ?? "✨"
            let who = name == "aria.reaction" ? "Aria" : (obj["from"] as? String)
            lastReaction = who.map { "\($0) \(emoji)" } ?? emoji
            return log("REACT", lastReaction!, .purple)
        }
        if name.hasPrefix("permission.") {
            if name == "permission.denied" { micPending = false }
            Task { [weak self] in await self?.refreshStatus() }
            return log("PERM", name, .blue)
        }
        if data.count > 4096 { largeEvStatus = "rx \(data.count / 1024) KiB" }
        log("EVENT", "\(name) (\(data.count)B)", .purple)
    }

    private func startAudioAndPublish() async {
        guard let client, let audio else { return }
        if !isAudioRunning {
            #if os(iOS)
            let ok = await AVAudioApplication.requestRecordPermission()
            guard self.client === client, self.audio === audio else { return }
            if ok {
                do {
                    try audio.start(ssrc: localSSRC, payloadType: 96) { _ = client.sendRTP($0) }
                    audio.setMuted(isMicMuted || !canPublishAudio); isAudioRunning = true
                } catch { errorBanner = "Audio: \(error.localizedDescription)" }
            } else { errorBanner = "Mic permission denied" }
            #endif
        }
        guard canPublishAudio, !published else { return }
        let spec = TrackSpec(trackID: trackId, trackType: .audio, muted: isMicMuted, paused: false,
                             codec: .opus, payloadType: 96, clockRate: 48_000, channels: 1, dtx: true, ssrc: localSSRC)
        if (try? await client.publish(tracks: [spec])) != nil { published = true }
    }

    private func syncSubs() async {
        guard let client, fsmState == .attached else { return }
        let remote = participantsById.values.filter { $0.participantID != selfPid && !$0.sessionID.isEmpty }.map(\.sessionID).sorted()
        guard remote != subbedSids else { return }
        subbedSids = remote
        try? await client.subscribe(subscriptions: remote.map { Subscription(target: .session(id: $0, trackType: .audio)) })
    }

    func toggleMic() async {
        guard let client, isActive else { return }
        if !canPublishAudio {
            if selfPending { return await decidePerm(selfSessionId, approve: true) }
            micPending = true
            let data = (try? JSONSerialization.data(withJSONObject: ["reason": "Mic request from \(displayName)"])) ?? Data()
            do { try await client.sendEvent(name: "permission.request", data: data); await refreshStatus() }
            catch { micPending = false; errorBanner = error.localizedDescription }
            return
        }
        isMicMuted.toggle(); audio?.setMuted(isMicMuted)
        if published { try? await client.setMuted(trackID: trackId, muted: isMicMuted) }
    }

    func sendChat() async {
        let text = chatDraft.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !text.isEmpty, let client, isActive else { return }
        let from = displayName.trimmingCharacters(in: .whitespacesAndNewlines).nonEmpty ?? "iOS Showcase"
        chatDraft = ""; addChat(ChatMsg(author: "\(from) (You)", text: text, kind: .selfUser))
        guard let data = try? JSONSerialization.data(withJSONObject: ["text": text, "from": from]) else { return }
        do { try await client.sendEvent(name: "chat.message", data: data) }
        catch { errorBanner = "Chat failed: \(error.localizedDescription)" }
    }

    func sendReaction(_ emoji: String) {
        guard let client, isActive else { return }
        let from = displayName.trimmingCharacters(in: .whitespacesAndNewlines).nonEmpty ?? "iOS Showcase"
        guard let data = try? JSONSerialization.data(withJSONObject: ["emoji": emoji, "from": from]) else { return }
        _ = client.sendUnreliableEvent(name: "reaction.burst", data: data)
        lastReaction = "\(from) \(emoji)"
    }

    func sendLarge48KiB() async {
        guard let client, isActive else { return }
        var bytes = Data(count: 48 * 1024)
        bytes.withUnsafeMutableBytes { raw in
            for i in 0..<raw.count { raw[i] = UInt8((i * 31 + 7) & 0xff) }
        }
        let t0 = Date(); largeEvStatus = "sending…"
        do {
            try await client.sendEvent(name: "large.from-ios", data: bytes)
            largeEvStatus = "48 KiB · \(max(1, Int(Date().timeIntervalSince(t0) * 1000)))ms"
        } catch { largeEvStatus = "failed"; errorBanner = error.localizedDescription }
    }

    func migrate(to node: String) async {
        guard !selfSessionId.isEmpty else { return }
        let tr = migrateVia == .auto ? "quic" : migrateVia.rawValue
        await post("/migrate", ["session_id": selfSessionId, "target": node, "transport": tr], "Migrate → \(node)")
    }
    func drain(_ node: String) async { await post("/drain", ["node": node, "transport": "auto"], "Drain \(node)") }
    func moderate(_ sid: String, _ action: String) async { await post("/moderate", ["session_id": sid, "action": action], action) }
    func decidePerm(_ sid: String, approve: Bool) async { await post("/permission", ["session_id": sid, "action": approve ? "approve" : "deny"], approve ? "Approve" : "Deny") }
    func setQuality(_ q: QualityLevel) async { quality = q; await post("/quality", ["level": q.rawValue], "Quality \(q.label)") }

    private func post(_ path: String, _ body: [String: String], _ label: String) async {
        guard let url = endpoint(path) else { return }
        var req = URLRequest(url: url); req.httpMethod = "POST"
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.httpBody = try? JSONSerialization.data(withJSONObject: body)
        do {
            let (d, r) = try await URLSession.shared.data(for: req)
            guard let h = r as? HTTPURLResponse, (200...299).contains(h.statusCode) else {
                throw URLError(.badServerResponse, userInfo: [NSLocalizedDescriptionKey: String(data: d, encoding: .utf8) ?? "error"])
            }
            errorBanner = nil; log("CTRL", label, .teal); await refreshStatus()
        } catch { errorBanner = "\(path): \(error.localizedDescription)"; log("ERR", errorBanner!, .red) }
    }

    private func startStats() {
        statsTask?.cancel()
        statsTask = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(for: .seconds(1))
                guard !Task.isCancelled, let self, self.fsmState == .attached,
                      let client = self.client, let audio = self.audio else { continue }
                self.syncCaps(); self.qst1Seq &+= 1
                let (t, h) = audio.qst1Snapshot()
                _ = client.sendStats(seq: self.qst1Seq, isFinal: false, tracks: t, health: h)
                self.playedMs = t.reduce(0) { max($0, $1.playedMs) }
                self.underruns = t.reduce(0) { $0 &+ $1.underruns }
            }
        }
    }

    private func syncCaps() {
        guard let client else { return }
        if let tr = client.capabilities.transport { activeTransport = tr }
        generation = client.generation
    }

    private func inferNode(_ url: String) -> String {
        let strip = { (s: String) in s.replacingOccurrences(of: "wss://", with: "").replacingOccurrences(of: "/signal/v2", with: "") }
        let target = strip(url)
        return nodes.first { strip($0.addr ?? "") == target || strip($0.wssUrl ?? "") == target }?.id ?? target
    }

    private func endpoint(_ path: String) -> URL? { URL(string: controlURL + path) }
    private func addChat(_ m: ChatMsg) { chat.append(m); if chat.count > 40 { chat.removeFirst(chat.count - 40) } }
    private func log(_ tag: String, _ text: String, _ tint: Color) {
        logs.insert(LogEntry(tag: tag, text: text, tint: tint), at: 0)
        if logs.count > 60 { logs.removeLast(logs.count - 60) }
    }
}

private extension String { var nonEmpty: String? { isEmpty ? nil : self } }
