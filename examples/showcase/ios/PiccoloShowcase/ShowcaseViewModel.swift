import AVFoundation
import Foundation
import Observation
import PiccoloRTC
import Security

@Observable
@MainActor
final class ShowcaseViewModel {
    // Configuration
    var controlBaseURL: String = "http://127.0.0.1:14545"
    var displayName: String = "iOS Showcase"
    var selectedTransportMode: TransportChoice = .auto
    var migrationTransport: TransportChoice = .quic

    // Connection state
    var fsmState: ConnectionState = .idle
    var activeNode: String = "—"
    var activeTransport: TransportKind?
    var activeURL: String = ""
    var generation: UInt32 = 0
    var selfSessionID: String = ""
    var selfParticipantID: UInt32 = 0
    var callCID: String = "default:piccolo-showcase"
    var isJoining: Bool = false
    var errorBanner: String?

    // Participants & control state
    var participantsByID: [UInt32: Participant] = [:]
    var pinnedParticipantIDs: Set<UInt32> = []
    var liveByParticipantID: [UInt32: CallTelemetryParticipant] = [:]
    var controlReachable: Bool = false
    var controlNodes: [ControlNodeInfo] = []
    var controlSessions: [ControlSessionInfo] = []
    var pendingPermissions: [PendingPermissionInfo] = []
    var continuity = ControlContinuity()
    var qualityOverride: QualityLevel = .auto

    // Audio & grants
    var canPublishAudio: Bool = false
    var micPending: Bool = false
    var isMicMuted: Bool = false
    var isAudioRunning: Bool = false
    var localPlayedMs: UInt32 = 0
    var localUnderruns: UInt32 = 0
    var sfuRTTMs: Double?

    // Chat, reactions, large event & log
    var chatMessages: [ChatMessage] = []
    var chatDraft: String = ""
    var lastReaction: String?
    var largeEventStatus: String?
    var timeline: [TimelineEntry] = []

    // Private runtime
    private var client: PiccoloClient?
    private var audio: AudioEngine?
    private var networkWatcher: NetworkWatcher?
    private var eventTask: Task<Void, Never>?
    private var statsTask: Task<Void, Never>?
    private var statusPollTask: Task<Void, Never>?
    private var qst1Seq: UInt64 = 0
    private var localAudioSSRC: UInt32 = 0
    private var hasPublishedAudioTrack = false
    private var subscribedSessionIDs: [String] = []
    private let localAudioTrackID: UInt32 = 1
    private let maxTimeline = 80

    var isCallActive: Bool {
        fsmState == .connecting || fsmState == .attached || fsmState == .handover || fsmState == .reconnecting
    }

    var isSelfPermissionPending: Bool {
        micPending || (!selfSessionID.isEmpty && pendingPermissions.contains(where: { $0.sessionID == selfSessionID }))
    }

    var statusSummary: String {
        guard isCallActive else { return fsmState.displayName }
        let tr = activeTransport?.displayLabel ?? selectedTransportMode.label
        return generation > 0 ? "\(activeNode) · \(tr) · g\(generation)" : fsmState.displayName
    }

    var participants: [CallParticipant] {
        let ctrlBySID = Dictionary(uniqueKeysWithValues: controlSessions.map { ($0.sessionID, $0) })
        let pendingSIDs = Set(pendingPermissions.map(\.sessionID))

        let list: [CallParticipant]
        if !participantsByID.isEmpty {
            list = participantsByID.values.map { raw in
                let ctrl = ctrlBySID[raw.sessionID]
                let live = liveByParticipantID[raw.participantID]
                let isSelf = raw.participantID == selfParticipantID || (!selfSessionID.isEmpty && raw.sessionID == selfSessionID)
                let name = raw.metadata?.name.nilIfEmpty ?? ctrl?.name.nilIfEmpty ?? raw.userID.nilIfEmpty ?? "#\(raw.participantID)"
                let audioTrack = raw.tracks.first(where: { $0.trackType == .audio })
                return CallParticipant(
                    participantID: raw.participantID,
                    sessionID: raw.sessionID,
                    userID: raw.userID,
                    displayName: name,
                    node: ctrl?.node ?? "—",
                    transport: ctrl?.transport.uppercased() ?? "—",
                    generation: ctrl?.generation ?? 0,
                    rttMs: ctrl?.lastQST1?.rttMs,
                    backstage: raw.backstage,
                    isMuted: audioTrack?.muted ?? ctrl?.muted ?? (isSelf ? isMicMuted : false),
                    isPinned: pinnedParticipantIDs.contains(raw.participantID) || (ctrl?.pinned ?? false),
                    isSelf: isSelf,
                    isAria: raw.userID == "aria",
                    isSpeaking: live?.isSpeaking ?? ctrl?.isSpeaking ?? false,
                    audioLevel: live?.audioLevel ?? ctrl?.audioLevel ?? 0,
                    connQuality: live?.connQuality ?? ctrl?.connQuality ?? 3,
                    hasPendingPermission: pendingSIDs.contains(raw.sessionID)
                )
            }
        } else {
            list = controlSessions.map { ctrl in
                CallParticipant(
                    participantID: ctrl.participantID,
                    sessionID: ctrl.sessionID,
                    userID: ctrl.userID,
                    displayName: ctrl.name.nilIfEmpty ?? ctrl.userID.nilIfEmpty ?? ctrl.sessionID,
                    node: ctrl.node.nilIfEmpty ?? "—",
                    transport: ctrl.transport.uppercased(),
                    generation: ctrl.generation,
                    rttMs: ctrl.lastQST1?.rttMs,
                    backstage: ctrl.backstage,
                    isMuted: ctrl.muted,
                    isPinned: ctrl.pinned,
                    isSelf: !selfSessionID.isEmpty && ctrl.sessionID == selfSessionID,
                    isAria: ctrl.userID == "aria",
                    isSpeaking: ctrl.isSpeaking,
                    audioLevel: ctrl.audioLevel,
                    connQuality: ctrl.connQuality,
                    hasPendingPermission: pendingSIDs.contains(ctrl.sessionID)
                )
            }
        }

        return list.sorted { lhs, rhs in
            if lhs.isPinned != rhs.isPinned { return lhs.isPinned }
            if lhs.isSelf != rhs.isSelf { return lhs.isSelf }
            return lhs.participantID < rhs.participantID
        }
    }

    // MARK: - Polling

    func startStatusPolling() {
        guard statusPollTask == nil else { return }
        statusPollTask = Task { [weak self] in
            while !Task.isCancelled {
                guard let self else { break }
                await self.refreshStatus()
                try? await Task.sleep(for: .milliseconds(1500))
            }
        }
    }

    func stopStatusPolling() {
        statusPollTask?.cancel()
        statusPollTask = nil
    }

    func refreshStatus() async {
        guard let url = endpoint("/status") else { controlReachable = false; return }
        do {
            let (data, resp) = try await URLSession.shared.data(from: url)
            guard let http = resp as? HTTPURLResponse, (200...299).contains(http.statusCode) else {
                controlReachable = false
                return
            }
            let st = try JSONDecoder().decode(ControlStatusResponse.self, from: data)
            controlReachable = true
            callCID = st.callCID
            controlNodes = st.nodes
            controlSessions = st.sessions
            pendingPermissions = st.pendingPermissions
            continuity = st.continuity
            qualityOverride = QualityLevel(rawValue: st.qualityOverride.lowercased()) ?? .auto

            if !selfSessionID.isEmpty, let mine = st.sessions.first(where: { $0.sessionID == selfSessionID }) {
                if !mine.node.isEmpty { activeNode = mine.node }
                sfuRTTMs = mine.lastQST1?.rttMs
            } else if !activeURL.isEmpty {
                activeNode = inferNodeName(from: activeURL)
            }
        } catch {
            controlReachable = false
        }
    }

    // MARK: - Join / Leave

    func joinCall() async {
        guard !isJoining else { return }
        isJoining = true
        errorBanner = nil
        defer { isJoining = false }

        if client != nil { await teardown(sendFinalStats: false) }

        guard let caURL = endpoint("/ca.der") else {
            errorBanner = "Invalid control URL."
            return
        }
        let pinnedCert: SecCertificate
        do {
            let (caData, resp) = try await URLSession.shared.data(from: caURL)
            guard let http = resp as? HTTPURLResponse, (200...299).contains(http.statusCode),
                  let cert = SecCertificateCreateWithData(nil, caData as CFData) else {
                throw URLError(.badServerResponse)
            }
            pinnedCert = cert
        } catch {
            errorBanner = "Failed to fetch CA cert from \(caURL.absoluteString)"
            log(.error, "CA fetch failed", error.localizedDescription)
            return
        }

        await refreshStatus()
        let targetURL = resolveSignalingURL()
        let cid = callCID.isEmpty ? "default:piccolo-showcase" : callCID
        let token = makeDevJWT(displayName: displayName)

        let audioEngine = AudioEngine()
        audioEngine.setDTX(true)
        audioEngine.setMuted(true)

        let options = ClientOptions(
            transportMode: selectedTransportMode.sdkMode,
            includeMetadata: true,
            e2ee: false,
            allowCrossHostMigrate: true,
            codecs: [.opus],
            requireMediaCapable: false,
            pinnedAnchor: pinnedCert
        )
        let callbacks = ClientCallbacks(
            onInboundRTP: { pkt in audioEngine.enqueueInboundRTP(pkt) },
            tokenProvider: { _, done in done(token) }
        )

        do {
            let signalClient = try PiccoloClient(options: options, callbacks: callbacks)
            let watcher = NetworkWatcher(client: signalClient, observeForeground: true)
            watcher.start()

            client = signalClient
            audio = audioEngine
            networkWatcher = watcher
            localAudioSSRC = UInt32.random(in: 1...UInt32.max)
            hasPublishedAudioTrack = false
            canPublishAudio = false
            micPending = false
            isMicMuted = false
            subscribedSessionIDs = []
            qst1Seq = 0
            localPlayedMs = 0
            localUnderruns = 0
            sfuRTTMs = nil
            activeURL = targetURL
            activeNode = inferNodeName(from: targetURL)

            log(.control, "Joining \(cid)", "\(targetURL) (\(selectedTransportMode.label))")

            eventTask = Task { [weak self] in
                for await event in signalClient.events {
                    guard let self else { break }
                    await self.handleEvent(event)
                }
            }
            try await signalClient.join(url: targetURL, callCID: cid, token: token)
            startStatsLoop()
        } catch {
            errorBanner = "Join failed: \(error.localizedDescription)"
            log(.error, "Join failed", error.localizedDescription)
            await teardown(sendFinalStats: false)
        }
    }

    func leaveCall() async {
        log(.control, "Leaving call", "")
        await teardown(sendFinalStats: true)
        await refreshStatus()
    }

    func triggerNetworkChanged() {
        client?.networkChanged()
        log(.control, "Network switch", "client.networkChanged()")
    }

    private func teardown(sendFinalStats: Bool) async {
        statsTask?.cancel(); statsTask = nil
        if sendFinalStats, let client, let audio {
            qst1Seq &+= 1
            let (tracks, health) = audio.qst1Snapshot()
            _ = client.sendStats(seq: qst1Seq, isFinal: true, tracks: tracks, health: health)
        }
        audio?.stop(); audio = nil; isAudioRunning = false
        networkWatcher?.stop(); networkWatcher = nil
        eventTask?.cancel(); eventTask = nil
        if let client { await client.leave() }
        client = nil

        fsmState = .idle
        activeTransport = nil
        activeNode = "—"
        activeURL = ""
        generation = 0
        selfSessionID = ""
        selfParticipantID = 0
        participantsByID = [:]
        pinnedParticipantIDs = []
        liveByParticipantID = [:]
        canPublishAudio = false
        micPending = false
        isMicMuted = false
        hasPublishedAudioTrack = false
        subscribedSessionIDs = []
    }

    // MARK: - Event handling

    private func handleEvent(_ event: CallEvent) async {
        switch event {
        case let .stateChanged(from, to):
            fsmState = to
            log(.state, "\(from.displayName) → \(to.displayName)", "")
            if to == .attached { syncCapabilities() }

        case let .attached(info):
            fsmState = .attached
            selfSessionID = info.sessionID
            selfParticipantID = info.selfParticipantID
            generation = info.generation
            activeURL = info.url
            activeTransport = info.transport
            activeNode = inferNodeName(from: info.url)
            syncCapabilities()
            log(.signal, "Attached g\(info.generation)", "\(activeNode) · \(info.transport.displayLabel)")
            await ensureAudioStartedAndPublished()
            await refreshStatus()

        case let .callState(state):
            participantsByID = Dictionary(uniqueKeysWithValues: state.participants.map { ($0.participantID, $0) })
            pinnedParticipantIDs = Set(state.pins)
            liveByParticipantID = liveByParticipantID.filter { participantsByID[$0.key] != nil }
            await syncSubscriptions()

        case let .grantsChanged(grants):
            let prev = canPublishAudio
            canPublishAudio = grants.canPublishAudio
            if !grants.canPublishAudio {
                hasPublishedAudioTrack = false
                isMicMuted = true
                audio?.setMuted(true)
            } else if !prev && grants.canPublishAudio {
                micPending = false
                isMicMuted = false
                audio?.setMuted(false)
                log(.signal, "Mic granted", "Publishing audio")
                Task { [weak self] in await self?.ensureAudioStartedAndPublished() }
            }

        case let .remoteMuted(mute):
            if mute.trackID == localAudioTrackID || mute.trackID == 0 {
                isMicMuted = true
                audio?.setMuted(true)
                if mute.reason == 1 { hasPublishedAudioTrack = false }
                log(.signal, "Remote muted", "track=\(mute.trackID) reason=\(mute.reason)")
            }

        case let .customEvent(name, data):
            handleCustomEvent(name: name, data: data)

        case let .closed(code, reason):
            errorBanner = code == .leave ? nil : "Closed: \(reason)"
            log(.error, "Closed", "\(reason) (\(code.rawValue))")
            await teardown(sendFinalStats: false)
            fsmState = .closed
            await refreshStatus()

        case let .error(code, message):
            errorBanner = "\(code): \(message)"
            log(.error, code, message)
        }
    }

    private func handleCustomEvent(name: String, data: Data) {
        if name == "call.telemetry", let tele = try? JSONDecoder().decode(CallTelemetryPayload.self, from: data) {
            liveByParticipantID = Dictionary(uniqueKeysWithValues: tele.participants.map { ($0.participantID, $0) })
            return
        }
        if name == "chat.message" || name == "aria.reply" {
            let obj = (try? JSONSerialization.jsonObject(with: data) as? [String: Any]) ?? [:]
            let text = (obj["text"] as? String) ?? String(data: data, encoding: .utf8) ?? ""
            let isAria = name == "aria.reply"
            let author = isAria ? "Aria" : ((obj["from"] as? String)?.nilIfEmpty ?? "Peer")
            appendChat(ChatMessage(author: author, text: text, kind: isAria ? .aria : .peer))
            log(.event, name, "\(author): \(text)")
            return
        }
        if name == "reaction.burst" || name == "aria.reaction" {
            let obj = (try? JSONSerialization.jsonObject(with: data) as? [String: Any]) ?? [:]
            let emoji = (obj["emoji"] as? String) ?? "✨"
            let from = name == "aria.reaction" ? "Aria" : (obj["from"] as? String)
            lastReaction = from.map { "\($0) \(emoji)" } ?? emoji
            log(.event, "\(name)*", emoji)
            return
        }
        if name.hasPrefix("permission.") {
            if name == "permission.denied" { micPending = false }
            log(.state, name, "")
            Task { [weak self] in await self?.refreshStatus() }
            return
        }
        if data.count > 4096 {
            largeEventStatus = "rx \(data.count / 1024) KiB"
        }
        log(.event, name, data.count > 80 ? "\(data.count) B" : (String(data: data, encoding: .utf8) ?? ""))
    }

    // MARK: - Audio & Subscriptions

    private func ensureAudioStartedAndPublished() async {
        guard let client, let audio else { return }

        if !isAudioRunning {
            #if os(iOS)
            let granted = await AVAudioApplication.requestRecordPermission()
            guard self.client === client, self.audio === audio else { return }
            if !granted {
                errorBanner = "Mic permission denied; audio engine inactive."
                log(.error, "Mic denied", "Enable Microphone in Settings")
            } else {
                do {
                    try audio.start(ssrc: localAudioSSRC, payloadType: 96) { pkt in _ = client.sendRTP(pkt) }
                    audio.setMuted(isMicMuted || !canPublishAudio)
                    isAudioRunning = true
                    log(.control, "Audio started", "48 kHz Opus playout ready")
                } catch {
                    errorBanner = "Audio start warning: \(error.localizedDescription)"
                    log(.error, "Audio start failed", error.localizedDescription)
                }
            }
            #endif
        }

        if canPublishAudio && !hasPublishedAudioTrack {
            let track = TrackSpec(
                trackID: localAudioTrackID,
                trackType: .audio,
                muted: isMicMuted,
                paused: false,
                codec: .opus,
                payloadType: 96,
                clockRate: 48_000,
                channels: 1,
                dtx: true,
                ssrc: localAudioSSRC
            )
            do {
                try await client.publish(tracks: [track])
                hasPublishedAudioTrack = true
                log(.signal, "Published audio", "ssrc=\(localAudioSSRC)")
            } catch {
                log(.error, "Publish failed", error.localizedDescription)
            }
        }
    }

    private func syncSubscriptions() async {
        guard let client, fsmState == .attached else { return }
        let remote = participantsByID.values
            .filter { $0.participantID != selfParticipantID && !$0.sessionID.isEmpty }
            .map(\.sessionID)
            .sorted()
        guard remote != subscribedSessionIDs else { return }
        subscribedSessionIDs = remote
        let subs = remote.map { Subscription(target: .session(id: $0, trackType: .audio)) }
        do {
            try await client.subscribe(subscriptions: subs)
        } catch {
            log(.error, "Subscribe failed", error.localizedDescription)
        }
    }

    func handleMicButton() async {
        guard let client, isCallActive else { return }
        if !canPublishAudio {
            if isSelfPermissionPending {
                await decidePermission(sessionID: selfSessionID, approve: true)
                return
            }
            micPending = true
            let data = (try? JSONSerialization.data(withJSONObject: ["reason": "Mic request from \(displayName)"])) ?? Data()
            do {
                try await client.sendEvent(name: "permission.request", data: data)
                log(.event, "permission.request", "Sent")
                await refreshStatus()
            } catch {
                micPending = false
                errorBanner = "Permission request failed: \(error.localizedDescription)"
            }
            return
        }
        let nextMuted = !isMicMuted
        isMicMuted = nextMuted
        audio?.setMuted(nextMuted)
        if hasPublishedAudioTrack {
            try? await client.setMuted(trackID: localAudioTrackID, muted: nextMuted)
        }
        log(.control, nextMuted ? "Mic muted" : "Mic unmuted", "")
    }

    // MARK: - Stats loop

    private func startStatsLoop() {
        statsTask?.cancel()
        statsTask = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(for: .seconds(1))
                guard !Task.isCancelled, let self, self.fsmState == .attached,
                      let client = self.client, let audio = self.audio else { continue }
                self.syncCapabilities()
                self.qst1Seq &+= 1
                let (tracks, health) = audio.qst1Snapshot()
                _ = client.sendStats(seq: self.qst1Seq, isFinal: false, tracks: tracks, health: health)
                self.localPlayedMs = tracks.reduce(0) { max($0, $1.playedMs) }
                self.localUnderruns = tracks.reduce(0) { $0 &+ $1.underruns }
            }
        }
    }

    private func syncCapabilities() {
        guard let client else { return }
        let caps = client.capabilities
        if let tr = caps.transport { activeTransport = tr }
        if !caps.url.isEmpty { activeURL = caps.url }
        generation = client.generation
    }

    // MARK: - Chat & Custom Events

    func sendChatMessage() async {
        let text = chatDraft.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !text.isEmpty, let client, isCallActive else { return }
        let author = displayName.trimmingCharacters(in: .whitespacesAndNewlines).nilIfEmpty ?? "iOS Showcase"
        chatDraft = ""
        appendChat(ChatMessage(author: "\(author) (You)", text: text, kind: .selfUser))
        guard let data = try? JSONSerialization.data(withJSONObject: ["text": text, "from": author]) else { return }
        do {
            try await client.sendEvent(name: "chat.message", data: data)
            log(.event, "chat.message", text)
        } catch {
            errorBanner = "Chat failed: \(error.localizedDescription)"
        }
    }

    func sendReactionBurst(_ emoji: String) {
        guard let client, isCallActive else { return }
        let author = displayName.trimmingCharacters(in: .whitespacesAndNewlines).nilIfEmpty ?? "iOS Showcase"
        guard let data = try? JSONSerialization.data(withJSONObject: ["emoji": emoji, "from": author]) else { return }
        let res = client.sendUnreliableEvent(name: "reaction.burst", data: data)
        lastReaction = "\(author) \(emoji)"
        log(.event, "reaction.burst*", "\(emoji) (\(res == .accepted ? "ok" : "drop"))")
    }

    func sendLargeEvent48KiB() async {
        guard let client, isCallActive else { return }
        var bytes = Data(count: 48 * 1024)
        bytes.withUnsafeMutableBytes { raw in
            for i in 0..<raw.count { raw[i] = UInt8((i * 31 + 7) & 0xff) }
        }
        largeEventStatus = "sending…"
        let t0 = Date()
        do {
            try await client.sendEvent(name: "large.from-ios", data: bytes)
            let ms = max(1, Int(Date().timeIntervalSince(t0) * 1000))
            largeEventStatus = "48 KiB · \(ms)ms"
            log(.event, "large.from-ios", "48 KiB in \(ms)ms")
        } catch {
            largeEventStatus = "failed"
            errorBanner = "Large event failed: \(error.localizedDescription)"
        }
    }

    // MARK: - Control API

    func migrateSelf(to targetNode: String) async {
        guard !selfSessionID.isEmpty else { return }
        let tr = migrationTransport == .auto ? "quic" : migrationTransport.rawValue
        await postControl("/migrate", ["session_id": selfSessionID, "target": targetNode, "transport": tr], "Migrate → \(targetNode) (\(tr.uppercased()))")
    }

    func drain(node: String) async {
        await postControl("/drain", ["node": node, "transport": "auto"], "Drain \(node)")
    }

    func moderate(sessionID: String, action: String) async {
        await postControl("/moderate", ["session_id": sessionID, "action": action], "Moderate: \(action)")
    }

    func decidePermission(sessionID: String, approve: Bool) async {
        let action = approve ? "approve" : "deny"
        await postControl("/permission", ["session_id": sessionID, "action": action], "Permission \(action)")
    }

    func setQualityOverride(_ level: QualityLevel) async {
        qualityOverride = level
        await postControl("/quality", ["level": level.rawValue], "Quality → \(level.label)")
    }

    private func postControl(_ path: String, _ body: [String: String], _ label: String) async {
        guard let url = endpoint(path) else { return }
        do {
            var req = URLRequest(url: url)
            req.httpMethod = "POST"
            req.setValue("application/json", forHTTPHeaderField: "Content-Type")
            req.httpBody = try JSONSerialization.data(withJSONObject: body)
            let (data, resp) = try await URLSession.shared.data(for: req)
            guard let http = resp as? HTTPURLResponse, (200...299).contains(http.statusCode) else {
                let msg = String(data: data, encoding: .utf8) ?? "HTTP error"
                throw URLError(.badServerResponse, userInfo: [NSLocalizedDescriptionKey: msg])
            }
            errorBanner = nil
            log(.control, label, "")
            await refreshStatus()
        } catch {
            errorBanner = "\(path) failed: \(error.localizedDescription)"
            log(.error, "\(path) failed", error.localizedDescription)
        }
    }

    // MARK: - Helpers

    func clearTimeline() { timeline.removeAll() }

    private func appendChat(_ msg: ChatMessage) {
        chatMessages.append(msg)
        if chatMessages.count > 40 { chatMessages.removeFirst(chatMessages.count - 40) }
    }

    private func log(_ category: LogCategory, _ title: String, _ detail: String) {
        timeline.insert(TimelineEntry(category: category, title: title, detail: detail), at: 0)
        if timeline.count > maxTimeline { timeline.removeLast(timeline.count - maxTimeline) }
    }

    private func endpoint(_ path: String) -> URL? {
        let base = controlBaseURL.trimmingCharacters(in: .whitespacesAndNewlines).trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        return URL(string: base + path)
    }

    private func resolveSignalingURL() -> String {
        let preferred = controlNodes.first(where: { $0.id == "sfu-a" }) ?? controlNodes.first
        if selectedTransportMode == .wss, let ws = preferred?.wssURL.nilIfEmpty { return ws }
        if let addr = preferred?.addr.nilIfEmpty { return addr }
        if let ws = preferred?.wssURL.nilIfEmpty { return ws }
        return "127.0.0.1:14543"
    }

    private func inferNodeName(from url: String) -> String {
        let clean = normalizeHost(url)
        for n in controlNodes where normalizeHost(n.addr) == clean || normalizeHost(n.wssURL) == clean {
            return n.id
        }
        return clean.isEmpty ? "—" : clean
    }

    private func normalizeHost(_ raw: String) -> String {
        let s = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if s.hasPrefix("wss://") || s.hasPrefix("ws://") { return s }
        for p in ["https://", "http://", "quic://", "tls://"] where s.lowercased().hasPrefix(p) {
            return String(s.dropFirst(p.count)).trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        }
        return s
    }

    private func makeDevJWT(displayName: String) -> Data {
        let clean = displayName.trimmingCharacters(in: .whitespacesAndNewlines).nilIfEmpty ?? "iOS Showcase"
        let header = base64URL((try? JSONSerialization.data(withJSONObject: ["alg": "HS256", "typ": "JWT"])) ?? Data())
        let payload = base64URL((try? JSONSerialization.data(withJSONObject: ["user_id": "ios-user", "name": clean, "roles": ["user"]])) ?? Data())
        return Data("\(header).\(payload).showcase-dev".utf8)
    }

    private func base64URL(_ data: Data) -> String {
        data.base64EncodedString()
            .replacingOccurrences(of: "+", with: "-")
            .replacingOccurrences(of: "/", with: "_")
            .replacingOccurrences(of: "=", with: "")
    }
}

private extension String {
    var nilIfEmpty: String? { isEmpty ? nil : self }
}
