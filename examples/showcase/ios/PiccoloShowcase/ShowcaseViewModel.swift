import AVFoundation
import Foundation
import Observation
import QuicAudioSignal
import Security

@Observable
@MainActor
final class ShowcaseViewModel {
    // MARK: - Configuration
    var controlBaseURL: String = "http://127.0.0.1:14545"
    var signalingURLOverride: String = ""
    var displayName: String = "iOS Showcase"
    var selectedTransportMode: TransportChoice = .auto
    var migrationTransport: TransportChoice = .quic

    // MARK: - Connection & Protocol State
    var fsmState: QASignalState = .idle
    var activeNode: String = "—"
    var activeTransport: QASignalTransportKind?
    var activeURL: String = ""
    var generation: UInt32 = 0
    var epoch: UInt32 = 0
    var stateVersion: UInt32 = 0
    var mediaCapable: Bool = false
    var usableDatagramSize: Int = 0
    var selfSessionID: String = ""
    var selfParticipantID: UInt32 = 0
    var callCID: String = "default:showcase"
    var isJoining: Bool = false
    var errorBanner: String?
    var infoBanner: String?

    // MARK: - Call Participants & Live State
    var participantsByID: [UInt32: SignalParticipantJSON] = [:]
    var pinnedParticipantIDs: Set<UInt32> = []
    var dominantSpeakerID: UInt32 = 0
    var liveByParticipantID: [UInt32: CallTelemetryParticipant] = [:]
    var selectedSessionID: String = ""

    // MARK: - Grants & Audio / Opus Controls
    var canPublishAudio: Bool = true
    var canPublishVideo: Bool = false
    var canScreenshare: Bool = false
    var remoteMuteReason: UInt32?
    var publishOptionsSummary: String?
    var isMicMuted: Bool = false
    var isAudioRunning: Bool = false
    var localAudioSSRC: UInt32 = 0
    var bitrateBps: Int32 = QASignalAudio.defaultBitrateBps
    var dtxEnabled: Bool = true
    var lossHintPercent: Int32 = QASignalAudio.defaultLossHintPercent

    // MARK: - Control Plane State (GET /status)
    var controlReachable: Bool = false
    var controlNodes: [ControlNodeInfo] = []
    var controlSessions: [ControlSessionInfo] = []
    var pendingPermissions: [PendingPermissionInfo] = []
    var qualityOverride: QualityLevel = .excellent

    // MARK: - QST1 & Timeline
    var localQST1 = LocalQST1Display()
    var sfuSelfQST1: SFUQST1Display?
    var chatDraft: String = ""
    var timeline: [TimelineEntry] = []

    // MARK: - Private Runtime State
    private var client: QASignalClient?
    private var audio: QASignalAudio?
    private var networkWatcher: QASignalNetworkWatcher?
    private var eventTask: Task<Void, Never>?
    private var statsTask: Task<Void, Never>?
    private var statusPollTask: Task<Void, Never>?
    private var qst1Seq: UInt64 = 0
    private var hasPublishedAudioTrack = false
    private var subscribedSessionIDs: [String] = []
    private var lastLiveTimelineLog: Date = .distantPast

    private let maxTimelineEntries = 100
    private let localAudioTrackID: UInt32 = 1

    // MARK: - Computed Properties

    var isCallActive: Bool {
        fsmState == .connecting || fsmState == .attached || fsmState == .handover || fsmState == .reconnecting
    }

    var participants: [CallParticipant] {
        let controlBySession = Dictionary(
            uniqueKeysWithValues: controlSessions.map { ($0.sessionID, $0) }
        )

        var list: [CallParticipant] = participantsByID.values.map { raw in
            let live = liveByParticipantID[raw.participantID]
            let ctrl = controlBySession[raw.sessionID]
            let audioTrack = raw.tracks?.first(where: { $0.trackType == QASignalTrackType.audio.rawValue })
            let isSelf = raw.participantID == selfParticipantID || (!selfSessionID.isEmpty && raw.sessionID == selfSessionID)
            let name: String = {
                if let mdName = raw.metadata?.name, !mdName.isEmpty { return mdName }
                if let ctrlName = ctrl?.name, !ctrlName.isEmpty { return ctrlName }
                if !raw.userID.isEmpty { return raw.userID }
                return "Participant #\(raw.participantID)"
            }()
            let roles = raw.metadata?.roles.isEmpty == false ? (raw.metadata?.roles ?? []) : (ctrl?.roles ?? [])
            let isMuted = audioTrack?.muted ?? ctrl?.muted ?? (isSelf ? isMicMuted : false)
            let isPinned = pinnedParticipantIDs.contains(raw.participantID) || (ctrl?.pinned ?? false)
            return CallParticipant(
                participantID: raw.participantID,
                sessionID: raw.sessionID,
                userID: raw.userID,
                displayName: name,
                roles: roles,
                backstage: raw.backstage,
                isMuted: isMuted,
                isPinned: isPinned,
                isSelf: isSelf,
                isDominantSpeaker: dominantSpeakerID != 0 && dominantSpeakerID == raw.participantID,
                isSpeaking: live?.isSpeaking ?? ctrl?.isSpeaking ?? false,
                audioLevel: live?.audioLevel ?? ctrl?.audioLevel ?? 0,
                connQuality: live?.connQuality ?? ctrl?.connQuality ?? 3,
                hasAudioTrack: audioTrack != nil || (ctrl?.publishedTracksCount ?? 0) > 0,
                nodeName: ctrl?.node.isEmpty == false ? ctrl?.node : nil,
                transportName: ctrl?.transport.isEmpty == false ? ctrl?.transport : nil
            )
        }

        // Before joining, show active SFU sessions (e.g. Aria) from /status so the user sees who is in the call.
        if list.isEmpty && !controlSessions.isEmpty {
            list = controlSessions.map { ctrl in
                CallParticipant(
                    participantID: ctrl.participantID,
                    sessionID: ctrl.sessionID,
                    userID: ctrl.userID,
                    displayName: ctrl.name.isEmpty ? (ctrl.userID.isEmpty ? ctrl.sessionID : ctrl.userID) : ctrl.name,
                    roles: ctrl.roles,
                    backstage: ctrl.backstage,
                    isMuted: ctrl.muted,
                    isPinned: ctrl.pinned,
                    isSelf: !selfSessionID.isEmpty && ctrl.sessionID == selfSessionID,
                    isDominantSpeaker: false,
                    isSpeaking: ctrl.isSpeaking,
                    audioLevel: ctrl.audioLevel,
                    connQuality: ctrl.connQuality,
                    hasAudioTrack: ctrl.publishedTracksCount > 0,
                    nodeName: ctrl.node.isEmpty ? nil : ctrl.node,
                    transportName: ctrl.transport.isEmpty ? nil : ctrl.transport
                )
            }
        }

        return list.sorted { lhs, rhs in
            if lhs.isPinned != rhs.isPinned { return lhs.isPinned }
            if lhs.isDominantSpeaker != rhs.isDominantSpeaker { return lhs.isDominantSpeaker }
            if lhs.isSelf != rhs.isSelf { return lhs.isSelf }
            return lhs.participantID < rhs.participantID
        }
    }

    var effectiveTargetSessionID: String {
        if !selectedSessionID.isEmpty,
           participants.contains(where: { $0.sessionID == selectedSessionID }) || controlSessions.contains(where: { $0.sessionID == selectedSessionID }) {
            return selectedSessionID
        }
        if !selfSessionID.isEmpty {
            return selfSessionID
        }
        if let aria = participants.first(where: { $0.userID.lowercased() == "aria" || $0.displayName.lowercased().contains("aria") }) {
            return aria.sessionID
        }
        return participants.first?.sessionID ?? controlSessions.first?.sessionID ?? ""
    }

    var availableNodeNames: [String] {
        let discovered = controlNodes.map(\.name).filter { !$0.isEmpty }
        return discovered.isEmpty ? ["sfu-a", "sfu-b"] : discovered
    }

    // MARK: - Lifecycle & Status Polling

    func startStatusPolling() {
        guard statusPollTask == nil else { return }
        statusPollTask = Task { [weak self] in
            while !Task.isCancelled {
                guard let self else { break }
                await self.refreshStatus(silent: true)
                try? await Task.sleep(for: .milliseconds(1500))
            }
        }
    }

    func stopStatusPolling() {
        statusPollTask?.cancel()
        statusPollTask = nil
    }

    func refreshStatus(silent: Bool = false) async {
        guard let url = controlEndpoint("/status") else {
            controlReachable = false
            if !silent {
                errorBanner = "Invalid control base URL: \(controlBaseURL)"
            }
            return
        }
        do {
            let (data, response) = try await URLSession.shared.data(from: url)
            guard let http = response as? HTTPURLResponse, (200...299).contains(http.statusCode) else {
                let code = (response as? HTTPURLResponse)?.statusCode ?? -1
                throw URLError(.badServerResponse, userInfo: [NSLocalizedDescriptionKey: "HTTP \(code) from /status"])
            }
            let status = try JSONDecoder().decode(ControlStatusResponse.self, from: data)
            controlReachable = true
            callCID = status.callCID
            controlNodes = status.nodes
            controlSessions = status.sessions
            pendingPermissions = status.pendingPermissions
            if let q = status.qualityOverride?.lowercased(), let parsed = QualityLevel(rawValue: q) {
                qualityOverride = parsed
            }
            if !selfSessionID.isEmpty,
               let mine = status.sessions.first(where: { $0.sessionID == selfSessionID }) {
                if !mine.node.isEmpty {
                    activeNode = mine.node
                }
                sfuSelfQST1 = SFUQST1Display(from: mine.lastQST1)
            } else if !activeURL.isEmpty {
                activeNode = inferNodeName(from: activeURL)
            }
            if selectedSessionID.isEmpty {
                selectedSessionID = effectiveTargetSessionID
            }
        } catch {
            controlReachable = false
            if !silent {
                errorBanner = "Control API /status unreachable: \(error.localizedDescription)"
                appendTimeline(.error, title: "GET /status failed", detail: error.localizedDescription)
            }
        }
    }

    // MARK: - Join & Leave

    func joinCall() async {
        guard !isJoining else { return }
        isJoining = true
        errorBanner = nil
        infoBanner = nil
        defer { isJoining = false }

        // Clean up any previous terminal session before creating a new client.
        if client != nil {
            await teardownSession(sendFinalStats: false)
        }

        // 1. Fetch pinned CA certificate strictly from /ca.der (never bypass TLS).
        guard let caURL = controlEndpoint("/ca.der") else {
            errorBanner = "Invalid control base URL: \(controlBaseURL)"
            return
        }
        let caData: Data
        do {
            let (data, response) = try await URLSession.shared.data(from: caURL)
            guard let http = response as? HTTPURLResponse, (200...299).contains(http.statusCode), !data.isEmpty else {
                let code = (response as? HTTPURLResponse)?.statusCode ?? -1
                throw URLError(.badServerResponse, userInfo: [NSLocalizedDescriptionKey: "HTTP \(code) fetching /ca.der"])
            }
            caData = data
        } catch {
            let msg = "Failed to fetch CA certificate from \(caURL.absoluteString): \(error.localizedDescription)"
            errorBanner = msg
            appendTimeline(.error, title: "GET /ca.der failed", detail: msg)
            return
        }

        guard let pinnedCert = SecCertificateCreateWithData(nil, caData as CFData) else {
            let msg = "Invalid DER certificate returned by /ca.der"
            errorBanner = msg
            appendTimeline(.error, title: "Invalid CA DER", detail: msg)
            return
        }

        // 2. Refresh /status to discover call_cid and node URLs.
        await refreshStatus(silent: true)
        let targetURL = resolveSignalingURL()
        let cid = callCID.isEmpty ? "default:showcase" : callCID
        let tokenData = makeDevJWT(displayName: displayName)

        // 3. Configure QASignalAudio & QASignalClient with strict TLS pinning.
        let audioEngine = QASignalAudio()
        audioEngine.setBitrate(bitrateBps)
        audioEngine.setDTX(dtxEnabled)
        audioEngine.setLossHint(lossHintPercent)
        audioEngine.setMuted(isMicMuted)

        let options = QASignalOptions(
            transportMode: selectedTransportMode.sdkMode,
            includeMetadata: true,
            e2ee: false,
            allowCrossHostMigrate: true,
            wantsStateSnapshots: true,
            wantsStateDeltas: true,
            codecs: [.opus],
            requireMediaCapable: false,
            pinnedAnchor: pinnedCert
        )

        let callbacks = QASignalCallbacks(
            onInboundRTP: { pkt in
                audioEngine.enqueueInboundRTP(pkt)
            },
            onDatagramDropped: { _ in },
            tokenProvider: { _, completion in
                completion(tokenData)
            }
        )

        do {
            let signalClient = try QASignalClient(options: options, callbacks: callbacks)
            let watcher = QASignalNetworkWatcher(client: signalClient, observeForeground: true)
            watcher.start()

            self.audio = audioEngine
            self.client = signalClient
            self.networkWatcher = watcher
            self.localAudioSSRC = UInt32.random(in: 1...UInt32.max)
            self.hasPublishedAudioTrack = false
            self.subscribedSessionIDs = []
            self.qst1Seq = 0
            self.localQST1 = LocalQST1Display()
            self.sfuSelfQST1 = nil
            self.remoteMuteReason = nil
            self.publishOptionsSummary = nil
            self.activeURL = targetURL
            self.activeNode = inferNodeName(from: targetURL)

            appendTimeline(
                .control,
                title: "Joining \(cid)",
                detail: "url=\(targetURL) mode=\(selectedTransportMode.label) tls=pinned-ca"
            )

            // Start event consumer before calling join so initial state transitions are never missed.
            eventTask = Task { [weak self] in
                for await event in signalClient.events {
                    guard let self else { break }
                    await self.handleSignalEvent(event)
                }
            }

            try await signalClient.join(url: targetURL, callCID: cid, token: tokenData)
            startStatsLoop()
        } catch {
            errorBanner = "Join failed: \(error.localizedDescription)"
            appendTimeline(.error, title: "Join failed", detail: error.localizedDescription)
            await teardownSession(sendFinalStats: false)
        }
    }

    func leaveCall() async {
        appendTimeline(.control, title: "Leaving call", detail: "Flushing FINAL QST1 & closing session")
        await teardownSession(sendFinalStats: true)
        await refreshStatus(silent: true)
    }

    func triggerNetworkChanged() {
        guard let client else { return }
        client.networkChanged()
        appendTimeline(.control, title: "Network Changed", detail: "Triggered client.networkChanged()")
    }

    private func teardownSession(sendFinalStats: Bool) async {
        statsTask?.cancel()
        statsTask = nil

        if sendFinalStats, let client, let audio {
            qst1Seq &+= 1
            let (tracks, health) = audio.qst1Snapshot()
            let res = client.sendStats(seq: qst1Seq, isFinal: true, tracks: tracks, health: health)
            localQST1 = LocalQST1Display(
                seq: qst1Seq,
                lastIsFinal: true,
                tracks: tracks,
                health: health,
                lastSentAt: Date()
            )
            appendTimeline(.signal, title: "QST1 FINAL #\(qst1Seq)", detail: "result=\(describeSendResult(res))")
        }

        audio?.stop()
        audio = nil
        isAudioRunning = false

        networkWatcher?.stop()
        networkWatcher = nil

        eventTask?.cancel()
        eventTask = nil

        if let client {
            await client.leave()
        }
        client = nil

        fsmState = .idle
        activeTransport = nil
        activeNode = "—"
        activeURL = ""
        generation = 0
        epoch = 0
        stateVersion = 0
        mediaCapable = false
        usableDatagramSize = 0
        selfSessionID = ""
        selfParticipantID = 0
        participantsByID = [:]
        pinnedParticipantIDs = []
        dominantSpeakerID = 0
        liveByParticipantID = [:]
        hasPublishedAudioTrack = false
        subscribedSessionIDs = []
        remoteMuteReason = nil
        publishOptionsSummary = nil
    }

    // MARK: - Signal v2 Event Handling

    private func handleSignalEvent(_ event: QASignalEvent) async {
        switch event {
        case let .stateChanged(from, to):
            fsmState = to
            appendTimeline(.state, title: "State \(from.displayName) → \(to.displayName)", detail: "")
            if to == .attached {
                updateCapabilities()
            }

        case let .attached(info):
            fsmState = .attached
            selfSessionID = info.sessionID
            selfParticipantID = info.selfParticipantID
            epoch = info.epoch
            stateVersion = info.stateVersion
            generation = info.generation
            activeURL = info.url
            activeTransport = info.transport
            mediaCapable = info.mediaCapable
            activeNode = inferNodeName(from: info.url)
            if selectedSessionID.isEmpty {
                selectedSessionID = info.sessionID
            }
            updateCapabilities()

            appendTimeline(
                .signal,
                title: "Attached (\(info.transport.displayLabel) gen \(info.generation))",
                detail: "node=\(activeNode) pid=\(info.selfParticipantID) e:v=\(info.epoch):\(info.stateVersion) media=\(info.mediaCapable)"
            )

            await ensureAudioStartedAndPublished()
            await refreshStatus(silent: true)

        case let .sessionUpdate(update):
            handleSessionUpdate(update)

        case let .stateSnapshot(ep, ver, rawJSON):
            epoch = ep
            stateVersion = ver
            applyStateJSON(rawJSON, isSnapshotEvent: true)
            appendTimeline(
                .signal,
                title: "State Snapshot \(ep):\(ver)",
                detail: "participants=\(participantsByID.count) pins=\(pinnedParticipantIDs.count)"
            )
            await syncSubscriptions()

        case let .stateDelta(ep, ver, rawJSON):
            epoch = ep
            stateVersion = ver
            applyStateJSON(rawJSON, isSnapshotEvent: false)
            appendTimeline(
                .signal,
                title: "State Delta \(ep):\(ver)",
                detail: "participants=\(participantsByID.count) pins=\(pinnedParticipantIDs.count)"
            )
            await syncSubscriptions()

        case let .customEvent(name, data):
            if name == "call.telemetry",
               let telemetry = try? JSONDecoder().decode(CallTelemetryPayload.self, from: data) {
                applyTelemetry(
                    seq: telemetry.seq,
                    dominant: telemetry.dominantSpeakerID,
                    participants: telemetry.participants,
                    source: "call.telemetry"
                )
                return
            }
            let text = String(data: data, encoding: .utf8) ?? "<\(data.count) bytes>"
            appendTimeline(.custom, title: "CustomEvent: \(name)", detail: text)
            handleCustomEventNotification(name: name, payload: text)

        case let .closed(code, reason):
            fsmState = .closed
            let msg = "Call closed: \(reason) (code \(code.rawValue))"
            appendTimeline(.error, title: "Closed (\(reason))", detail: msg)
            if code == .kicked {
                errorBanner = "You were kicked from the call by a moderator."
            } else if code != .leave {
                errorBanner = msg
            }
            await teardownSession(sendFinalStats: false)
            fsmState = .closed
            await refreshStatus(silent: true)

        case let .error(code, message):
            let msg = "\(code): \(message)"
            errorBanner = msg
            appendTimeline(.error, title: "Error (\(code))", detail: message)

        case let .raw(type, json):
            appendTimeline(.signal, title: "Raw: \(type)", detail: String(json.prefix(160)))
        }
    }

    private func applyTelemetry(seq: UInt32, dominant: UInt32, participants list: [CallTelemetryParticipant], source: String) {
        dominantSpeakerID = dominant
        var updated = liveByParticipantID
        for item in list {
            updated[item.participantID] = item
        }
        liveByParticipantID = updated

        let now = Date()
        if now.timeIntervalSince(lastLiveTimelineLog) >= 2.5 {
            lastLiveTimelineLog = now
            let speakers = list.filter(\.isSpeaking).map { "#\($0.participantID)(\($0.audioLevel))" }
            let detail = "seq=\(seq) dom=#\(dominant) active=\(list.count)" + (speakers.isEmpty ? "" : " speaking=\(speakers.joined(separator: ","))")
            appendTimeline(.live, title: source, detail: detail)
        }
    }

    private func handleSessionUpdate(_ update: QASignalSessionUpdateEvent) {
        var parts: [String] = []
        if let data = update.rawJSON.data(using: .utf8),
           let parsed = try? JSONDecoder().decode(SignalSessionUpdateJSON.self, from: data) {
            if let grants = parsed.grants {
                let prevAudioGrant = canPublishAudio
                canPublishAudio = grants.canPublishAudio
                canPublishVideo = grants.canPublishVideo
                canScreenshare = grants.canScreenshare
                parts.append("audioGrant=\(grants.canPublishAudio)")
                if !grants.canPublishAudio {
                    isMicMuted = true
                    audio?.setMuted(true)
                } else if !prevAudioGrant && grants.canPublishAudio {
                    remoteMuteReason = nil
                    infoBanner = "Microphone permission granted."
                    Task { [weak self] in
                        await self?.ensureAudioStartedAndPublished()
                    }
                }
            }
            if let mutes = parsed.remoteMutes, !mutes.isEmpty {
                if let audioMute = mutes.first(where: { $0.trackID == localAudioTrackID || $0.trackID == 0 }) {
                    remoteMuteReason = audioMute.reason
                    isMicMuted = true
                    audio?.setMuted(true)
                    infoBanner = "Muted by moderator (track \(audioMute.trackID))."
                }
                parts.append("remoteMutes=\(mutes.count)")
            }
            if let opts = parsed.publishOptions, !opts.isEmpty {
                let desc = opts.map { "t\($0.trackID):\($0.maxBitrateBps / 1000)kbps\($0.paused ? "(paused)" : "")" }.joined(separator: ",")
                publishOptionsSummary = desc
                parts.append("pubOpts=[\(desc)]")
            }
        }
        if !update.inboundTracks.isEmpty || !update.removedReceiverIDs.isEmpty {
            parts.append("inTracks=\(update.inboundTracks.count) removed=\(update.removedReceiverIDs.count)")
        }
        if update.resumeTokenRotated {
            parts.append("resumeTTL=\(update.resumeTTLSeconds)s")
        }
        appendTimeline(.signal, title: "SessionUpdate", detail: parts.joined(separator: " "))
    }

    private func handleCustomEventNotification(name: String, payload: String) {
        switch name {
        case "permission.requested":
            Task { [weak self] in await self?.refreshStatus(silent: true) }
        case "permission.granted":
            infoBanner = "Permission granted: \(payload)"
            Task { [weak self] in await self?.refreshStatus(silent: true) }
        case "permission.denied":
            infoBanner = "Permission denied: \(payload)"
            Task { [weak self] in await self?.refreshStatus(silent: true) }
        case "aria.reply":
            infoBanner = "Aria replied: \(extractTextField(from: payload) ?? payload)"
        case "aria.reaction":
            infoBanner = "Aria reacted: \(extractEmojiField(from: payload) ?? payload)"
        default:
            break
        }
    }

    private func applyStateJSON(_ rawJSON: String, isSnapshotEvent: Bool) {
        guard let data = rawJSON.data(using: .utf8),
              let env = try? JSONDecoder().decode(SignalStateEnvelope.self, from: data) else {
            return
        }
        let fullReset = isSnapshotEvent || (env.isSnapshot == true)
        if fullReset {
            var next: [UInt32: SignalParticipantJSON] = [:]
            let items = env.participants ?? env.upserted ?? []
            for p in items {
                next[p.participantID] = p
            }
            participantsByID = next
            pinnedParticipantIDs = Set(env.pins ?? [])
            // Prune stale live entries for removed participants
            liveByParticipantID = liveByParticipantID.filter { next[$0.key] != nil }
        } else {
            var next = participantsByID
            for p in env.upserted ?? env.participants ?? [] {
                next[p.participantID] = p.merged(onto: next[p.participantID])
            }
            for removedID in env.removed ?? [] {
                next.removeValue(forKey: removedID)
                liveByParticipantID.removeValue(forKey: removedID)
            }
            participantsByID = next
            if env.pinsChanged == true || env.pins != nil {
                pinnedParticipantIDs = Set(env.pins ?? [])
            }
        }
        if selectedSessionID.isEmpty {
            selectedSessionID = effectiveTargetSessionID
        }
    }

    // MARK: - Audio Publishing & Subscriptions

    private func ensureAudioStartedAndPublished() async {
        guard let client, let audio else { return }

        if !isAudioRunning {
            #if os(iOS)
            let granted = await AVAudioApplication.requestRecordPermission()
            if !granted {
                errorBanner = "Microphone permission denied. Audio capture disabled; signaling remains active."
                appendTimeline(.error, title: "Mic permission denied", detail: "Enable microphone access in Settings")
            } else {
                do {
                    let ssrc = localAudioSSRC
                    try audio.start(ssrc: ssrc, payloadType: 96) { rtpPacket in
                        _ = client.sendRTP(rtpPacket)
                    }
                    audio.setMuted(isMicMuted || !canPublishAudio)
                    audio.setBitrate(bitrateBps)
                    audio.setDTX(dtxEnabled)
                    audio.setLossHint(lossHintPercent)
                    isAudioRunning = true
                    appendTimeline(.control, title: "Audio Pipeline Started", detail: "48kHz Opus SSRC=\(ssrc)")
                } catch {
                    errorBanner = "Audio start warning: \(error.localizedDescription)"
                    appendTimeline(.error, title: "Audio start failed", detail: error.localizedDescription)
                }
            }
            #endif
        }

        if canPublishAudio && !hasPublishedAudioTrack {
            let track = QASignalTrackSpec(
                trackID: localAudioTrackID,
                trackType: .audio,
                muted: isMicMuted,
                paused: false,
                codec: .opus,
                payloadType: 96,
                clockRate: 48_000,
                channels: 1,
                dtx: dtxEnabled,
                ssrc: localAudioSSRC
            )
            do {
                try await client.publish(tracks: [track])
                hasPublishedAudioTrack = true
                appendTimeline(.signal, title: "Published Audio Track", detail: "trackID=\(localAudioTrackID) ssrc=\(localAudioSSRC)")
            } catch {
                appendTimeline(.error, title: "Publish failed", detail: error.localizedDescription)
            }
        }
    }

    private func syncSubscriptions() async {
        guard let client, fsmState == .attached else { return }
        let remoteSessions = participantsByID.values
            .filter { $0.participantID != selfParticipantID && !$0.sessionID.isEmpty }
            .map(\.sessionID)
            .sorted()
        guard remoteSessions != subscribedSessionIDs else { return }
        subscribedSessionIDs = remoteSessions
        let subs = remoteSessions.map { sid in
            QASignalSubscription(target: .session(id: sid, trackType: .audio))
        }
        do {
            try await client.subscribe(subscriptions: subs)
            appendTimeline(.signal, title: "Subscribed", detail: "remote audio sessions=\(remoteSessions.count)")
        } catch {
            appendTimeline(.error, title: "Subscribe failed", detail: error.localizedDescription)
        }
    }

    // MARK: - Audio & Opus Controls

    func toggleMicMute() async {
        guard canPublishAudio else {
            infoBanner = "Audio publish grant is revoked. Request Mic Permission first."
            return
        }
        let nextMuted = !isMicMuted
        isMicMuted = nextMuted
        if !nextMuted {
            remoteMuteReason = nil
        }
        audio?.setMuted(nextMuted)
        if let client, hasPublishedAudioTrack {
            do {
                try await client.setMuted(trackID: localAudioTrackID, muted: nextMuted)
                appendTimeline(.control, title: nextMuted ? "Mic Muted" : "Mic Unmuted", detail: "trackID=\(localAudioTrackID)")
            } catch {
                appendTimeline(.error, title: "setMuted failed", detail: error.localizedDescription)
            }
        }
    }

    func setBitrate(_ bps: Int32) {
        bitrateBps = bps
        audio?.setBitrate(bps)
        appendTimeline(.control, title: "Opus Bitrate", detail: "\(bps / 1000) kbps")
    }

    func setDTX(_ enabled: Bool) {
        dtxEnabled = enabled
        audio?.setDTX(enabled)
        appendTimeline(.control, title: "Opus DTX", detail: enabled ? "enabled" : "disabled")
    }

    func setLossHint(_ percent: Int32) {
        lossHintPercent = percent
        audio?.setLossHint(percent)
        appendTimeline(.control, title: "Opus Loss Hint", detail: "\(percent)%")
    }

    // MARK: - QST1 Stats Loop (1s periodic while attached)

    private func startStatsLoop() {
        statsTask?.cancel()
        statsTask = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(for: .seconds(1))
                guard !Task.isCancelled, let self else { break }
                self.sendPeriodicStatsTick()
            }
        }
    }

    private func sendPeriodicStatsTick() {
        guard fsmState == .attached, let client, let audio else { return }
        updateCapabilities()
        qst1Seq &+= 1
        let (tracks, health) = audio.qst1Snapshot()
        _ = client.sendStats(seq: qst1Seq, isFinal: false, tracks: tracks, health: health)
        localQST1 = LocalQST1Display(
            seq: qst1Seq,
            lastIsFinal: false,
            tracks: tracks,
            health: health,
            lastSentAt: Date()
        )
    }

    private func updateCapabilities() {
        guard let client else { return }
        let caps = client.capabilities
        if let tr = caps.transport {
            activeTransport = tr
        }
        mediaCapable = caps.mediaCapable
        usableDatagramSize = caps.usableDatagramSize
        if !caps.url.isEmpty {
            activeURL = caps.url
        }
        generation = client.generation
        let cur = client.cursor()
        epoch = cur.epoch
        stateVersion = cur.version
    }

    // MARK: - Custom Events

    func requestMicPermission() async {
        guard let client, fsmState == .attached else {
            errorBanner = "Join the call before requesting mic permission."
            return
        }
        let payload: [String: String] = [
            "reason": "Requesting microphone access from \(displayName)"
        ]
        guard let data = try? JSONSerialization.data(withJSONObject: payload) else { return }
        do {
            try await client.sendEvent(name: "permission.request", data: data)
            infoBanner = "Sent permission.request — approve or deny below."
            appendTimeline(.custom, title: "Sent permission.request", detail: "reliable")
            await refreshStatus(silent: true)
        } catch {
            errorBanner = "permission.request failed: \(error.localizedDescription)"
            appendTimeline(.error, title: "permission.request failed", detail: error.localizedDescription)
        }
    }

    func sendChatMessage() async {
        let trimmed = chatDraft.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return }
        guard let client, fsmState == .attached else {
            errorBanner = "Join the call before sending chat messages."
            return
        }
        let payload: [String: String] = ["text": trimmed, "from": displayName]
        guard let data = try? JSONSerialization.data(withJSONObject: payload) else { return }
        do {
            try await client.sendEvent(name: "chat.message", data: data)
            chatDraft = ""
            appendTimeline(.custom, title: "Sent chat.message", detail: trimmed)
        } catch {
            errorBanner = "chat.message failed: \(error.localizedDescription)"
            appendTimeline(.error, title: "chat.message failed", detail: error.localizedDescription)
        }
    }

    func sendReactionBurst(_ emoji: String) {
        guard let client, fsmState == .attached else {
            errorBanner = "Join the call before sending reactions."
            return
        }
        let payload: [String: String] = ["emoji": emoji, "from": displayName]
        guard let data = try? JSONSerialization.data(withJSONObject: payload) else { return }
        let res = client.sendUnreliableEvent(name: "reaction.burst", data: data)
        appendTimeline(.custom, title: "Sent reaction.burst \(emoji)", detail: "unreliable (\(describeSendResult(res)))")
    }

    // MARK: - Control Plane POST Actions

    func migrate(to targetNode: String) async {
        let sessionID = effectiveTargetSessionID
        guard !sessionID.isEmpty else {
            errorBanner = "No active session selected to migrate."
            return
        }
        let tr = migrationTransport == .auto ? "quic" : migrationTransport.rawValue
        let body: [String: String] = [
            "session_id": sessionID,
            "target": targetNode,
            "transport": tr,
        ]
        await postControl("/migrate", body: body, logTitle: "Migrate → \(targetNode) (\(tr.uppercased()))")
    }

    func moderate(_ action: ModerationAction) async {
        let sessionID = effectiveTargetSessionID
        guard !sessionID.isEmpty else {
            errorBanner = "No participant session selected for moderation."
            return
        }
        let body: [String: String] = [
            "session_id": sessionID,
            "action": action.rawValue,
        ]
        await postControl("/moderate", body: body, logTitle: "Moderate: \(action.label)")
    }

    func decidePermission(sessionID: String, decision: PermissionDecision) async {
        let body: [String: String] = [
            "session_id": sessionID,
            "action": decision.rawValue,
        ]
        await postControl("/permission", body: body, logTitle: "Permission \(decision.rawValue)")
    }

    func setQualityOverride(_ level: QualityLevel) async {
        qualityOverride = level
        let body: [String: String] = ["level": level.rawValue]
        await postControl("/quality", body: body, logTitle: "Quality Override → \(level.label)")
    }

    private func postControl(_ path: String, body: [String: String], logTitle: String) async {
        guard let url = controlEndpoint(path) else {
            errorBanner = "Invalid control base URL: \(controlBaseURL)"
            return
        }
        do {
            var req = URLRequest(url: url)
            req.httpMethod = "POST"
            req.setValue("application/json", forHTTPHeaderField: "Content-Type")
            req.httpBody = try JSONSerialization.data(withJSONObject: body)
            let (data, response) = try await URLSession.shared.data(for: req)
            guard let http = response as? HTTPURLResponse else {
                throw URLError(.badServerResponse)
            }
            guard (200...299).contains(http.statusCode) else {
                let serverMsg = String(data: data, encoding: .utf8) ?? "HTTP \(http.statusCode)"
                throw URLError(.badServerResponse, userInfo: [NSLocalizedDescriptionKey: "HTTP \(http.statusCode): \(serverMsg)"])
            }
            errorBanner = nil
            appendTimeline(.control, title: logTitle, detail: body.map { "\($0.key)=\($0.value)" }.sorted().joined(separator: " "))
            await refreshStatus(silent: true)
        } catch {
            errorBanner = "\(path) failed: \(error.localizedDescription)"
            appendTimeline(.error, title: "\(path) failed", detail: error.localizedDescription)
        }
    }

    // MARK: - Timeline & Utilities

    func clearTimeline() {
        timeline.removeAll()
    }

    private func appendTimeline(_ category: TimelineCategory, title: String, detail: String) {
        timeline.insert(
            TimelineEntry(timestamp: Date(), category: category, title: title, detail: detail),
            at: 0
        )
        if timeline.count > maxTimelineEntries {
            timeline.removeLast(timeline.count - maxTimelineEntries)
        }
    }

    private func controlEndpoint(_ path: String) -> URL? {
        let base = controlBaseURL.trimmingCharacters(in: .whitespacesAndNewlines).trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        return URL(string: base + path)
    }

    private func resolveSignalingURL() -> String {
        let override = signalingURLOverride.trimmingCharacters(in: .whitespacesAndNewlines)
        if !override.isEmpty {
            return normalizeSignalingURL(override)
        }
        let preferred = controlNodes.first(where: { $0.name == "sfu-a" }) ?? controlNodes.first
        if selectedTransportMode == .wss, let ws = preferred?.wsURL, !ws.isEmpty {
            return normalizeSignalingURL(ws)
        }
        if let u = preferred?.url, !u.isEmpty {
            return normalizeSignalingURL(u)
        }
        if let ws = preferred?.wsURL, !ws.isEmpty {
            return normalizeSignalingURL(ws)
        }
        return "127.0.0.1:14541"
    }

    private func normalizeSignalingURL(_ raw: String) -> String {
        let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed.hasPrefix("wss://") || trimmed.hasPrefix("ws://") {
            return trimmed
        }
        for prefix in ["https://", "http://", "quic://", "tls://"] {
            if trimmed.lowercased().hasPrefix(prefix) {
                return String(trimmed.dropFirst(prefix.count)).trimmingCharacters(in: CharacterSet(charactersIn: "/"))
            }
        }
        return trimmed
    }

    private func inferNodeName(from urlString: String) -> String {
        let normalized = normalizeSignalingURL(urlString)
        for node in controlNodes {
            if let u = node.url, normalizeSignalingURL(u) == normalized {
                return node.name
            }
            if let w = node.wsURL, normalizeSignalingURL(w) == normalized {
                return node.name
            }
        }
        if urlString.localizedCaseInsensitiveContains("sfu-b") { return "sfu-b" }
        if urlString.localizedCaseInsensitiveContains("sfu-a") { return "sfu-a" }
        return normalized.isEmpty ? "—" : normalized
    }

    private func makeDevJWT(displayName: String) -> Data {
        let cleanName = displayName.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty ? "iOS Showcase" : displayName
        let header: [String: String] = ["alg": "HS256", "typ": "JWT"]
        let payload: [String: Any] = [
            "user_id": "ios-user",
            "name": cleanName,
            "roles": ["user"],
        ]
        let hData = (try? JSONSerialization.data(withJSONObject: header)) ?? Data()
        let pData = (try? JSONSerialization.data(withJSONObject: payload)) ?? Data()
        let jwt = "\(base64URL(hData)).\(base64URL(pData)).showcase-dev"
        return Data(jwt.utf8)
    }

    private func base64URL(_ data: Data) -> String {
        data.base64EncodedString()
            .replacingOccurrences(of: "+", with: "-")
            .replacingOccurrences(of: "/", with: "_")
            .replacingOccurrences(of: "=", with: "")
    }

    private func describeSendResult(_ result: QASignalSendResult) -> String {
        switch result {
        case .accepted: return "accepted"
        case let .dropped(err): return "dropped(\(err))"
        }
    }

    private func extractTextField(from jsonString: String) -> String? {
        guard let data = jsonString.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any] else {
            return nil
        }
        return (obj["text"] as? String) ?? (obj["message"] as? String)
    }

    private func extractEmojiField(from jsonString: String) -> String? {
        guard let data = jsonString.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any] else {
            return nil
        }
        return obj["emoji"] as? String
    }
}
