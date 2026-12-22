import PiccoloRTC
import SwiftUI

struct ContentView: View {
    @State private var vm = ShowcaseViewModel()
    @State private var showConnectionSettings = false

    var body: some View {
        NavigationStack {
            ScrollView {
                LazyVStack(spacing: 14) {
                    if let error = vm.errorBanner {
                        BannerCard(text: error, tint: .red, systemImage: "exclamationmark.triangle.fill") {
                            vm.errorBanner = nil
                        }
                    }
                    if let info = vm.infoBanner {
                        BannerCard(text: info, tint: .blue, systemImage: "info.circle.fill") {
                            vm.infoBanner = nil
                        }
                    }

                    connectionCard
                    participantsCard
                    migrationCard
                    permissionsCard
                    moderationAndQualityCard
                    audioControlsCard
                    qst1StatsCard
                    customEventsAndTimelineCard
                }
                .padding(.horizontal, 16)
                .padding(.vertical, 12)
            }
            .background(Color(.systemGroupedBackground))
            .navigationTitle("Piccolo Showcase")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .topBarTrailing) {
                    HStack(spacing: 6) {
                        Circle()
                            .fill(vm.controlReachable ? Color.green : Color.orange)
                            .frame(width: 8, height: 8)
                        Text(vm.controlReachable ? "SFU Online" : "SFU Offline")
                            .font(.caption.weight(.medium))
                            .foregroundStyle(.secondary)
                    }
                }
            }
        }
        .task {
            vm.startStatusPolling()
        }
        .onDisappear {
            vm.stopStatusPolling()
        }
    }

    // MARK: - 1. Header / Connection Card

    private var connectionCard: some View {
        CardContainer(title: "Connection", systemImage: "antenna.radiowaves.left.and.right") {
            VStack(alignment: .leading, spacing: 12) {
                // Live telemetry strip
                LazyVGrid(columns: [GridItem(.flexible()), GridItem(.flexible()), GridItem(.flexible())], spacing: 8) {
                    MetricTile(label: "Node", value: vm.activeNode)
                    MetricTile(label: "Transport", value: vm.activeTransport?.displayLabel ?? "—")
                    MetricTile(label: "State", value: vm.fsmState.displayName, tint: vm.fsmState.tint)
                    MetricTile(label: "Generation", value: vm.generation > 0 ? "#\(vm.generation)" : "—")
                    MetricTile(label: "Epoch : Ver", value: "\(vm.epoch):\(vm.stateVersion)")
                    MetricTile(
                        label: "Media",
                        value: vm.mediaCapable ? "Ready" : "Off",
                        tint: vm.mediaCapable ? .green : .secondary
                    )
                }

                VStack(alignment: .leading, spacing: 6) {
                    Text("Transport Mode")
                        .font(.caption.weight(.medium))
                        .foregroundStyle(.secondary)
                    Picker("Transport Mode", selection: $vm.selectedTransportMode) {
                        ForEach(TransportChoice.allCases) { choice in
                            Text(choice.label).tag(choice)
                        }
                    }
                    .pickerStyle(.segmented)
                    .disabled(vm.isCallActive)
                }

                HStack(spacing: 10) {
                    if vm.isCallActive {
                        Button(role: .destructive) {
                            Task { await vm.leaveCall() }
                        } label: {
                            Label("Leave Call", systemImage: "phone.down.fill")
                                .frame(maxWidth: .infinity)
                        }
                        .buttonStyle(.borderedProminent)
                    } else {
                        Button {
                            Task { await vm.joinCall() }
                        } label: {
                            if vm.isJoining {
                                ProgressView()
                                    .frame(maxWidth: .infinity)
                            } else {
                                Label("Join Call", systemImage: "phone.fill")
                                    .frame(maxWidth: .infinity)
                            }
                        }
                        .buttonStyle(.borderedProminent)
                        .disabled(vm.isJoining)
                    }

                    Button {
                        vm.triggerNetworkChanged()
                    } label: {
                        Label("Network Changed", systemImage: "arrow.triangle.2.circlepath")
                    }
                    .buttonStyle(.bordered)
                    .disabled(!vm.isCallActive)
                }

                DisclosureGroup("Endpoint Settings (\(vm.callCID))", isExpanded: $showConnectionSettings) {
                    VStack(alignment: .leading, spacing: 8) {
                        LabeledField(title: "Control Base URL", text: $vm.controlBaseURL, placeholder: "http://127.0.0.1:14545")
                        LabeledField(title: "Signaling URL Override (optional)", text: $vm.signalingURLOverride, placeholder: "Auto-discovered from /status")
                        LabeledField(title: "Display Name", text: $vm.displayName, placeholder: "iOS Showcase")

                        HStack {
                            Button {
                                Task { await vm.refreshStatus(silent: false) }
                            } label: {
                                Label("Refresh /status", systemImage: "arrow.clockwise")
                                    .font(.caption.weight(.semibold))
                            }
                            .buttonStyle(.bordered)
                            Spacer()
                            if vm.usableDatagramSize > 0 {
                                Text("MTU payload: \(vm.usableDatagramSize) B")
                                    .font(.caption2.monospaced())
                                    .foregroundStyle(.secondary)
                            }
                        }
                    }
                    .padding(.top, 6)
                }
                .font(.caption.weight(.medium))
            }
        }
    }

    // MARK: - 2. Participants + Live Quality Card

    private var participantsCard: some View {
        CardContainer(title: "Participants (\(vm.participants.count))", systemImage: "person.2.fill") {
            if vm.participants.isEmpty {
                ContentUnavailableView(
                    "No Participants",
                    systemImage: "person.slash",
                    description: Text("Start the micro-SFU and tap Join Call.")
                )
                .frame(maxWidth: .infinity)
                .padding(.vertical, 6)
            } else {
                VStack(spacing: 10) {
                    ForEach(vm.participants) { p in
                        ParticipantRow(
                            participant: p,
                            isSelected: vm.effectiveTargetSessionID == p.sessionID
                        )
                        .contentShape(Rectangle())
                        .onTapGesture {
                            if !p.sessionID.isEmpty {
                                vm.selectedSessionID = p.sessionID
                            }
                        }
                    }
                }
            }
        }
    }

    // MARK: - 3. Migration Controls Card

    private var migrationCard: some View {
        CardContainer(title: "Live Migration", systemImage: "arrow.left.arrow.right.circle.fill") {
            VStack(alignment: .leading, spacing: 10) {
                Text("Target session: \(shortSessionLabel(vm.effectiveTargetSessionID))")
                    .font(.caption)
                    .foregroundStyle(.secondary)

                Picker("Migration Transport", selection: $vm.migrationTransport) {
                    ForEach(TransportChoice.migrationChoices) { choice in
                        Text(choice.label).tag(choice)
                    }
                }
                .pickerStyle(.segmented)

                HStack(spacing: 10) {
                    ForEach(vm.availableNodeNames, id: \.self) { node in
                        let isCurrent = vm.activeNode == node && vm.effectiveTargetSessionID == vm.selfSessionID
                        Button {
                            Task { await vm.migrate(to: node) }
                        } label: {
                            HStack(spacing: 4) {
                                Image(systemName: isCurrent ? "checkmark.circle.fill" : "arrow.right.circle")
                                Text("Migrate → \(node)")
                                    .lineLimit(1)
                            }
                            .frame(maxWidth: .infinity)
                        }
                        .buttonStyle(.borderedProminent)
                        .tint(isCurrent ? .secondary : .indigo)
                        .disabled(vm.effectiveTargetSessionID.isEmpty)
                    }
                }
            }
        }
    }

    // MARK: - 4. Ask for Permission + Moderator Panel

    private var permissionsCard: some View {
        CardContainer(title: "Permissions & Moderator", systemImage: "hand.raised.fill") {
            VStack(alignment: .leading, spacing: 12) {
                HStack {
                    VStack(alignment: .leading, spacing: 2) {
                        Text("Audio Publish Grant")
                            .font(.subheadline.weight(.medium))
                        Text(vm.canPublishAudio ? "Granted (can_publish_audio = true)" : "Revoked (can_publish_audio = false)")
                            .font(.caption)
                            .foregroundStyle(vm.canPublishAudio ? .green : .orange)
                    }
                    Spacer()
                    StatusPill(
                        text: vm.canPublishAudio ? "GRANTED" : "REVOKED",
                        tint: vm.canPublishAudio ? .green : .orange
                    )
                }

                Button {
                    Task { await vm.requestMicPermission() }
                } label: {
                    Label("Request Mic Permission", systemImage: "mic.badge.plus")
                        .frame(maxWidth: .infinity)
                }
                .buttonStyle(.bordered)
                .disabled(vm.fsmState != .attached)

                Divider()

                VStack(alignment: .leading, spacing: 8) {
                    HStack {
                        Text("Pending Moderator Queue")
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(.secondary)
                        Spacer()
                        Text("\(vm.pendingPermissions.count)")
                            .font(.caption.monospacedDigit())
                            .foregroundStyle(.secondary)
                    }

                    if vm.pendingPermissions.isEmpty {
                        Text("No pending permission requests.")
                            .font(.caption)
                            .foregroundStyle(.tertiary)
                    } else {
                        ForEach(vm.pendingPermissions) { req in
                            HStack(alignment: .center, spacing: 8) {
                                VStack(alignment: .leading, spacing: 2) {
                                    Text(req.name.isEmpty ? req.userID : req.name)
                                        .font(.subheadline.weight(.medium))
                                    if !req.reason.isEmpty {
                                        Text(req.reason)
                                            .font(.caption)
                                            .foregroundStyle(.secondary)
                                    }
                                }
                                Spacer()
                                Button("Approve") {
                                    Task { await vm.decidePermission(sessionID: req.sessionID, decision: .approve) }
                                }
                                .buttonStyle(.borderedProminent)
                                .tint(.green)
                                .controlSize(.small)

                                Button("Deny") {
                                    Task { await vm.decidePermission(sessionID: req.sessionID, decision: .deny) }
                                }
                                .buttonStyle(.bordered)
                                .tint(.red)
                                .controlSize(.small)
                            }
                            .padding(8)
                            .background(Color(.tertiarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 8))
                        }
                    }
                }
            }
        }
    }

    // MARK: - 5. Moderation & Quality Simulation Card

    private var moderationAndQualityCard: some View {
        CardContainer(title: "Moderation & Quality Simulation", systemImage: "shield.lefthalf.filled") {
            VStack(alignment: .leading, spacing: 12) {
                HStack {
                    Text("Target")
                        .font(.caption.weight(.medium))
                        .foregroundStyle(.secondary)
                    Spacer()
                    if !vm.participants.isEmpty {
                        Picker("Target Participant", selection: $vm.selectedSessionID) {
                            ForEach(vm.participants) { p in
                                Text("\(p.displayName)\(p.isSelf ? " (You)" : "")")
                                    .tag(p.sessionID)
                            }
                        }
                        .pickerStyle(.menu)
                    } else {
                        Text("None")
                            .font(.caption)
                            .foregroundStyle(.secondary)
                    }
                }

                LazyVGrid(columns: [GridItem(.flexible()), GridItem(.flexible())], spacing: 8) {
                    ForEach(ModerationAction.allCases) { action in
                        Button(role: action.isDestructive ? .destructive : nil) {
                            Task { await vm.moderate(action) }
                        } label: {
                            Label(action.label, systemImage: action.systemImage)
                                .font(.caption.weight(.medium))
                                .frame(maxWidth: .infinity)
                        }
                        .buttonStyle(.bordered)
                        .tint(action.isDestructive ? .red : .accentColor)
                        .disabled(vm.effectiveTargetSessionID.isEmpty)
                    }
                }

                Divider()

                VStack(alignment: .leading, spacing: 6) {
                    Text("Simulated Quality Override (POST /quality)")
                        .font(.caption.weight(.medium))
                        .foregroundStyle(.secondary)
                    Picker("Quality Override", selection: Binding(
                        get: { vm.qualityOverride },
                        set: { newLevel in
                            Task { await vm.setQualityOverride(newLevel) }
                        }
                    )) {
                        ForEach(QualityLevel.allCases) { level in
                            Text(level.label).tag(level)
                        }
                    }
                    .pickerStyle(.segmented)
                }
            }
        }
    }

    // MARK: - 6. Audio & Opus Controls Card

    private var audioControlsCard: some View {
        CardContainer(title: "Audio & Opus Pipeline", systemImage: "waveform") {
            VStack(alignment: .leading, spacing: 12) {
                HStack {
                    Button {
                        Task { await vm.toggleMicMute() }
                    } label: {
                        Label(
                            vm.isMicMuted ? "Unmute Microphone" : "Mute Microphone",
                            systemImage: vm.isMicMuted ? "mic.slash.fill" : "mic.fill"
                        )
                        .frame(maxWidth: .infinity)
                    }
                    .buttonStyle(.borderedProminent)
                    .tint(vm.isMicMuted ? .orange : .green)
                    .disabled(!vm.canPublishAudio || !vm.isCallActive)

                    StatusPill(
                        text: vm.isAudioRunning ? "OPUS ON" : "STOPPED",
                        tint: vm.isAudioRunning ? .green : .secondary
                    )
                }

                if let reason = vm.remoteMuteReason {
                    Text("Remotely muted by SFU (reason code \(reason)).")
                        .font(.caption)
                        .foregroundStyle(.orange)
                }
                if let pubSummary = vm.publishOptionsSummary {
                    Text("SFU publish_options: \(pubSummary)")
                        .font(.caption2.monospaced())
                        .foregroundStyle(.secondary)
                }

                VStack(alignment: .leading, spacing: 6) {
                    Text("Opus Bitrate")
                        .font(.caption.weight(.medium))
                        .foregroundStyle(.secondary)
                    Picker("Bitrate", selection: Binding(
                        get: { vm.bitrateBps },
                        set: { vm.setBitrate($0) }
                    )) {
                        Text("16 kbps").tag(Int32(16_000))
                        Text("24 kbps").tag(Int32(24_000))
                        Text("32 kbps").tag(Int32(32_000))
                    }
                    .pickerStyle(.segmented)
                }

                Toggle("Opus DTX (Discontinuous Transmission)", isOn: Binding(
                    get: { vm.dtxEnabled },
                    set: { vm.setDTX($0) }
                ))
                .font(.subheadline)

                VStack(alignment: .leading, spacing: 6) {
                    Text("In-Band FEC Packet Loss Hint")
                        .font(.caption.weight(.medium))
                        .foregroundStyle(.secondary)
                    Picker("Loss Hint", selection: Binding(
                        get: { vm.lossHintPercent },
                        set: { vm.setLossHint($0) }
                    )) {
                        Text("0%").tag(Int32(0))
                        Text("10%").tag(Int32(10))
                        Text("25%").tag(Int32(25))
                    }
                    .pickerStyle(.segmented)
                }
            }
        }
    }

    // MARK: - 7. Live QST1 Stats HUD

    private var qst1StatsCard: some View {
        CardContainer(title: "Live QST1 Playout Stats", systemImage: "chart.bar.xaxis") {
            HStack(alignment: .top, spacing: 10) {
                VStack(alignment: .leading, spacing: 6) {
                    Text("Local (AudioEngine)")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    Text("seq: #\(vm.localQST1.seq)\(vm.localQST1.lastIsFinal ? " FINAL" : "")")
                        .font(.caption.monospaced())
                    Text("glitch: \(vm.localQST1.health.maxGlitchMs) ms")
                        .font(.caption.monospaced())
                    Text("drops: \(vm.localQST1.health.uplinkDrops)")
                        .font(.caption.monospaced())
                    if vm.localQST1.tracks.isEmpty {
                        Text("rx tracks: 0")
                            .font(.caption2.monospaced())
                            .foregroundStyle(.tertiary)
                    } else {
                        ForEach(vm.localQST1.tracks, id: \.trackID) { tr in
                            VStack(alignment: .leading, spacing: 1) {
                                Text("rx#\(tr.trackID) buf \(tr.bufferMs)ms")
                                    .font(.caption2.monospaced().weight(.semibold))
                                Text("play \(tr.playedMs)ms · plc \(tr.concealedMs)ms")
                                    .font(.caption2.monospaced())
                                    .foregroundStyle(.secondary)
                                Text("lost \(tr.packetsLost) · rec \(tr.packetsRecovered)")
                                    .font(.caption2.monospaced())
                                    .foregroundStyle(.secondary)
                            }
                        }
                    }
                }
                .frame(maxWidth: .infinity, alignment: .leading)
                .padding(10)
                .background(Color(.tertiarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 8))

                VStack(alignment: .leading, spacing: 6) {
                    Text("SFU Reported (last_qst1)")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    if let sfu = vm.sfuSelfQST1 {
                        if let seq = sfu.seq {
                            Text("seq: #\(seq)\(sfu.isFinal == true ? " FINAL" : "")")
                                .font(.caption.monospaced())
                        }
                        if let g = sfu.maxGlitchMs {
                            Text("glitch: \(g) ms")
                                .font(.caption.monospaced())
                        }
                        if let d = sfu.uplinkDrops {
                            Text("drops: \(d)")
                                .font(.caption.monospaced())
                        }
                        if let tc = sfu.trackCount {
                            Text("rx tracks: \(tc)")
                                .font(.caption.monospaced())
                        }
                        if sfu.seq == nil && sfu.maxGlitchMs == nil {
                            Text(sfu.rawSummary)
                                .font(.caption2.monospaced())
                                .foregroundStyle(.secondary)
                                .lineLimit(5)
                        }
                    } else {
                        Text("Waiting for SFU /status…")
                            .font(.caption2)
                            .foregroundStyle(.tertiary)
                    }
                }
                .frame(maxWidth: .infinity, alignment: .leading)
                .padding(10)
                .background(Color(.tertiarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 8))
            }
        }
    }

    // MARK: - 8. Custom Events & Protocol Timeline Card

    private var customEventsAndTimelineCard: some View {
        CardContainer(title: "Custom Events & Protocol Timeline", systemImage: "text.bubble.fill") {
            VStack(alignment: .leading, spacing: 12) {
                HStack(spacing: 8) {
                    TextField("Message Aria (chat.message)...", text: $vm.chatDraft)
                        .textFieldStyle(.roundedBorder)
                        .submitLabel(.send)
                        .onSubmit {
                            Task { await vm.sendChatMessage() }
                        }
                    Button("Send") {
                        Task { await vm.sendChatMessage() }
                    }
                    .buttonStyle(.borderedProminent)
                    .disabled(vm.fsmState != .attached || vm.chatDraft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
                }

                HStack(spacing: 8) {
                    Text("Unreliable Reaction:")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                    ForEach(["🔥", "👏", "🎉", "❤️"], id: \.self) { emoji in
                        Button(emoji) {
                            vm.sendReactionBurst(emoji)
                        }
                        .buttonStyle(.bordered)
                        .disabled(vm.fsmState != .attached)
                    }
                    Spacer()
                }

                Button {
                    Task { await vm.sendLargeEvent48KiB() }
                } label: {
                    Label("Send Large (48 KiB)", systemImage: "shippingbox.fill")
                        .frame(maxWidth: .infinity)
                }
                .buttonStyle(.bordered)
                .disabled(vm.fsmState != .attached)

                Divider()

                HStack {
                    Text("Timeline (\(vm.timeline.count)/100)")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    Spacer()
                    Button("Clear") {
                        vm.clearTimeline()
                    }
                    .font(.caption)
                    .disabled(vm.timeline.isEmpty)
                }

                if vm.timeline.isEmpty {
                    Text("No protocol events yet.")
                        .font(.caption)
                        .foregroundStyle(.tertiary)
                        .padding(.vertical, 8)
                } else {
                    ScrollView {
                        LazyVStack(alignment: .leading, spacing: 6) {
                            ForEach(vm.timeline) { entry in
                                HStack(alignment: .top, spacing: 8) {
                                    Text(entry.timestamp.formatted(.dateTime.hour().minute().second()))
                                        .font(.caption2.monospacedDigit())
                                        .foregroundStyle(.tertiary)
                                    StatusPill(text: entry.category.label, tint: entry.category.tint)
                                    VStack(alignment: .leading, spacing: 1) {
                                        Text(entry.title)
                                            .font(.caption.weight(.semibold))
                                        if !entry.detail.isEmpty {
                                            Text(entry.detail)
                                                .font(.caption2.monospaced())
                                                .foregroundStyle(.secondary)
                                                .lineLimit(3)
                                        }
                                    }
                                    Spacer(minLength: 0)
                                }
                                .padding(.vertical, 3)
                            }
                        }
                    }
                    .frame(maxHeight: 260)
                }
            }
        }
    }

    private func shortSessionLabel(_ sid: String) -> String {
        guard !sid.isEmpty else { return "None" }
        if let match = vm.participants.first(where: { $0.sessionID == sid }) {
            return "\(match.displayName) (\(sid.prefix(8)))"
        }
        return String(sid.prefix(12))
    }
}

// MARK: - Reusable Subviews

private struct CardContainer<Content: View>: View {
    let title: String
    let systemImage: String
    @ViewBuilder let content: Content

    var body: some View {
        VStack(alignment: .leading, spacing: 12) {
            Label(title, systemImage: systemImage)
                .font(.headline)
            content
        }
        .padding(14)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(Color(.secondarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 14))
    }
}

private struct BannerCard: View {
    let text: String
    let tint: Color
    let systemImage: String
    let onDismiss: () -> Void

    var body: some View {
        HStack(alignment: .top, spacing: 10) {
            Image(systemName: systemImage)
                .foregroundStyle(tint)
            Text(text)
                .font(.caption.weight(.medium))
                .frame(maxWidth: .infinity, alignment: .leading)
            Button(action: onDismiss) {
                Image(systemName: "xmark")
                    .font(.caption2.weight(.bold))
                    .foregroundStyle(.secondary)
            }
        }
        .padding(12)
        .background(tint.opacity(0.12), in: RoundedRectangle(cornerRadius: 12))
        .overlay(
            RoundedRectangle(cornerRadius: 12)
                .strokeBorder(tint.opacity(0.35), lineWidth: 1)
        )
    }
}

private struct MetricTile: View {
    let label: String
    let value: String
    var tint: Color = .primary

    var body: some View {
        VStack(alignment: .leading, spacing: 2) {
            Text(label)
                .font(.caption2)
                .foregroundStyle(.secondary)
            Text(value)
                .font(.caption.weight(.semibold).monospaced())
                .foregroundStyle(tint)
                .lineLimit(1)
                .minimumScaleFactor(0.8)
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .padding(8)
        .background(Color(.tertiarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 8))
    }
}

private struct StatusPill: View {
    let text: String
    let tint: Color

    var body: some View {
        Text(text)
            .font(.system(size: 10, weight: .bold, design: .rounded))
            .padding(.horizontal, 6)
            .padding(.vertical, 2)
            .foregroundStyle(tint)
            .background(tint.opacity(0.15), in: Capsule())
    }
}

private struct LabeledField: View {
    let title: String
    @Binding var text: String
    let placeholder: String

    var body: some View {
        VStack(alignment: .leading, spacing: 3) {
            Text(title)
                .font(.caption2)
                .foregroundStyle(.secondary)
            TextField(placeholder, text: $text)
                .textFieldStyle(.roundedBorder)
                .textInputAutocapitalization(.never)
                .autocorrectionDisabled()
                .font(.caption.monospaced())
        }
    }
}

private struct ParticipantRow: View {
    let participant: CallParticipant
    let isSelected: Bool

    var body: some View {
        let quality = QualityLevel.from(connQuality: participant.connQuality)
        HStack(spacing: 10) {
            ZStack(alignment: .topTrailing) {
                Circle()
                    .fill(participant.isSpeaking ? Color.green.opacity(0.2) : Color(.tertiarySystemGroupedBackground))
                    .frame(width: 40, height: 40)
                    .overlay(
                        Text(String(participant.displayName.prefix(1)).uppercased())
                            .font(.headline)
                            .foregroundStyle(participant.isSpeaking ? .green : .primary)
                    )
                    .overlay(
                        Circle()
                            .strokeBorder(participant.isSpeaking ? Color.green : Color.clear, lineWidth: 2.5)
                    )
                if participant.isDominantSpeaker {
                    Image(systemName: "crown.fill")
                        .font(.system(size: 11))
                        .foregroundStyle(.yellow)
                        .offset(x: 4, y: -4)
                }
            }

            VStack(alignment: .leading, spacing: 4) {
                HStack(spacing: 5) {
                    Text(participant.displayName)
                        .font(.subheadline.weight(.semibold))
                        .lineLimit(1)
                    if participant.isSelf {
                        StatusPill(text: "YOU", tint: .blue)
                    }
                    if participant.isPinned {
                        StatusPill(text: "PINNED", tint: .orange)
                    }
                    if participant.backstage {
                        StatusPill(text: "BACKSTAGE", tint: .purple)
                    }
                    if participant.isMuted {
                        Image(systemName: "mic.slash.fill")
                            .font(.caption2)
                            .foregroundStyle(.red)
                    }
                }

                HStack(spacing: 6) {
                    ForEach(participant.roles, id: \.self) { role in
                        StatusPill(text: role.uppercased(), tint: .secondary)
                    }
                    if let node = participant.nodeName {
                        Text(node)
                            .font(.caption2.monospaced())
                            .foregroundStyle(.secondary)
                    }
                    if let tr = participant.transportName {
                        Text(tr.uppercased())
                            .font(.caption2.monospaced())
                            .foregroundStyle(.secondary)
                    }
                }

                // 5-bit audio meter (0...31)
                HStack(spacing: 6) {
                    ProgressView(value: Double(min(participant.audioLevel, 31)), total: 31.0)
                        .tint(participant.isSpeaking ? .green : .secondary)
                    Text("\(participant.audioLevel)/31")
                        .font(.caption2.monospacedDigit())
                        .foregroundStyle(.secondary)
                        .frame(width: 34, alignment: .trailing)
                }
            }

            VStack(alignment: .trailing, spacing: 4) {
                StatusPill(text: quality.label.uppercased(), tint: quality.tint)
                Text("#\(participant.participantID)")
                    .font(.caption2.monospacedDigit())
                    .foregroundStyle(.tertiary)
            }
        }
        .padding(10)
        .background(
            isSelected ? Color.accentColor.opacity(0.08) : Color(.tertiarySystemGroupedBackground),
            in: RoundedRectangle(cornerRadius: 10)
        )
        .overlay(
            RoundedRectangle(cornerRadius: 10)
                .strokeBorder(isSelected ? Color.accentColor.opacity(0.45) : Color.clear, lineWidth: 1.5)
        )
    }
}
