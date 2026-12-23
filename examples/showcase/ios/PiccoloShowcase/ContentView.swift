import PiccoloRTC
import SwiftUI

struct ContentView: View {
    @State private var vm = ShowcaseViewModel()
    @State private var logExpanded = false

    var body: some View {
        NavigationStack {
            ScrollView {
                VStack(spacing: 14) {
                    callHeaderCard
                    participantsCard
                    clusterCard
                    chatAndEventsCard
                    protocolLogCard
                }
                .padding()
            }
            .background(Color(.systemGroupedBackground))
            .navigationTitle("PiccoloRTC")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .topBarTrailing) {
                    HStack(spacing: 5) {
                        Circle()
                            .fill(vm.controlReachable ? Color.green : Color.red)
                            .frame(width: 8, height: 8)
                        Text(vm.controlReachable ? "SFU Ready" : "Offline")
                            .font(.caption.weight(.medium))
                            .foregroundStyle(.secondary)
                    }
                }
            }
        }
        .onAppear { vm.startStatusPolling() }
        .onDisappear { vm.stopStatusPolling() }
    }

    // MARK: - 1. Call Header Card

    private var callHeaderCard: some View {
        Card {
            HStack(spacing: 8) {
                Circle().fill(vm.fsmState.tint).frame(width: 10, height: 10)
                Text(vm.statusSummary)
                    .font(.subheadline.weight(.semibold).monospaced())
                Spacer()
                if vm.isCallActive {
                    pill(vm.localUnderruns == 0 ? "0 underruns" : "\(vm.localUnderruns) underruns",
                         tint: vm.localUnderruns == 0 ? .green : .orange)
                }
            }

            HStack(spacing: 10) {
                statChip("Played", "\(vm.localPlayedMs / 1000)s")
                statChip("RTT", vm.sfuRTTMs.map { String(format: "%.1fms", $0) } ?? "—")
                statChip("Prewarms", "\(vm.continuity.prewarmsCompleted)")
                statChip("Mig", "\(vm.continuity.migrationsCompleted)")
                statChip("Dedup", "\(vm.continuity.uplinkDupsDeduped)")
            }

            if !vm.isCallActive {
                HStack(spacing: 10) {
                    TextField("Display name", text: $vm.displayName)
                        .textFieldStyle(.roundedBorder)
                        .autocorrectionDisabled()
                    Picker("Transport", selection: $vm.selectedTransportMode) {
                        ForEach(TransportChoice.allCases) { choice in
                            Text(choice.label).tag(choice)
                        }
                    }
                    .pickerStyle(.menu)
                }
            }

            HStack(spacing: 10) {
                Button {
                    Task {
                        if vm.isCallActive { await vm.leaveCall() }
                        else { await vm.joinCall() }
                    }
                } label: {
                    Label(vm.isCallActive ? "Leave" : (vm.isJoining ? "Joining…" : "Join Call"),
                          systemImage: vm.isCallActive ? "phone.down.fill" : "phone.fill")
                        .frame(maxWidth: .infinity)
                }
                .buttonStyle(.borderedProminent)
                .tint(vm.isCallActive ? .red : .blue)
                .disabled(vm.isJoining)

                if vm.isCallActive {
                    Button {
                        Task { await vm.handleMicButton() }
                    } label: {
                        Label(micLabel, systemImage: micIcon)
                    }
                    .buttonStyle(.borderedProminent)
                    .tint(micTint)

                    Button {
                        vm.triggerNetworkChanged()
                    } label: {
                        Image(systemName: "arrow.triangle.2.circlepath")
                    }
                    .buttonStyle(.bordered)
                    .accessibilityLabel("Network Switch")
                }
            }

            if let err = vm.errorBanner {
                Text(err)
                    .font(.caption)
                    .foregroundStyle(.red)
                    .frame(maxWidth: .infinity, alignment: .leading)
            }
        }
    }

    private var micLabel: String {
        if !vm.canPublishAudio { return vm.isSelfPermissionPending ? "Approve" : "Req Mic" }
        return vm.isMicMuted ? "Unmute" : "Mute"
    }

    private var micIcon: String {
        if !vm.canPublishAudio { return vm.isSelfPermissionPending ? "checkmark.circle.fill" : "hand.raised.fill" }
        return vm.isMicMuted ? "mic.slash.fill" : "mic.fill"
    }

    private var micTint: Color {
        if !vm.canPublishAudio { return vm.isSelfPermissionPending ? .orange : .secondary }
        return vm.isMicMuted ? .orange : .green
    }

    // MARK: - 2. Participants

    private var participantsCard: some View {
        Card {
            HStack {
                Text("Participants")
                    .font(.headline)
                Spacer()
                Text("\(vm.participants.count) online")
                    .font(.caption.monospacedDigit())
                    .foregroundStyle(.secondary)
            }

            if vm.participants.isEmpty {
                Text("No active participants")
                    .font(.subheadline)
                    .foregroundStyle(.secondary)
                    .frame(maxWidth: .infinity, alignment: .leading)
            } else {
                ForEach(vm.participants) { p in
                    participantRow(p)
                    if p.id != vm.participants.last?.id { Divider() }
                }
            }
        }
    }

    private func participantRow(_ p: CallParticipant) -> some View {
        HStack(spacing: 10) {
            ZStack {
                Circle()
                    .fill(p.isAria ? Color.purple.opacity(0.2) : (p.isSelf ? Color.blue.opacity(0.2) : Color.teal.opacity(0.2)))
                    .frame(width: 34, height: 34)
                Text(String(p.displayName.prefix(1)).uppercased())
                    .font(.subheadline.weight(.bold))
                    .foregroundStyle(p.isAria ? .purple : (p.isSelf ? .blue : .teal))
            }
            .overlay(Circle().stroke(p.isSpeaking ? Color.green : Color.clear, lineWidth: 2))

            VStack(alignment: .leading, spacing: 2) {
                HStack(spacing: 4) {
                    Text(p.displayName).font(.subheadline.weight(.medium)).lineLimit(1)
                    if p.isSelf { pill("You", tint: .blue) }
                    if p.isMuted { pill("muted", tint: .orange) }
                    if p.isPinned { pill("pinned", tint: .indigo) }
                    if p.backstage { pill("backstage", tint: .purple) }
                }
                let rtt = p.rttMs.map { String(format: " · %.0fms", $0) } ?? ""
                Text("\(p.node) · \(p.transport) · g\(p.generation)\(rtt)")
                    .font(.caption2.monospaced())
                    .foregroundStyle(.secondary)
            }

            Spacer(minLength: 4)

            if p.hasPendingPermission {
                Button("Approve") { Task { await vm.decidePermission(sessionID: p.sessionID, approve: true) } }
                    .buttonStyle(.borderedProminent)
                    .tint(.green)
                    .controlSize(.mini)
                Button("Deny") { Task { await vm.decidePermission(sessionID: p.sessionID, approve: false) } }
                    .buttonStyle(.bordered)
                    .tint(.red)
                    .controlSize(.mini)
            }

            Menu {
                Button(p.isMuted ? "Unmute" : "Mute") {
                    Task { await vm.moderate(sessionID: p.sessionID, action: p.isMuted ? "unmute" : "mute") }
                }
                Button(p.isPinned ? "Unpin" : "Pin") {
                    Task { await vm.moderate(sessionID: p.sessionID, action: p.isPinned ? "unpin" : "pin") }
                }
                Button(p.backstage ? "Move to Stage" : "Send Backstage") {
                    Task { await vm.moderate(sessionID: p.sessionID, action: p.backstage ? "backstage_off" : "backstage_on") }
                }
                if !p.isSelf {
                    Divider()
                    Button("Kick", role: .destructive) {
                        Task { await vm.moderate(sessionID: p.sessionID, action: "kick") }
                    }
                }
            } label: {
                Image(systemName: "ellipsis.circle")
                    .font(.body)
                    .foregroundStyle(.secondary)
            }
        }
    }

    // MARK: - 3. 3-Node SFU Cluster & Quality

    private var clusterCard: some View {
        Card {
            HStack {
                Text("SFU Cluster")
                    .font(.headline)
                Spacer()
                Picker("Migrate via", selection: $vm.migrationTransport) {
                    ForEach(TransportChoice.migrationChoices) { choice in
                        Text(choice.label).tag(choice)
                    }
                }
                .pickerStyle(.segmented)
                .frame(width: 155)
            }

            let nodes = vm.controlNodes
            if nodes.isEmpty {
                Text("Waiting for SFU nodes…").font(.caption).foregroundStyle(.secondary)
            } else {
                ForEach(nodes) { node in
                    let isCurrent = vm.isCallActive && vm.activeNode == node.id
                    HStack(spacing: 8) {
                        Text(node.id)
                            .font(.subheadline.weight(.semibold).monospaced())
                        pill(isCurrent ? "Active · \(node.sessionCount)" : "\(node.sessionCount) sess",
                             tint: isCurrent ? .green : .secondary)
                        Spacer()
                        Button(isCurrent ? "Current" : "Migrate") {
                            Task { await vm.migrateSelf(to: node.id) }
                        }
                        .buttonStyle(.bordered)
                        .controlSize(.small)
                        .disabled(!vm.isCallActive || isCurrent)

                        Button("Drain") {
                            Task { await vm.drain(node: node.id) }
                        }
                        .buttonStyle(.bordered)
                        .controlSize(.small)
                        .disabled(node.sessionCount == 0)
                    }
                    .padding(8)
                    .background(isCurrent ? Color.green.opacity(0.08) : Color(.tertiarySystemGroupedBackground))
                    .clipShape(RoundedRectangle(cornerRadius: 10))
                }
            }

            Picker("Quality", selection: Binding(
                get: { vm.qualityOverride },
                set: { level in Task { await vm.setQualityOverride(level) } }
            )) {
                ForEach(QualityLevel.allCases) { q in
                    Text(q.label).tag(q)
                }
            }
            .pickerStyle(.segmented)
            .disabled(!vm.controlReachable)
        }
    }

    // MARK: - 4. Live Chat & Events

    private var chatAndEventsCard: some View {
        Card {
            HStack {
                Text("Live Chat & Events")
                    .font(.headline)
                Spacer()
                if let rx = vm.lastReaction {
                    pill(rx, tint: .orange)
                }
            }

            if vm.chatMessages.isEmpty {
                Text("Send a message to talk with Web peers and Aria.")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .padding(.vertical, 6)
            } else {
                ScrollView {
                    VStack(alignment: .leading, spacing: 6) {
                        ForEach(vm.chatMessages) { msg in
                            VStack(alignment: msg.kind == .selfUser ? .trailing : .leading, spacing: 2) {
                                Text(msg.author)
                                    .font(.caption2.weight(.semibold))
                                    .foregroundStyle(.secondary)
                                Text(msg.text)
                                    .font(.subheadline)
                                    .padding(.horizontal, 10)
                                    .padding(.vertical, 6)
                                    .background(msg.kind == .selfUser ? Color.blue.opacity(0.18) : (msg.kind == .aria ? Color.purple.opacity(0.16) : Color(.tertiarySystemGroupedBackground)))
                                    .clipShape(RoundedRectangle(cornerRadius: 10))
                            }
                            .frame(maxWidth: .infinity, alignment: msg.kind == .selfUser ? .trailing : .leading)
                        }
                    }
                }
                .frame(maxHeight: 170)
            }

            HStack(spacing: 8) {
                TextField("Message Web & Aria…", text: $vm.chatDraft)
                    .textFieldStyle(.roundedBorder)
                    .disabled(!vm.isCallActive)
                    .onSubmit { Task { await vm.sendChatMessage() } }
                Button("Send") { Task { await vm.sendChatMessage() } }
                    .buttonStyle(.borderedProminent)
                    .controlSize(.small)
                    .disabled(!vm.isCallActive || vm.chatDraft.trimmingCharacters(in: .whitespaces).isEmpty)
            }

            HStack(spacing: 8) {
                ForEach(["🔥", "🎉", "👏"], id: \.self) { emoji in
                    Button(emoji) { vm.sendReactionBurst(emoji) }
                        .buttonStyle(.bordered)
                        .controlSize(.small)
                        .disabled(!vm.isCallActive)
                }
                Spacer()
                if let st = vm.largeEventStatus {
                    pill(st, tint: st == "failed" ? .red : .green)
                }
                Button("48 KiB") { Task { await vm.sendLargeEvent48KiB() } }
                    .buttonStyle(.bordered)
                    .controlSize(.small)
                    .disabled(!vm.isCallActive)
            }
        }
    }

    // MARK: - 5. Collapsible Protocol Log

    private var protocolLogCard: some View {
        Card {
            DisclosureGroup("Protocol Log (\(vm.timeline.count))", isExpanded: $logExpanded) {
                VStack(alignment: .leading, spacing: 6) {
                    if !vm.timeline.isEmpty {
                        HStack {
                            Spacer()
                            Button("Clear") { vm.clearTimeline() }
                                .font(.caption)
                        }
                    }
                    ForEach(vm.timeline) { entry in
                        HStack(alignment: .top, spacing: 6) {
                            Text(entry.category.rawValue.uppercased())
                                .font(.system(size: 9, weight: .bold, design: .monospaced))
                                .foregroundStyle(entry.category.tint)
                                .frame(width: 46, alignment: .leading)
                            Text(entry.detail.isEmpty ? entry.title : "\(entry.title) — \(entry.detail)")
                                .font(.caption2.monospaced())
                                .foregroundStyle(.primary)
                                .frame(maxWidth: .infinity, alignment: .leading)
                        }
                    }
                }
                .padding(.top, 6)
            }
            .font(.subheadline.weight(.semibold))
        }
    }

    // MARK: - Helpers

    private func pill(_ text: String, tint: Color) -> some View {
        Text(text)
            .font(.caption2.weight(.semibold))
            .padding(.horizontal, 6)
            .padding(.vertical, 2)
            .background(tint.opacity(0.14))
            .foregroundStyle(tint)
            .clipShape(Capsule())
    }

    private func statChip(_ label: String, _ value: String) -> some View {
        VStack(spacing: 1) {
            Text(value)
                .font(.caption.weight(.semibold).monospacedDigit())
            Text(label)
                .font(.system(size: 9))
                .foregroundStyle(.secondary)
        }
        .frame(maxWidth: .infinity)
    }
}

private struct Card<Content: View>: View {
    @ViewBuilder let content: Content
    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            content
        }
        .padding(12)
        .background(Color(.secondarySystemGroupedBackground))
        .clipShape(RoundedRectangle(cornerRadius: 14))
    }
}
