import PiccoloRTC
import SwiftUI

struct ContentView: View {
    @State private var vm = ShowcaseViewModel()
    @State private var showCluster = false
    @State private var showLogs = false

    var body: some View {
        NavigationStack {
            VStack(spacing: 12) {
                callBar
                participantsCard
                chatCard
            }
            .padding()
            .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .top)
            .background(Color(.systemGroupedBackground))
            .navigationTitle("PiccoloRTC")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .topBarLeading) {
                    Circle().fill(vm.controlReachable ? .green : .red).frame(width: 9, height: 9)
                }
                ToolbarItem(placement: .topBarTrailing) {
                    Button { showCluster = true } label: {
                        Label(vm.isActive ? vm.activeNode : "SFU", systemImage: "server.rack")
                    }
                }
            }
            .sheet(isPresented: $showCluster) { clusterSheet }
        }
        .onAppear { vm.startPolling() }
        .onDisappear { vm.stopPolling() }
    }

    private var callBar: some View {
        Card {
            HStack(spacing: 8) {
                Circle().fill(vm.fsmState.tint).frame(width: 9, height: 9)
                Text(vm.statusPill).font(.subheadline.weight(.semibold).monospaced())
                Spacer()
                if vm.isActive {
                    pill(vm.underruns == 0 ? "0 underruns" : "\(vm.underruns) underruns",
                         vm.underruns == 0 ? .green : .orange)
                } else {
                    Text(vm.controlReachable ? "SFU Ready" : "Offline").font(.caption).foregroundStyle(.secondary)
                }
            }
            if !vm.isActive {
                HStack(spacing: 8) {
                    TextField("Display name", text: $vm.displayName).textFieldStyle(.roundedBorder).autocorrectionDisabled()
                    Picker("Transport", selection: $vm.transportMode) {
                        ForEach(TransportChoice.allCases) { Text($0.label).tag($0) }
                    }
                }
            }
            HStack(spacing: 8) {
                Button {
                    Task { if vm.isActive { await vm.leaveCall() } else { await vm.joinCall() } }
                } label: {
                    Label(vm.isActive ? "Leave" : (vm.isJoining ? "Joining…" : "Join Call"),
                          systemImage: vm.isActive ? "phone.down.fill" : "phone.fill")
                        .frame(maxWidth: .infinity)
                }
                .buttonStyle(.borderedProminent)
                .tint(vm.isActive ? .red : .blue)
                .disabled(vm.isJoining)

                if vm.isActive {
                    Button { Task { await vm.toggleMic() } } label: {
                        Label(!vm.canPublishAudio ? (vm.selfPending ? "Approve" : "Req Mic") : (vm.isMicMuted ? "Unmute" : "Mute"),
                              systemImage: !vm.canPublishAudio ? (vm.selfPending ? "checkmark.circle.fill" : "hand.raised.fill") : (vm.isMicMuted ? "mic.slash.fill" : "mic.fill"))
                    }
                    .buttonStyle(.borderedProminent)
                    .tint(!vm.canPublishAudio ? (vm.selfPending ? .orange : .secondary) : (vm.isMicMuted ? .orange : .green))

                    Button { vm.networkSwitch() } label: { Image(systemName: "arrow.triangle.2.circlepath") }
                        .buttonStyle(.bordered)
                }
            }
            if let err = vm.errorBanner {
                Text(err).font(.caption).foregroundStyle(.red)
            }
        }
    }

    private var participantsCard: some View {
        Card {
            HStack {
                Text("Participants").font(.headline)
                Spacer()
                Text("\(vm.participants.count) online").font(.caption.monospacedDigit()).foregroundStyle(.secondary)
            }
            if vm.participants.isEmpty {
                Text("No active participants").font(.subheadline).foregroundStyle(.secondary)
            } else {
                ForEach(vm.participants) { p in
                    HStack(spacing: 10) {
                        Text(String(p.name.prefix(1)).uppercased())
                            .font(.subheadline.weight(.bold))
                            .foregroundStyle(p.isAria ? .purple : (p.isSelf ? .blue : .teal))
                            .frame(width: 32, height: 32)
                            .background((p.isAria ? Color.purple : (p.isSelf ? .blue : .teal)).opacity(0.18), in: Circle())
                            .overlay(Circle().stroke(p.isSpeaking ? .green : .clear, lineWidth: 2))
                        VStack(alignment: .leading, spacing: 1) {
                            HStack(spacing: 4) {
                                Text(p.name).font(.subheadline.weight(.medium)).lineLimit(1)
                                if p.isSelf { pill("You", .blue) }
                                if p.isMuted { pill("muted", .orange) }
                                if p.isPinned { pill("pin", .indigo) }
                                if p.backstage { pill("back", .purple) }
                            }
                            Text("\(p.node) · \(p.transport) · g\(p.generation)\(p.rttMs.map { String(format: " · %.0fms", $0) } ?? "")")
                                .font(.caption2.monospaced()).foregroundStyle(.secondary)
                        }
                        Spacer()
                        if p.hasPendingPerm {
                            Button("Approve") { Task { await vm.decidePerm(p.sessionId, approve: true) } }
                                .buttonStyle(.borderedProminent).tint(.green).controlSize(.mini)
                            Button("Deny") { Task { await vm.decidePerm(p.sessionId, approve: false) } }
                                .buttonStyle(.bordered).tint(.red).controlSize(.mini)
                        }
                        Menu {
                            Button(p.isMuted ? "Unmute" : "Mute") { Task { await vm.moderate(p.sessionId, p.isMuted ? "unmute" : "mute") } }
                            Button(p.isPinned ? "Unpin" : "Pin") { Task { await vm.moderate(p.sessionId, p.isPinned ? "unpin" : "pin") } }
                            Button(p.backstage ? "Stage" : "Backstage") { Task { await vm.moderate(p.sessionId, p.backstage ? "backstage_off" : "backstage_on") } }
                            if !p.isSelf { Divider(); Button("Kick", role: .destructive) { Task { await vm.moderate(p.sessionId, "kick") } } }
                        } label: { Image(systemName: "ellipsis.circle").foregroundStyle(.secondary) }
                    }
                }
            }
        }
    }

    private var chatCard: some View {
        Card {
            HStack {
                Text("Live Chat").font(.headline)
                Spacer()
                if let rx = vm.lastReaction { pill(rx, .orange) }
            }
            ScrollView {
                VStack(alignment: .leading, spacing: 6) {
                    if vm.chat.isEmpty {
                        Text("Talk & chat with Web peers and Aria.").font(.caption).foregroundStyle(.secondary)
                    }
                    ForEach(vm.chat) { m in
                        VStack(alignment: m.kind == .selfUser ? .trailing : .leading, spacing: 2) {
                            Text(m.author).font(.caption2.weight(.semibold)).foregroundStyle(.secondary)
                            Text(m.text).font(.subheadline)
                                .padding(.horizontal, 10).padding(.vertical, 6)
                                .background(m.kind == .selfUser ? Color.blue.opacity(0.18) : (m.kind == .aria ? Color.purple.opacity(0.16) : Color(.tertiarySystemGroupedBackground)),
                                            in: RoundedRectangle(cornerRadius: 10))
                        }
                        .frame(maxWidth: .infinity, alignment: m.kind == .selfUser ? .trailing : .leading)
                    }
                }
                .frame(maxWidth: .infinity, alignment: .leading)
            }
            .frame(maxHeight: .infinity)
            HStack(spacing: 8) {
                TextField("Message Web & Aria…", text: $vm.chatDraft).textFieldStyle(.roundedBorder)
                    .disabled(!vm.isActive).onSubmit { Task { await vm.sendChat() } }
                Button("Send") { Task { await vm.sendChat() } }
                    .buttonStyle(.borderedProminent).controlSize(.small)
                    .disabled(!vm.isActive || vm.chatDraft.trimmingCharacters(in: .whitespaces).isEmpty)
            }
            HStack(spacing: 6) {
                ForEach(["🔥", "🎉", "👏"], id: \.self) { e in
                    Button(e) { vm.sendReaction(e) }.buttonStyle(.bordered).controlSize(.small).disabled(!vm.isActive)
                }
                Spacer()
                if let st = vm.largeEvStatus { pill(st, st == "failed" ? .red : .green) }
                Button("48 KiB") { Task { await vm.sendLarge48KiB() } }
                    .buttonStyle(.bordered).controlSize(.small).disabled(!vm.isActive)
            }
        }
    }

    private var clusterSheet: some View {
        NavigationStack {
            ScrollView {
                VStack(spacing: 12) {
                    Card {
                        HStack {
                            stat("Played", "\(vm.playedMs / 1000)s")
                            stat("RTT", vm.sfuRttMs.map { String(format: "%.1fms", $0) } ?? "—")
                            stat("Prewarms", "\(vm.continuity.prewarmsCompleted)")
                            stat("Mig", "\(vm.continuity.migrationsCompleted)")
                            stat("Dedup", "\(vm.continuity.uplinkDupsDeduped)")
                        }
                    }
                    Card {
                        HStack {
                            Text("Nodes").font(.headline); Spacer()
                            Picker("Via", selection: $vm.migrateVia) {
                                ForEach(TransportChoice.migrationChoices) { Text($0.label).tag($0) }
                            }.pickerStyle(.segmented).frame(width: 155)
                        }
                        ForEach(vm.nodes) { n in
                            let cur = vm.isActive && vm.activeNode == n.id
                            HStack {
                                Text(n.id).font(.subheadline.weight(.semibold).monospaced())
                                pill(cur ? "Active · \(n.sessionCount ?? 0)" : "\(n.sessionCount ?? 0) sess", cur ? .green : .secondary)
                                Spacer()
                                Button(cur ? "Current" : "Migrate") { Task { await vm.migrate(to: n.id) } }
                                    .buttonStyle(.bordered).controlSize(.small).disabled(!vm.isActive || cur)
                                Button("Drain") { Task { await vm.drain(n.id) } }
                                    .buttonStyle(.bordered).controlSize(.small).disabled((n.sessionCount ?? 0) == 0)
                            }
                        }
                        Picker("Quality", selection: Binding(get: { vm.quality }, set: { q in Task { await vm.setQuality(q) } })) {
                            ForEach(QualityLevel.allCases) { Text($0.label).tag($0) }
                        }.pickerStyle(.segmented).disabled(!vm.controlReachable)
                    }
                    Card {
                        DisclosureGroup("Protocol Log (\(vm.logs.count))", isExpanded: $showLogs) {
                            ForEach(vm.logs) { e in
                                HStack(alignment: .top, spacing: 6) {
                                    Text(e.tag).font(.system(size: 9, weight: .bold, design: .monospaced))
                                        .foregroundStyle(e.tint).frame(width: 44, alignment: .leading)
                                    Text(e.text).font(.caption2.monospaced()).frame(maxWidth: .infinity, alignment: .leading)
                                }
                            }
                        }.font(.subheadline.weight(.semibold))
                    }
                }.padding()
            }
            .background(Color(.systemGroupedBackground))
            .navigationTitle("SFU Cluster")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .confirmationAction) { Button("Done") { showCluster = false } } }
        }
    }

    private func pill(_ text: String, _ tint: Color) -> some View {
        Text(text).font(.caption2.weight(.semibold)).padding(.horizontal, 6).padding(.vertical, 2)
            .background(tint.opacity(0.14), in: Capsule()).foregroundStyle(tint)
    }

    private func stat(_ label: String, _ value: String) -> some View {
        VStack(spacing: 1) {
            Text(value).font(.caption.weight(.semibold).monospacedDigit())
            Text(label).font(.system(size: 9)).foregroundStyle(.secondary)
        }.frame(maxWidth: .infinity)
    }
}

private struct Card<Content: View>: View {
    @ViewBuilder let content: Content
    var body: some View {
        VStack(alignment: .leading, spacing: 10) { content }
            .padding(12).frame(maxWidth: .infinity, alignment: .leading)
            .background(Color(.secondarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 14))
    }
}
