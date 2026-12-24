import PiccoloRTC
import SwiftUI

struct ContentView: View {
    @StateObject private var vm = ShowcaseViewModel()
    @State private var showCluster = false
    @State private var showLogs = true

    var body: some View {
        NavigationView {
            Group {
                if vm.isActive {
                    callView
                } else {
                    joinView
                }
            }
            .padding()
            .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: vm.isActive ? .top : .center)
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
        .navigationViewStyle(.stack)
        .onAppear { vm.startPolling() }
        .onDisappear { vm.stopPolling() }
    }

    private var joinView: some View {
        Card {
            HStack {
                Circle().fill(vm.controlReachable ? .green : .red).frame(width: 9, height: 9)
                Text(vm.controlReachable ? "SFU Cluster Ready" : "SFU Offline")
                    .font(.subheadline.weight(.semibold))
                Spacer()
                Text("\(vm.sessions.count) online")
                    .font(.caption.monospacedDigit()).foregroundStyle(.secondary)
            }
            TextField("Display name", text: $vm.displayName)
                .textFieldStyle(.roundedBorder)
                .autocorrectionDisabled()
            Picker("Transport", selection: $vm.transportMode) {
                ForEach(TransportChoice.joinChoices) { Text($0.label).tag($0) }
            }
            .pickerStyle(.segmented)
            if !TransportChoice.supportsQUIC {
                Text("QUIC requires iOS 16+; Auto uses TCP/WSS.")
                    .font(.caption2)
                    .foregroundStyle(.secondary)
            }
            Toggle("Join listen-only (test Raise Hand)", isOn: $vm.listenOnly)
                .font(.caption)
            Button {
                Task { await vm.joinCall() }
            } label: {
                Label(vm.isJoining ? "Joining…" : "Join Call", systemImage: "phone.fill")
                    .frame(maxWidth: .infinity)
                    .padding(.vertical, 4)
            }
            .buttonStyle(.borderedProminent)
            .tint(.blue)
            .disabled(vm.isJoining)
            if let err = vm.errorBanner {
                Text(err).font(.caption).foregroundStyle(.red)
            }
            Text("Browser: http://127.0.0.1:14546")
                .font(.caption2.monospaced())
                .foregroundStyle(.secondary)
                .frame(maxWidth: .infinity, alignment: .center)
        }
        .frame(maxWidth: 420)
    }

    private var callView: some View {
        VStack(spacing: 10) {
            statusHeader
            telemetryCard
            participantsCard
            chatCard
            inlineLogCard
            callDock
        }
    }

    private var telemetryCard: some View {
        Card {
            HStack(spacing: 8) {
                stat("RTT", vm.displayRttMs.map { String(format: "%.1fms", $0) } ?? "—", .cyan)
                stat("JITTER", vm.jitterMs.map { String(format: "%.1fms", $0) } ?? "—", .orange)
                stat("RX", String(format: "%.1fk", vm.rxKbps), .green)
                stat("TX", String(format: "%.1fk", vm.txKbps), .cyan)
            }
            HStack(spacing: 8) {
                levelBar("RX", vm.rxLevel, .green)
                levelBar("TX", vm.txLevel, .cyan)
            }
        }
    }

    private var inlineLogCard: some View {
        Card {
            DisclosureGroup("Event Log (\(vm.logs.count))", isExpanded: $showLogs) {
                ScrollView {
                    LazyVStack(alignment: .leading, spacing: 3) {
                        ForEach(vm.logs.prefix(30)) { e in
                            HStack(alignment: .top, spacing: 5) {
                                Text(e.timestamp).font(.system(size: 8.5, design: .monospaced)).foregroundStyle(.tertiary)
                                Text(e.tag).font(.system(size: 9, weight: .bold, design: .monospaced))
                                    .foregroundStyle(e.tint).frame(width: 44, alignment: .leading)
                                Text(e.text).font(.caption2.monospaced()).frame(maxWidth: .infinity, alignment: .leading)
                            }
                        }
                    }
                }
                .frame(maxHeight: 96)
            }
            .font(.caption.weight(.semibold).monospaced())
        }
    }

    private var statusHeader: some View {
        HStack(spacing: 8) {
            Circle().fill(vm.fsmState.tint).frame(width: 9, height: 9)
            Text(vm.statusPill).font(.caption.weight(.semibold).monospaced())
            Spacer()
            pill(vm.underruns == 0 ? "0 underruns" : "\(vm.underruns) underruns",
                 vm.underruns == 0 ? .green : .orange)
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 8)
        .background(Color(.secondarySystemGroupedBackground), in: Capsule())
    }

    private var participantsCard: some View {
        Card {
            HStack {
                Text("Participants").font(.headline)
                Spacer()
                Text("\(vm.participants.count) online").font(.caption.monospacedDigit()).foregroundStyle(.secondary)
            }
            ScrollView {
                VStack(spacing: 8) {
                    if vm.participants.isEmpty {
                        Text("No active participants").font(.subheadline).foregroundStyle(.secondary)
                    } else {
                        ForEach(vm.participants) { p in
                            participantRow(p)
                        }
                    }
                }
            }
            .frame(maxHeight: 195)
        }
    }

    private func participantRow(_ p: CallParticipant) -> some View {
        VStack(alignment: .leading, spacing: 6) {
            HStack(spacing: 10) {
                Text(String(p.name.prefix(1)).uppercased())
                    .font(.subheadline.weight(.bold))
                    .foregroundStyle(p.isAria ? .purple : (p.isSelf ? .blue : .teal))
                    .frame(width: 34, height: 34)
                    .background((p.isAria ? Color.purple : (p.isSelf ? .blue : .teal)).opacity(0.18), in: Circle())
                    .overlay(Circle().stroke(p.isSpeaking ? .green : .clear, lineWidth: 2))
                VStack(alignment: .leading, spacing: 1) {
                    HStack(spacing: 4) {
                        Text(p.name).font(.subheadline.weight(.medium)).lineLimit(1)
                        if p.isSelf { pill("You", .blue) }
                        if p.isAria { pill("Bot", .purple) }
                        if p.isMuted { pill("muted", .orange) }
                        if p.isPinned { pill("pin", .indigo) }
                        if p.backstage { pill("back", .purple) }
                    }
                    Text("\(p.node) · \(p.transport) · g\(p.generation)\(p.rttMs.map { String(format: " · %.0fms", $0) } ?? "")")
                        .font(.caption2.monospaced()).foregroundStyle(.secondary)
                }
                Spacer()
                Menu {
                    Button(p.isMuted ? "Unmute" : "Mute") { Task { await vm.moderate(p.sessionId, p.isMuted ? "unmute" : "mute") } }
                    Button(p.isPinned ? "Unpin" : "Pin") { Task { await vm.moderate(p.sessionId, p.isPinned ? "unpin" : "pin") } }
                    Button(p.backstage ? "Stage" : "Backstage") { Task { await vm.moderate(p.sessionId, p.backstage ? "backstage_off" : "backstage_on") } }
                    Button("Drop Link", role: .destructive) { Task { await vm.dropLink() } }
                        .disabled(!p.isSelf)
                    let others = vm.nodes.filter { $0.id != p.node }
                    if !others.isEmpty {
                        Divider()
                        Menu("Migrate to") {
                            ForEach(others) { n in
                                Button(n.id) {
                                    let fallback = TransportChoice.supportsQUIC ? "quic" : "tcp"
                                    let tr = p.transport == "WSS" ? "wss" : (p.transport == "TCP" ? "tcp" : fallback)
                                    Task { await vm.migrate(sessionId: p.sessionId, to: n.id, transport: tr) }
                                }
                            }
                        }
                    }
                    if !p.isSelf {
                        Divider()
                        Button("Kick", role: .destructive) { Task { await vm.moderate(p.sessionId, "kick") } }
                    }
                } label: { Image(systemName: "ellipsis.circle").foregroundStyle(.secondary) }
            }
            if p.hasPendingPerm {
                HStack(spacing: 8) {
                    Text("Hand raised").font(.caption2.weight(.semibold)).foregroundStyle(.orange)
                    Spacer()
                    Button("Approve") { Task { await vm.decidePerm(p.sessionId, approve: true) } }
                        .buttonStyle(.borderedProminent).tint(.green).controlSize(.mini)
                    Button("Deny") { Task { await vm.decidePerm(p.sessionId, approve: false) } }
                        .buttonStyle(.bordered).tint(.red).controlSize(.mini)
                }
                .padding(.horizontal, 8).padding(.vertical, 5)
                .background(Color.orange.opacity(0.12), in: RoundedRectangle(cornerRadius: 8))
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
            ScrollViewReader { proxy in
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
                            .id(m.id)
                            .frame(maxWidth: .infinity, alignment: m.kind == .selfUser ? .trailing : .leading)
                        }
                    }
                    .frame(maxWidth: .infinity, alignment: .leading)
                }
                .frame(maxHeight: .infinity)
                .onChange(of: vm.chat.last?.id) { lastId in
                    if let lastId {
                        withAnimation(.easeOut(duration: 0.2)) { proxy.scrollTo(lastId, anchor: .bottom) }
                    }
                }
            }
            HStack(spacing: 8) {
                TextField("Message Web & Aria…", text: $vm.chatDraft).textFieldStyle(.roundedBorder)
                    .onSubmit { Task { await vm.sendChat() } }
                Button("Send") { Task { await vm.sendChat() } }
                    .buttonStyle(.borderedProminent).controlSize(.small)
                    .disabled(vm.chatDraft.trimmingCharacters(in: .whitespaces).isEmpty)
            }
            HStack(spacing: 6) {
                ForEach(["🔥", "🎉", "👏"], id: \.self) { e in
                    Button(e) { vm.sendReaction(e) }.buttonStyle(.bordered).controlSize(.small)
                }
                Spacer()
                if let st = vm.largeEvStatus { pill(st, st == "failed" ? .red : .green) }
                Button("48 KiB") { Task { await vm.sendLarge48KiB() } }
                    .buttonStyle(.bordered).controlSize(.small)
            }
        }
    }

    private var callDock: some View {
        VStack(spacing: 6) {
            if let err = vm.errorBanner {
                Text(err).font(.caption).foregroundStyle(.red).lineLimit(2)
            }
            HStack(spacing: 10) {
                Button { Task { await vm.toggleMic() } } label: {
                    Label(!vm.canPublishAudio ? (vm.selfPending ? "Hand Raised" : "Raise Hand") : (vm.isMicMuted ? "Unmute" : "Mute"),
                          systemImage: !vm.canPublishAudio ? (vm.selfPending ? "checkmark.circle.fill" : "hand.raised.fill") : (vm.isMicMuted ? "mic.slash.fill" : "mic.fill"))
                        .frame(maxWidth: .infinity)
                }
                .buttonStyle(.borderedProminent)
                .tint(!vm.canPublishAudio ? (vm.selfPending ? .orange : .secondary) : (vm.isMicMuted ? .orange : .green))

                Button { vm.toggleSpeaker() } label: {
                    Image(systemName: vm.isSpeakerOn ? "speaker.wave.2.fill" : "speaker.slash.fill")
                }
                .buttonStyle(.bordered)
                .tint(vm.isSpeakerOn ? .green : .orange)
                .accessibilityLabel(vm.isSpeakerOn ? "Speaker On" : "Speaker Off")

                Button { vm.networkSwitch() } label: {
                    Image(systemName: "arrow.triangle.2.circlepath")
                }
                .buttonStyle(.bordered)
                .accessibilityLabel("Handover")

                Button { Task { await vm.dropLink() } } label: {
                    Image(systemName: "bolt.slash.fill")
                }
                .buttonStyle(.bordered)
                .tint(.orange)
                .accessibilityLabel("Drop Link")

                Button { Task { await vm.leaveCall() } } label: {
                    Label("Leave", systemImage: "phone.down.fill")
                }
                .buttonStyle(.borderedProminent)
                .tint(.red)
            }
            .padding(10)
            .background(Color(.secondarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 16))
        }
    }

    private var clusterSheet: some View {
        NavigationView {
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
        .navigationViewStyle(.stack)
    }

    private func pill(_ text: String, _ tint: Color) -> some View {
        Text(text).font(.caption2.weight(.semibold)).padding(.horizontal, 6).padding(.vertical, 2)
            .background(tint.opacity(0.14), in: Capsule()).foregroundStyle(tint)
    }

    private func stat(_ label: String, _ value: String, _ tint: Color = .primary) -> some View {
        VStack(spacing: 1) {
            Text(value).font(.caption.weight(.bold).monospacedDigit()).foregroundStyle(tint)
            Text(label).font(.system(size: 9, weight: .semibold, design: .monospaced)).foregroundStyle(.secondary)
        }.frame(maxWidth: .infinity)
    }

    private func levelBar(_ label: String, _ level: Float, _ tint: Color) -> some View {
        let pct = max(0, min(1, level))
        return HStack(spacing: 5) {
            Text(label).font(.system(size: 9, weight: .bold, design: .monospaced)).foregroundStyle(tint)
            GeometryReader { geo in
                ZStack(alignment: .leading) {
                    RoundedRectangle(cornerRadius: 2).fill(Color(.tertiarySystemGroupedBackground))
                    RoundedRectangle(cornerRadius: 2).fill(tint).frame(width: geo.size.width * CGFloat(pct))
                }
            }
            .frame(height: 6)
            Text("\(Int(pct * 100))%").font(.system(size: 9, design: .monospaced)).foregroundStyle(.secondary).frame(width: 28, alignment: .trailing)
        }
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
