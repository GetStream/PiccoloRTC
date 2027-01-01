import AVFoundation
import Foundation
import os

/// Pluggable audio engine boundary for `PiccoloCall`.
public protocol PiccoloAudioAdapter: AnyObject, Sendable {
    var currentRoute: AudioRoute { get }
    var levels: AudioLevels { get }
    var inputDevices: [AudioDevice] { get }
    var outputDevices: [AudioDevice] { get }
    func setMuted(_ muted: Bool)
    func setDTX(_ enabled: Bool)
    func setOutputMuted(_ muted: Bool)
    func setInputDevice(_ id: String?)
    func setOutputDevice(_ id: String?)
    func setRoute(_ route: AudioRoute)
    func setEchoCancellation(_ enabled: Bool)
    func setProcessor(_ processor: AudioEngine.AudioProcessor?)
    func setAudioLevelHandler(intervalMs: UInt32, _ handler: (@Sendable ([ParticipantAudioLevel]) -> Void)?)
    func configureRedundancy(
        red: Bool,
        rtx: Bool,
        redPayloadType: UInt8,
        rtxPayloadType: UInt8,
        rtxSSRC: UInt32,
        isQUIC: @escaping @Sendable () -> Bool,
        sendRTCP: @escaping @Sendable (Data) -> Bool
    )
    func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Bool) throws
    func start(ssrc: UInt32, payloadType: UInt8, captureEnabled: Bool, onRTP: @escaping @Sendable (Data) -> Bool) throws
    func stop()
    func enqueueInboundRTP(_ pkt: InboundRTPPacket)
    func handleInboundRTCP(_ data: Data)
    func dropReceiver(sessionID: String)
    func onPathChanged()
    func setAwaitingInitialMedia(_ waiting: Bool)
    func qst1Snapshot() -> ([RxStats], AudioHealth)
    func flushStatsSnapshot()
}

public extension PiccoloAudioAdapter {
    var currentRoute: AudioRoute { .unknown }
    var levels: AudioLevels { .zero }
    var inputDevices: [AudioDevice] { [] }
    var outputDevices: [AudioDevice] { [] }
    func setInputDevice(_ id: String?) {}
    func setOutputDevice(_ id: String?) {}
    func setEchoCancellation(_ enabled: Bool) {}
    func setProcessor(_ processor: AudioEngine.AudioProcessor?) {}
    func setAudioLevelHandler(intervalMs: UInt32, _ handler: (@Sendable ([ParticipantAudioLevel]) -> Void)?) {}
    func configureRedundancy(
        red: Bool,
        rtx: Bool,
        redPayloadType: UInt8,
        rtxPayloadType: UInt8,
        rtxSSRC: UInt32,
        isQUIC: @escaping @Sendable () -> Bool,
        sendRTCP: @escaping @Sendable (Data) -> Bool
    ) {}
    func handleInboundRTCP(_ data: Data) {}
    func dropReceiver(sessionID: String) {}
    func onPathChanged() {}
    func setAwaitingInitialMedia(_ waiting: Bool) {}
    func flushStatsSnapshot() {}
    func setRoute(_ route: AudioRoute) {
        setOutputDevice(route == .speaker ? "speaker" : route == .earpiece ? "earpiece" : nil)
    }
    func start(
        ssrc: UInt32,
        payloadType: UInt8,
        captureEnabled: Bool,
        onRTP: @escaping @Sendable (Data) -> Bool
    ) throws {
        try start(ssrc: ssrc, payloadType: payloadType, onRTP: onRTP)
    }
}

/// Default `PiccoloAudioAdapter` backed by PiccoloRTC's bundled `libopus` `AudioEngine`.
public final class DefaultAudioAdapter: PiccoloAudioAdapter, @unchecked Sendable {
    public let engine: AudioEngine

    public init(engine: AudioEngine = AudioEngine()) {
        self.engine = engine
    }

    public var currentRoute: AudioRoute { engine.currentRoute }
    public var levels: AudioLevels { engine.levels }
    public var inputDevices: [AudioDevice] { engine.inputDevices }
    public var outputDevices: [AudioDevice] { engine.outputDevices }
    public func setMuted(_ muted: Bool) { engine.setMuted(muted) }
    public func setDTX(_ enabled: Bool) { engine.setDTX(enabled) }
    public func setOutputMuted(_ muted: Bool) { engine.setOutputMuted(muted) }
    public func setInputDevice(_ id: String?) { engine.setInputDevice(id) }
    public func setOutputDevice(_ id: String?) { engine.setOutputDevice(id) }
    public func setRoute(_ route: AudioRoute) { engine.setRoute(route) }
    public func setEchoCancellation(_ enabled: Bool) { engine.setEchoCancellation(enabled) }
    public func setProcessor(_ processor: AudioEngine.AudioProcessor?) { engine.setProcessor(processor) }
    public func setAudioLevelHandler(
        intervalMs: UInt32,
        _ handler: (@Sendable ([ParticipantAudioLevel]) -> Void)?
    ) {
        engine.setAudioLevelHandler(intervalMs: intervalMs, handler)
    }
    public func onPathChanged() { engine.onPathChanged() }
    public func setAwaitingInitialMedia(_ waiting: Bool) { engine.setAwaitingInitialMedia(waiting) }
    public func configureRedundancy(
        red: Bool,
        rtx: Bool,
        redPayloadType: UInt8,
        rtxPayloadType: UInt8,
        rtxSSRC: UInt32,
        isQUIC: @escaping @Sendable () -> Bool,
        sendRTCP: @escaping @Sendable (Data) -> Bool
    ) {
        engine.configureRedundancy(
            red: red,
            rtx: rtx,
            redPayloadType: redPayloadType,
            rtxPayloadType: rtxPayloadType,
            rtxSSRC: rtxSSRC,
            isQUIC: isQUIC,
            sendRTCP: sendRTCP
        )
    }
    public func start(ssrc: UInt32, payloadType: UInt8, onRTP: @escaping @Sendable (Data) -> Bool) throws {
        try engine.start(ssrc: ssrc, payloadType: payloadType, onRTP: onRTP)
    }
    public func start(
        ssrc: UInt32,
        payloadType: UInt8,
        captureEnabled: Bool,
        onRTP: @escaping @Sendable (Data) -> Bool
    ) throws {
        try engine.start(ssrc: ssrc, payloadType: payloadType, captureEnabled: captureEnabled, onRTP: onRTP)
    }
    public func stop() { engine.stop() }
    public func enqueueInboundRTP(_ pkt: InboundRTPPacket) { engine.enqueueInboundRTP(pkt) }
    public func handleInboundRTCP(_ data: Data) { engine.enqueueInboundRTCP(data) }
    public func dropReceiver(sessionID: String) { engine.dropReceiver(sessionID: sessionID) }
    public func qst1Snapshot() -> ([RxStats], AudioHealth) { engine.qst1Snapshot() }
    public func flushStatsSnapshot() { engine.flushStatsSnapshot() }
}

/// Sendable JSON value for structured `PiccoloAuth.json` payloads.
public enum PiccoloJSON: Sendable, Equatable, Encodable {
    case null
    case bool(Bool)
    case int(Int)
    case double(Double)
    case string(String)
    case array([PiccoloJSON])
    case object([String: PiccoloJSON])

    public func encode(to encoder: Encoder) throws {
        var container = encoder.singleValueContainer()
        switch self {
        case .null: try container.encodeNil()
        case let .bool(v): try container.encode(v)
        case let .int(v): try container.encode(v)
        case let .double(v): try container.encode(v)
        case let .string(v): try container.encode(v)
        case let .array(v): try container.encode(v)
        case let .object(v): try container.encode(v)
        }
    }
}

extension PiccoloJSON: ExpressibleByNilLiteral {
    public init(nilLiteral: ()) { self = .null }
}

extension PiccoloJSON: ExpressibleByBooleanLiteral {
    public init(booleanLiteral value: Bool) { self = .bool(value) }
}

extension PiccoloJSON: ExpressibleByIntegerLiteral {
    public init(integerLiteral value: Int) { self = .int(value) }
}

extension PiccoloJSON: ExpressibleByFloatLiteral {
    public init(floatLiteral value: Double) { self = .double(value) }
}

extension PiccoloJSON: ExpressibleByStringLiteral {
    public init(stringLiteral value: String) { self = .string(value) }
}

extension PiccoloJSON: ExpressibleByArrayLiteral {
    public init(arrayLiteral elements: PiccoloJSON...) { self = .array(elements) }
}

extension PiccoloJSON: ExpressibleByDictionaryLiteral {
    public init(dictionaryLiteral elements: (String, PiccoloJSON)...) {
        self = .object(Dictionary(uniqueKeysWithValues: elements))
    }
}

/// Simplified auth configuration for `PiccoloCall`.
public enum PiccoloAuth: Sendable {
    case token(Data)
    case json([String: PiccoloJSON])
    case provider(@Sendable (_ reason: String) async throws -> Data?)

    /// Convenience for UTF-8 token strings (e.g. JWTs).
    public static func token(_ token: String) -> PiccoloAuth {
        .token(Data(token.utf8))
    }

    /// Convenience for async token-string refresh providers.
    public static func provider(
        _ fetch: @escaping @Sendable (_ reason: String) async throws -> String?
    ) -> PiccoloAuth {
        .provider { reason in try await fetch(reason).map { Data($0.utf8) } }
    }

    /// Encodes any `Encodable` auth payload as JSON.
    public static func encodable<T: Encodable>(
        _ value: T,
        encoder: JSONEncoder = JSONEncoder()
    ) throws -> PiccoloAuth {
        .token(try encoder.encode(value))
    }

    func resolve(reason: String) async -> Data? {
        switch self {
        case let .token(data):
            return data
        case let .json(dict):
            return try? JSONEncoder().encode(dict)
        case let .provider(fetch):
            return try? await fetch(reason)
        }
    }
}

/// Automatic remote audio subscription policy applied whenever `.callState` updates.
public enum AutoSubscribePolicy: Sendable {
    case all
    case none
    case filter(@Sendable (Participant) -> Bool)
}

/// Namespaced audio controller exposed at `call.audio`.
/// Structured so a future `call.video` controller drops in as an exact sibling.
public final class PiccoloAudioController: @unchecked Sendable {
    public let adapter: PiccoloAudioAdapter

    private let client: PiccoloClient
    private let config: PiccoloCall.AudioConfig
    private let onError: @Sendable (PiccoloError) -> Void
    private let onStateChange: @Sendable () -> Void
    var isRecordPermissionGranted: @Sendable () -> Bool = {
        #if os(iOS)
        if #available(iOS 17.0, *) {
            return AVAudioApplication.shared.recordPermission == .granted
        }
        return AVAudioSession.sharedInstance().recordPermission == .granted
        #else
        return true
        #endif
    }
    var requestRecordPermission: @Sendable () async -> Bool = {
        #if os(iOS)
        if #available(iOS 17.0, *) {
            return await AVAudioApplication.requestRecordPermission()
        }
        return await withCheckedContinuation { continuation in
            AVAudioSession.sharedInstance().requestRecordPermission { granted in
                continuation.resume(returning: granted)
            }
        }
        #else
        return true
        #endif
    }
    private let lock = UnfairLock()
    private let muteLock = UnfairLock()
    private let outputMuteLock = UnfairLock()
    private var _canPublish = false
    /// `startEarly` declared the track and the server has not answered yet.
    private var _awaitingGrant = false
    /// The server refuses a track declared by `startEarly` with a revocation, which is not a mute.
    private var _ignoresRevocation = false
    private var _attachedStartupFailed = false
    private var _isMuted: Bool
    private var _isOutputMuted: Bool
    private var _isEchoCancellationEnabled: Bool
    private(set) var _isRunning = false
    private var _captureRunning = false
    private var _isPublished = false
    private(set) var _lifecycleEpoch: UInt64 = 0
    private var _startupTask: Task<PiccoloError?, Never>?
    private var _muteTask: Task<Void, Never>?
    private var _playedMs: UInt32 = 0
    private var _underruns: UInt32 = 0
    private(set) var _localSSRC: UInt32
    private(set) var _localRTXSSRC: UInt32
    private var _mutedParticipants: Set<String> = []

    private static func allocateDistinctSSRC(avoiding primary: UInt32) -> UInt32 {
        var candidate = UInt32.random(in: 1...UInt32.max)
        while candidate == primary {
            candidate = UInt32.random(in: 1...UInt32.max)
        }
        return candidate
    }

    init(
        client: PiccoloClient,
        config: PiccoloCall.AudioConfig,
        adapter: PiccoloAudioAdapter,
        onError: @escaping @Sendable (PiccoloError) -> Void,
        onStateChange: @escaping @Sendable () -> Void = {}
    ) {
        self.client = client
        self.config = config
        self.adapter = adapter
        self.onError = onError
        self.onStateChange = onStateChange
        self._isMuted = config.startMuted
        self._isOutputMuted = config.startOutputMuted
        self._isEchoCancellationEnabled = config.echoCancellation
        let primarySSRC = UInt32.random(in: 1...UInt32.max)
        self._localSSRC = primarySSRC
        self._localRTXSSRC = config.rtx ? Self.allocateDistinctSSRC(avoiding: primarySSRC) : 0

        adapter.setDTX(config.dtx)
        adapter.setEchoCancellation(config.echoCancellation)
        adapter.setMuted(true)
        adapter.setOutputMuted(config.startOutputMuted)
        configureAdapterRedundancy(rtxSSRC: self._localRTXSSRC)
        (adapter as? DefaultAudioAdapter)?.engine.mediaClient = client
        (adapter as? DefaultAudioAdapter)?.engine.onEngineFailure = { [weak self] error in
            self?.handleEngineFailure(error)
        }
        if let engine = (adapter as? DefaultAudioAdapter)?.engine {
            client.setOutboundMediaDropHandler { [weak engine] in
                engine?.noteUplinkDrop()
            }
        }
    }

    private func configureAdapterRedundancy(rtxSSRC: UInt32) {
        let cli = client
        adapter.configureRedundancy(
            red: config.red,
            rtx: config.rtx,
            redPayloadType: AudioEngine.defaultREDPayloadType,
            rtxPayloadType: AudioEngine.defaultRTXPayloadType,
            rtxSSRC: rtxSSRC,
            isQUIC: { [weak cli] in cli?.cachedIsQUIC() ?? false },
            sendRTCP: { [weak cli] data in cli?.enqueueRTCPAsync(data) ?? false }
        )
    }

    func handleEngineFailure(_ error: Error) {
        withLock {
            _isRunning = false
            _captureRunning = false
        }
        onError(.audioStartFailed(error.localizedDescription))
        onStateChange()
    }

    func handleInboundRTCP(_ data: Data) {
        adapter.handleInboundRTCP(data)
    }

    public var canPublish: Bool { withLock { _canPublish && !_awaitingGrant } }
    public var isMuted: Bool { withLock { _isMuted } }
    public var isOutputMuted: Bool { withLock { _isOutputMuted } }
    public var isEchoCancellationEnabled: Bool { withLock { _isEchoCancellationEnabled } }
    public var route: AudioRoute { adapter.currentRoute }
    public var levels: AudioLevels { adapter.levels }
    public var inputDevices: [AudioDevice] { adapter.inputDevices }
    public var outputDevices: [AudioDevice] { adapter.outputDevices }
    public var playedMs: UInt32 { withLock { _playedMs } }
    public var underruns: UInt32 { withLock { _underruns } }

    public var state: AudioState {
        let (canPub, muted, outMuted, mutedParts) = withLock {
            (_canPublish && !_awaitingGrant, _isMuted, _isOutputMuted, _mutedParticipants)
        }
        return AudioState(
            canPublish: canPub,
            isMuted: muted,
            isOutputMuted: outMuted,
            route: adapter.currentRoute,
            inputDevices: adapter.inputDevices,
            outputDevices: adapter.outputDevices,
            levels: adapter.levels,
            mutedParticipants: mutedParts
        )
    }

    private func syncAdapterMute() {
        muteLock.withLock {
            let effectiveMuted = withLock { _isMuted || !_canPublish || !_isPublished }
            adapter.setMuted(effectiveMuted)
        }
    }

    public func setMuted(_ muted: Bool) async {
        let (changed, needsReconcile) = withLock { () -> (Bool, Bool) in
            let didChange = _isMuted != muted
            _isMuted = muted
            let shouldSync = _canPublish && (_isPublished || (_isRunning && !muted && config.autoPublishWhenGranted))
            return (didChange, shouldSync)
        }
        syncAdapterMute()
        if changed {
            onStateChange()
        }
        if needsReconcile {
            await enqueueMuteReconcile()
        }
    }

    private func enqueueMuteReconcile() async {
        let task = withLock { () -> Task<Void, Never> in
            let prev = _muteTask
            let epoch = _lifecycleEpoch
            let next = Task { [weak self] in
                await prev?.value
                guard let self, self.isCurrentEpoch(epoch) else { return }
                await self.reconcileMuteWithServer(epoch: epoch)
            }
            _muteTask = next
            return next
        }
        await task.value
    }

    private func reconcileMuteWithServer(epoch: UInt64) async {
        let action = withLock { () -> (publish: TrackSpec?, mute: Bool?) in
            guard _lifecycleEpoch == epoch else { return (nil, nil) }
            if !_isPublished {
                if !_isMuted && _canPublish && _isRunning && config.autoPublishWhenGranted {
                    return (makePublishTrackSpecLocked(), nil)
                }
                return (nil, nil)
            }
            return (nil, _isMuted)
        }
        if let spec = action.publish {
            do {
                try await client.publish(tracks: [spec])
                guard isCurrentEpoch(epoch) else { return }
                let followUpMute = withLock { () -> Bool? in
                    guard _lifecycleEpoch == epoch && _canPublish else { return nil }
                    _isPublished = true
                    return _isMuted != spec.muted ? _isMuted : nil
                }
                syncAdapterMute()
                if let followUpMute {
                    try? await client.setMuted(trackID: config.trackID, muted: followUpMute)
                }
            } catch PiccoloError.closed {
                // Terminal .closed event is already in flight on eventBridge.
            } catch {
                guard isCurrentEpoch(epoch) else { return }
                onError(.transportFailed("publish failed: \(error.localizedDescription)"))
            }
        } else if let targetMuted = action.mute {
            do {
                try await client.setMuted(trackID: config.trackID, muted: targetMuted)
            } catch PiccoloError.closed {
                // Terminal .closed event is already in flight on eventBridge.
            } catch {
                // Best effort mute update; local gate remains authoritative.
            }
        }
    }

    public func setOutputMuted(_ muted: Bool) {
        let changed = outputMuteLock.withLock { () -> Bool in
            let didChange = withLock { () -> Bool in
                let didChange = _isOutputMuted != muted
                _isOutputMuted = muted
                return didChange
            }
            adapter.setOutputMuted(muted)
            return didChange
        }
        if changed {
            onStateChange()
        }
    }

    public func setInputDevice(_ id: String?) {
        adapter.setInputDevice(id)
        onStateChange()
    }

    public func setOutputDevice(_ id: String?) {
        adapter.setOutputDevice(id)
        onStateChange()
    }

    public func setRoute(_ route: AudioRoute) {
        adapter.setRoute(route)
        onStateChange()
    }

    public func setEchoCancellation(_ enabled: Bool) {
        withLock { _isEchoCancellationEnabled = enabled }
        adapter.setEchoCancellation(enabled)
    }

    public func setProcessor(_ processor: AudioEngine.AudioProcessor?) {
        adapter.setProcessor(processor)
    }

    public func setParticipantMuted(sessionID: String, muted: Bool) {
        let changed = withLock { () -> Bool in
            if muted {
                return _mutedParticipants.insert(sessionID).inserted
            } else {
                return _mutedParticipants.remove(sessionID) != nil
            }
        }
        if muted && changed {
            adapter.dropReceiver(sessionID: sessionID)
        }
        if changed {
            onStateChange()
        }
    }

    public func isParticipantMuted(sessionID: String) -> Bool {
        withLock { _mutedParticipants.contains(sessionID) }
    }

    // MARK: - Internal lifecycle

    func withLock<T>(_ body: () -> T) -> T {
        lock.withLock(body)
    }

    func resetForJoin() {
        let (oldTask, oldMuteTask, rtxSSRC) = withLock { () -> (Task<PiccoloError?, Never>?, Task<Void, Never>?, UInt32) in
            _lifecycleEpoch &+= 1
            let t = _startupTask
            _startupTask = nil
            let mt = _muteTask
            _muteTask = nil
            _isRunning = false
            _captureRunning = false
            _isPublished = false
            _canPublish = false
            _awaitingGrant = false
            _ignoresRevocation = false
            _attachedStartupFailed = false
            _playedMs = 0
            _underruns = 0
            let primary = UInt32.random(in: 1...UInt32.max)
            _localSSRC = primary
            _localRTXSSRC = config.rtx ? Self.allocateDistinctSSRC(avoiding: primary) : 0
            _mutedParticipants.removeAll()
            return (t, mt, _localRTXSSRC)
        }
        oldTask?.cancel()
        oldMuteTask?.cancel()
        adapter.setAwaitingInitialMedia(false)
        configureAdapterRedundancy(rtxSSRC: rtxSSRC)
    }

    func stopAndReset() {
        let (oldTask, oldMuteTask) = withLock { () -> (Task<PiccoloError?, Never>?, Task<Void, Never>?) in
            _lifecycleEpoch &+= 1
            let t = _startupTask
            _startupTask = nil
            let mt = _muteTask
            _muteTask = nil
            _isRunning = false
            _captureRunning = false
            _isPublished = false
            _canPublish = false
            _awaitingGrant = false
            _ignoresRevocation = false
            _attachedStartupFailed = false
            _playedMs = 0
            _underruns = 0
            _mutedParticipants.removeAll()
            return (t, mt)
        }
        oldTask?.cancel()
        oldMuteTask?.cancel()
        adapter.stop()
    }

    @discardableResult
    func applyGrants(_ g: CallGrants) async -> Bool {
        let (changed, shouldStart) = withLock { () -> (Bool, Bool) in
            let prev = _canPublish
            let wasAwaiting = _awaitingGrant
            _awaitingGrant = false
            _canPublish = g.canPublishAudio
            if g.canPublishAudio {
                _ignoresRevocation = false
            } else {
                if wasAwaiting {
                    _ignoresRevocation = true
                }
                _isPublished = false
                _attachedStartupFailed = false
            }
            let becameAllowed = g.canPublishAudio && !prev
            return (
                prev != g.canPublishAudio,
                g.canPublishAudio && !_attachedStartupFailed && (becameAllowed || !_isRunning)
            )
        }
        if !g.canPublishAudio {
            syncAdapterMute()
        } else if shouldStart {
            syncAdapterMute()
            beginStartup(allowPermissionPrompt: true)
        }
        if changed {
            onStateChange()
        }
        return changed
    }

    @discardableResult
    func applyRemoteMute(_ rm: RemoteMute) -> Bool {
        guard rm.trackID == config.trackID || rm.trackID == 0 else { return false }
        let refusal = withLock { () -> Bool in
            guard rm.reason == 2, _ignoresRevocation else { return false }
            _ignoresRevocation = false
            return true
        }
        if refusal { return false }
        let changed = withLock { () -> Bool in
            let didChange = !_isMuted || (rm.reason == 1 && _isPublished)
            _isMuted = true
            if rm.reason == 1 { _isPublished = false }
            return didChange
        }
        syncAdapterMute()
        if changed {
            onStateChange()
        }
        return changed
    }

    func recordStats(playedMs: UInt32, underruns: UInt32) {
        let changed = withLock { () -> Bool in
            let didChange = _playedMs != playedMs || _underruns != underruns
            _playedMs = playedMs
            _underruns = underruns
            return didChange
        }
        if changed {
            onStateChange()
        }
    }

    func makePublishTrackSpec() -> TrackSpec {
        withLock { makePublishTrackSpecLocked() }
    }

    private func makePublishTrackSpecLocked() -> TrackSpec {
        TrackSpec(
            trackID: config.trackID,
            trackType: .audio,
            muted: _isMuted,
            paused: false,
            codec: .opus,
            payloadType: UInt32(config.payloadType),
            rtxPayloadType: config.rtx ? UInt32(AudioEngine.defaultRTXPayloadType) : 0,
            redPayloadType: config.red ? UInt32(AudioEngine.defaultREDPayloadType) : 0,
            clockRate: 48_000,
            channels: 1,
            dtx: config.dtx,
            ssrc: _localSSRC,
            rtxSSRC: config.rtx ? _localRTXSSRC : 0
        )
    }

    private func isCurrentEpoch(_ epoch: UInt64) -> Bool {
        !Task.isCancelled && withLock { _lifecycleEpoch == epoch }
    }

    /// Declares the mic track before `client.join`, so `Attach` carries it, and opens the mic
    /// while the dial runs. Audio then follows `Attach` without waiting for `Attached`.
    func startEarly() async {
        guard config.autoPublishWhenGranted, isRecordPermissionGranted() else { return }
        let start = withLock { () -> (UInt64, TrackSpec)? in
            guard !_isMuted else { return nil }
            return (_lifecycleEpoch, makePublishTrackSpecLocked())
        }
        guard let (epoch, spec) = start else { return }
        guard (try? await client.publish(tracks: [spec])) != nil else { return }
        let (shouldArmEarly, muteChanged) = withLock { () -> (Bool, Bool) in
            guard _lifecycleEpoch == epoch else { return (false, false) }
            _canPublish = true
            _isPublished = true
            _awaitingGrant = true
            return (true, _isMuted != spec.muted)
        }
        guard shouldArmEarly else { return }
        adapter.setAwaitingInitialMedia(true)
        withLock {
            guard _lifecycleEpoch == epoch, _awaitingGrant else { return }
            _startupTask = Task<PiccoloError?, Never> { [weak self] in
                guard let self else { return nil }
                let err = await self.ensureStartedAndPublished(emitErrors: false)
                if err != nil, self.isCurrentEpoch(epoch) {
                    // Not on air after all. The attached startup tries again and reports errors.
                    self.withLock { self._isPublished = false }
                    try? await self.client.publish(tracks: [])
                }
                return err
            }
        }
        if muteChanged {
            await enqueueMuteReconcile()
        }
    }

    /// `Attached` came without the right to publish: closes the mic opened by `startEarly`.
    /// Returns false if the call ended meanwhile.
    func withdrawEarly() async -> Bool {
        let (epoch, early, task) = withLock { () -> (UInt64, Bool, Task<PiccoloError?, Never>?) in
            guard _awaitingGrant else { return (_lifecycleEpoch, false, nil) }
            _awaitingGrant = false
            _ignoresRevocation = true
            _canPublish = false
            _isPublished = false
            let t = _startupTask
            _startupTask = nil
            return (_lifecycleEpoch, true, t)
        }
        guard early else { return true }
        adapter.setAwaitingInitialMedia(false)
        syncAdapterMute()
        task?.cancel()
        _ = await task?.value
        try? await client.publish(tracks: [])
        let current = withLock { () -> Bool in
            guard _lifecycleEpoch == epoch else { return false }
            _isRunning = false
            _captureRunning = false
            return true
        }
        if current { adapter.stop() }
        return current
    }

    func startAttachedFullDuplex() async -> PiccoloError? {
        let (early, task) = withLock { () -> (Bool, Task<PiccoloError?, Never>?) in
            let early = _awaitingGrant
            _awaitingGrant = false
            _ignoresRevocation = false
            _canPublish = true
            _attachedStartupFailed = false
            if _isRunning && _captureRunning && _isPublished {
                return (early, nil)
            }
            let prev = _startupTask
            let next = Task<PiccoloError?, Never> { [weak self] in
                if early {
                    _ = await prev?.value
                } else {
                    prev?.cancel()
                }
                guard let self else { return nil }
                return await self.ensureStartedAndPublished(emitErrors: false)
            }
            _startupTask = next
            return (early, next)
        }
        if !early {
            adapter.setAwaitingInitialMedia(false)
        }
        let err = await task?.value
        if err != nil {
            withLock { _attachedStartupFailed = true }
        }
        return err
    }

    func beginStartup(allowPermissionPrompt: Bool = true) {
        let (shouldPrompt, running) = withLock {
            (_canPublish || allowPermissionPrompt, _isRunning)
        }
        if !shouldPrompt {
            if !running {
                startPlayoutOnly()
            }
            return
        }
        let prev = withLock { () -> Task<PiccoloError?, Never>? in
            let old = _startupTask
            _startupTask = Task<PiccoloError?, Never> { [weak self] in
                guard let self else { return nil }
                return await self.ensureStartedAndPublished()
            }
            return old
        }
        prev?.cancel()
    }

    /// Starts playout without capture, and undoes it if the controller was stopped meanwhile.
    private func startListening(epoch: UInt64, ssrc: UInt32, reportError: Bool = true) {
        let cli = client
        do {
            try adapter.start(
                ssrc: ssrc,
                payloadType: config.payloadType,
                captureEnabled: false
            ) { [weak cli] pkt -> Bool in cli?.enqueueRTPAsync(pkt) ?? false }
            adapter.setMuted(true)
            let stale = withLock { () -> Bool in
                if _lifecycleEpoch != epoch { return true }
                _isRunning = true
                _captureRunning = false
                return false
            }
            if stale {
                adapter.stop()
            }
        } catch {
            if reportError {
                onError(.audioStartFailed(error.localizedDescription))
            }
        }
    }

    private func startPlayoutOnly() {
        let (epoch, running, ssrc, rtxSSRC) = withLock {
            (_lifecycleEpoch, _isRunning, _localSSRC, _localRTXSSRC)
        }
        guard !running else { return }
        configureAdapterRedundancy(rtxSSRC: rtxSSRC)
        startListening(epoch: epoch, ssrc: ssrc)
    }

    @discardableResult
    func ensureStartedAndPublished(emitErrors: Bool = true) async -> PiccoloError? {
        let (epoch, running, captureRunning, ssrc, rtxSSRC) = withLock {
            (_lifecycleEpoch, _isRunning, _captureRunning, _localSSRC, _localRTXSSRC)
        }
        configureAdapterRedundancy(rtxSSRC: rtxSSRC)
        if !running || !captureRunning {
            let ok = await requestRecordPermission()
            guard isCurrentEpoch(epoch) else { return nil }
            let cli = client
            if !ok {
                if emitErrors { onError(.micPermissionDenied) }
                if !running {
                    startListening(epoch: epoch, ssrc: ssrc)
                }
                return .micPermissionDenied
            }
            guard isCurrentEpoch(epoch) else { return nil }
            do {
                try adapter.start(
                    ssrc: ssrc,
                    payloadType: config.payloadType,
                    captureEnabled: true
                ) { [weak cli] pkt -> Bool in cli?.enqueueRTPAsync(pkt) ?? false }
                let stale = withLock { () -> Bool in
                    if _lifecycleEpoch != epoch { return true }
                    _isRunning = true
                    _captureRunning = true
                    return false
                }
                if stale {
                    adapter.stop()
                    return nil
                }
                syncAdapterMute()
            } catch {
                withLock {
                    if _lifecycleEpoch == epoch {
                        _isRunning = false
                        _captureRunning = false
                    }
                }
                let startErr = PiccoloError.audioStartFailed(error.localizedDescription)
                if emitErrors { onError(startErr) }
                if running && !captureRunning && isCurrentEpoch(epoch) {
                    startListening(epoch: epoch, ssrc: ssrc, reportError: false)
                }
                return startErr
            }
        }
        guard isCurrentEpoch(epoch), config.autoPublishWhenGranted else { return nil }
        let shouldPublish = withLock { _lifecycleEpoch == epoch && _canPublish && !_isPublished }
        guard shouldPublish else { return nil }
        var spec = makePublishTrackSpec()
        do {
            while true {
                try await client.publish(tracks: [spec])
                guard isCurrentEpoch(epoch) else { return nil }
                let nextSpec = withLock { () -> TrackSpec? in
                    guard _lifecycleEpoch == epoch && _canPublish else { return nil }
                    _isPublished = true
                    return _isMuted != spec.muted ? makePublishTrackSpecLocked() : nil
                }
                syncAdapterMute()
                guard let nextSpec else { return nil }
                spec = nextSpec
            }
        } catch PiccoloError.closed {
            // Terminal .closed event is already in flight on eventBridge.
            return nil
        } catch {
            guard isCurrentEpoch(epoch) else { return nil }
            let pubErr = PiccoloError.transportFailed("publish failed: \(error.localizedDescription)")
            if emitErrors { onError(pubErr) }
            return pubErr
        }
    }
}

private final class SendableDecoder: @unchecked Sendable {
    private let decoder: JSONDecoder
    private let lock = UnfairLock()

    init(_ decoder: JSONDecoder) {
        self.decoder = decoder
    }

    func decode<T: Decodable>(_ type: T.Type, from data: Data) -> T? {
        lock.withLock { try? decoder.decode(type, from: data) }
    }
}

final class PrioritizedEventBridge: @unchecked Sendable {
    private let lock = UnfairLock()
    private var queue: [CallEvent] = []
    private var finished = false
    private var waiter: CheckedContinuation<CallEvent?, Never>?
    private let maxCapacity = 256

    private static func evictionRank(_ ev: CallEvent) -> Int {
        switch ev {
        case .customEvent: return 0
        case .callState: return 1
        case .stateChanged: return 2
        case .error: return 3
        case .attached, .grantsChanged, .remoteMuted, .closed: return Int.max
        }
    }

    private func evictOneLocked(for incoming: CallEvent) -> Bool {
        var bestIdx = 0
        var bestRank = Int.max
        for (i, item) in queue.enumerated() {
            let rank = Self.evictionRank(item)
            if rank < bestRank {
                bestRank = rank
                bestIdx = i
                if rank == 0 { break }
            }
        }
        if Self.evictionRank(incoming) < bestRank {
            return false
        }
        queue.remove(at: bestIdx)
        return true
    }

    func yield(_ ev: CallEvent) {
        let resume: (CheckedContinuation<CallEvent?, Never>, CallEvent)? = lock.withLock {
            if finished { return nil }
            if let w = waiter {
                waiter = nil
                return (w, ev)
            }
            if queue.count >= maxCapacity && !evictOneLocked(for: ev) {
                return nil
            }
            queue.append(ev)
            return nil
        }
        if let (w, e) = resume { w.resume(returning: e) }
    }

    func finish() {
        let resume: CheckedContinuation<CallEvent?, Never>? = lock.withLock {
            finished = true
            let w = waiter
            waiter = nil
            return w
        }
        resume?.resume(returning: nil)
    }

    func next() async -> CallEvent? {
        await withTaskCancellationHandler {
            await withCheckedContinuation { cont in
                let immediate: CallEvent?? = lock.withLock {
                    if !queue.isEmpty {
                        return .some(queue.removeFirst())
                    } else if finished || Task.isCancelled {
                        return .some(nil)
                    } else {
                        waiter = cont
                        return nil
                    }
                }
                if let val = immediate { cont.resume(returning: val) }
            }
        } onCancel: {
            let resume: CheckedContinuation<CallEvent?, Never>? = lock.withLock {
                let w = waiter
                waiter = nil
                return w
            }
            resume?.resume(returning: nil)
        }
    }
}

private final class WeakCallBox: @unchecked Sendable {
    private let lock = UnfairLock()
    private weak var _call: PiccoloCall?

    func set(_ call: PiccoloCall) {
        lock.withLock { _call = call }
    }

    func get() -> PiccoloCall? {
        lock.withLock { _call }
    }
}

/// High-level, audio-first, video-ready call facade over `PiccoloClient` and `AudioEngine`.
///
/// Keeps call lifecycle, identity/state, unified custom signaling (`send`, `sendUnreliable`,
/// `onEvent`), and `networkChanged()` on `PiccoloCall`, while scoping all audio controls to
/// `call.audio`. Full low-level access remains available via `call.client` and `call.audio.adapter`.
public final class PiccoloCall: @unchecked Sendable {
    public struct AudioConfig: Sendable {
        public var trackID: UInt32
        public var payloadType: UInt8
        public var dtx: Bool
        public var startMuted: Bool
        public var startOutputMuted: Bool
        public var echoCancellation: Bool
        public var autoPublishWhenGranted: Bool
        public var managesAudioSession: Bool
        public var red: Bool
        public var rtx: Bool

        public init(
            trackID: UInt32 = 1,
            payloadType: UInt8 = AudioEngine.defaultPayloadType,
            dtx: Bool = true,
            startMuted: Bool = false,
            startOutputMuted: Bool = false,
            echoCancellation: Bool = true,
            autoPublishWhenGranted: Bool = true,
            managesAudioSession: Bool = true,
            red: Bool = true,
            rtx: Bool = true
        ) {
            self.trackID = trackID
            self.payloadType = payloadType
            self.dtx = dtx
            self.startMuted = startMuted
            self.startOutputMuted = startOutputMuted
            self.echoCancellation = echoCancellation
            self.autoPublishWhenGranted = autoPublishWhenGranted
            self.managesAudioSession = managesAudioSession
            self.red = red
            self.rtx = rtx
        }
    }

    public struct Config: Sendable {
        public var options: ClientOptions
        public var auth: PiccoloAuth
        public var audio: AudioConfig
        public var autoSubscribe: AutoSubscribePolicy
        public var statsInterval: TimeInterval?
        public var watchNetwork: Bool
        public var url: String?
        public var callCID: String?

        public init(
            options: ClientOptions = ClientOptions(),
            auth: PiccoloAuth,
            audio: AudioConfig = AudioConfig(),
            autoSubscribe: AutoSubscribePolicy = .all,
            statsInterval: TimeInterval? = 1.0,
            watchNetwork: Bool = true,
            url: String? = nil,
            callCID: String? = nil
        ) {
            self.options = options
            self.auth = auth
            self.audio = audio
            self.autoSubscribe = autoSubscribe
            self.statsInterval = statsInterval
            self.watchNetwork = watchNetwork
            self.url = url
            self.callCID = callCID
        }
    }

    public let client: PiccoloClient
    public let audio: PiccoloAudioController
    public let events: AsyncStream<CallEvent>
    public let states: AsyncStream<PiccoloCallState>

    private let config: Config
    private let continuation: AsyncStream<CallEvent>.Continuation
    private let stateContinuation: AsyncStream<PiccoloCallState>.Continuation
    private let watcher: NetworkWatcher?

    private struct EventHandlerEntry: Sendable {
        let id: UUID
        let fn: @Sendable (Data) -> Void
    }

    private struct StateHandlerEntry: Sendable {
        let id: UUID
        let fn: @Sendable (PiccoloCallState) -> Void
    }

    private let lock = UnfairLock()
    private let audioLevelConfigLock = NSLock()
    private var eventTask: Task<Void, Never>?
    private var statsTask: Task<Void, Never>?
    private var leaveTask: Task<Void, Never>?
    let eventBridge = PrioritizedEventBridge()
    private var customHandlers: [String: [EventHandlerEntry]] = [:]
    private var stateHandlers: [StateHandlerEntry] = []
    private var _sessionID = ""
    private var _selfParticipantID: UInt32 = 0
    private var _transport: TransportKind?
    private var _participants: [Participant] = []
    private var _participantSessions: [UInt32: String] = [:]
    private var _participantIdentity: [UInt32: (userID: String, sessionID: String)] = [:]
    private var _lastKnownParticipantIdentity: [UInt32: (userID: String, sessionID: String, seq: UInt64)] = [:]
    private var _departedIdentitySeq: UInt64 = 0
    private var _localUserID: String = ""
    private var _audioLevelToken: UInt64 = 0
    private var _grants: CallGrants?
    private var _qst1Seq: UInt64 = 0
    private var _subscribedSessions: [String] = []
    private var _isJoining = false
    private var _hasJoined = false
    private var _isLeaving = false

    public init(config: Config, audio: PiccoloAudioAdapter = DefaultAudioAdapter()) throws {
        self.config = config
        (audio as? DefaultAudioAdapter)?.engine.managesAudioSession = config.audio.managesAudioSession

        let (events, cont) = AsyncStream<CallEvent>.makeStream(bufferingPolicy: .bufferingNewest(256))
        self.events = events
        self.continuation = cont

        let (states, stateCont) = AsyncStream<PiccoloCallState>.makeStream(bufferingPolicy: .bufferingNewest(32))
        self.states = states
        self.stateContinuation = stateCont

        let auth = config.auth
        let ref = WeakCallBox()
        let bridge = self.eventBridge
        // Consuming or cancelling client.events must not stop call orchestration.
        let cbs = ClientCallbacks(
            onEvent: { event in
                bridge.yield(event)
                if case .closed = event { bridge.finish() }
            },
            onInboundRTP: { [weak audio] pkt in
                if let call = ref.get() {
                    call.handleInboundRTP(pkt)
                } else {
                    audio?.enqueueInboundRTP(pkt)
                }
            },
            onInboundRTCP: { [weak audio] pkt in
                if let call = ref.get() {
                    call.audio.handleInboundRTCP(pkt)
                } else {
                    audio?.handleInboundRTCP(pkt)
                }
            },
            tokenProvider: { reason, done in
                Task {
                    let tok = await auth.resolve(reason: reason)
                    done(tok)
                }
            }
        )
        let client = try PiccoloClient(
            options: config.options,
            callbacks: cbs,
            onTerminal: { [bridge] in bridge.finish() },
            onNetworkChange: {
                ref.get()?.audio.adapter.onPathChanged()
            }
        )
        self.client = client
        self.audio = PiccoloAudioController(
            client: client,
            config: config.audio,
            adapter: audio,
            onError: { err in
                bridge.yield(.error(code: err.eventCode, message: err.eventMessage))
            },
            onStateChange: {
                ref.get()?.notifyStateChange()
            }
        )
        self.watcher = config.watchNetwork ? NetworkWatcher(client: client) {
            ref.get()?.networkChanged()
        } : nil
        ref.set(self)
        (audio as? DefaultAudioAdapter)?.engine.onRouteChange = {
            ref.get()?.notifyStateChange()
        }
        startEventBridge(bridge)
    }

    deinit {
        eventBridge.finish()
        eventTask?.cancel()
        cancelStatsTask()
        audio.adapter.setAudioLevelHandler(intervalMs: 0, nil)
        audio.stopAndReset()
        watcher?.stop()
        continuation.finish()
        stateContinuation.finish()
    }

    public var connection: ConnectionState { client.state }
    public var generation: UInt32 { client.generation }
    public var capabilities: TransportCapabilities { client.capabilities }

    public var sessionID: String { withLock { _sessionID } }
    public var selfParticipantID: UInt32 { withLock { _selfParticipantID } }
    public var participants: [Participant] { withLock { _participants } }

    public var state: PiccoloCallState {
        let st = client.state
        let gen = client.generation
        let (sid, selfPID, storedTransport, parts, grants) = withLock {
            (_sessionID, _selfParticipantID, _transport, _participants, _grants)
        }
        let transport = storedTransport ?? client.capabilities.transport
        let played = audio.playedMs
        let underruns = audio.underruns
        let callStats = CallStats(
            state: st,
            transport: transport,
            generation: gen,
            playedMs: played,
            underruns: underruns,
            quality: Self.deriveQuality(state: st, playedMs: played, underruns: underruns)
        )
        return PiccoloCallState(
            connection: st,
            transport: transport,
            sessionID: sid,
            selfParticipantID: selfPID,
            generation: gen,
            participants: parts,
            grants: grants,
            stats: callStats,
            audio: audio.state
        )
    }

    public var stats: CallStats { state.stats }

    /// Pre-warm the transport connection while idle so `join()` skips handshake RTT.
    public func preconnect(url: String? = nil) async throws {
        let target = url ?? config.url
        guard let target, !target.isEmpty else {
            throw PiccoloError.invalidArgument("Config.url is required for preconnect()")
        }
        try await client.preconnect(url: target)
    }

    public func join() async throws {
        guard let url = config.url, !url.isEmpty else {
            throw PiccoloError.invalidArgument("Config.url is required for join()")
        }
        guard let callCID = config.callCID, !callCID.isEmpty else {
            throw PiccoloError.invalidArgument("Config.callCID is required for join()")
        }
        try await join(url: url, callCID: callCID)
    }

    public func join(url: String, callCID: String) async throws {
        let canStart = withLock { () -> Bool in
            guard !_isJoining && !_hasJoined && !_isLeaving else { return false }
            _isJoining = true
            return true
        }
        guard canStart else {
            throw withLock { _isLeaving } ? PiccoloError.closed : PiccoloError.invalidState
        }
        let initialToken = await config.auth.resolve(reason: "join") ?? Data()
        let stillAllowed = withLock { () -> Bool in
            guard !_isLeaving && !_hasJoined else {
                _isJoining = false
                return false
            }
            _subscribedSessions = []
            _qst1Seq = 0
            return true
        }
        guard stillAllowed else {
            throw PiccoloError.closed
        }
        audio.resetForJoin()
        watcher?.start()
        await audio.startEarly()
        do {
            try await client.join(url: url, callCID: callCID, token: initialToken)
            withLock {
                _isJoining = false
                _hasJoined = true
            }
            startStatsLoop()
        } catch {
            withLock { _isJoining = false }
            watcher?.stop()
            audio.stopAndReset()
            try? await client.publish(tracks: [])
            throw error
        }
    }

    public func leave() async {
        enum LeaveAction {
            case wait(Task<Void, Never>)
            case noop
            case run(Task<Void, Never>)
        }
        let action: LeaveAction = withLock {
            if let existing = leaveTask { return .wait(existing) }
            if _isLeaving { return .noop }
            _isLeaving = true
            let periodic = statsTask
            statsTask = nil
            let task = Task { [weak self] in
                periodic?.cancel()
                await periodic?.value
                guard let self else { return }
                if self.client.state == .attached && self.client.capabilities.mediaCapable {
                    let seq = self.withLock { () -> UInt64 in
                        self._qst1Seq &+= 1
                        return self._qst1Seq
                    }
                    self.audio.adapter.flushStatsSnapshot()
                    let (tracks, health) = self.audio.adapter.qst1Snapshot()
                    let statsResult = self.client.sendStats(seq: seq, isFinal: true, tracks: tracks, health: health)
                    if case let .dropped(err) = statsResult {
                        self.eventBridge.yield(.error(code: err.eventCode, message: err.eventMessage))
                    }
                }
                self.audio.stopAndReset()
                self.watcher?.stop()
                await self.client.leave()
                self.clearSessionState()
                self.notifyStateChange()
                self.withLock { self.leaveTask = nil }
            }
            leaveTask = task
            return .run(task)
        }
        switch action {
        case let .wait(t), let .run(t):
            await t.value
        case .noop:
            break
        }
    }

    public func networkChanged() {
        audio.adapter.onPathChanged()
        client.networkChanged()
    }

    public func send(_ name: String, data: Data = Data()) async throws {
        try await client.sendEvent(name: name, data: data)
    }

    public func send<T: Encodable>(_ name: String, value: T, encoder: JSONEncoder = JSONEncoder()) async throws {
        try await send(name, data: try encoder.encode(value))
    }

    public func send(_ name: String, json: [String: Any]) async throws {
        try await send(name, data: try JSONSerialization.data(withJSONObject: json))
    }

    @discardableResult
    public func sendUnreliable(_ name: String, data: Data = Data()) -> Bool {
        client.sendUnreliableEvent(name: name, data: data) == .accepted
    }

    @discardableResult
    public func sendUnreliable<T: Encodable>(_ name: String, value: T, encoder: JSONEncoder = JSONEncoder()) throws -> Bool {
        sendUnreliable(name, data: try encoder.encode(value))
    }

    @discardableResult
    public func sendUnreliable(_ name: String, json: [String: Any]) throws -> Bool {
        sendUnreliable(name, data: try JSONSerialization.data(withJSONObject: json))
    }

    /// Registers the single smoothed audio level handler (local + remote). Passing `nil` disables metering.
    public func setAudioLevelHandler(
        intervalMs: UInt32 = 100,
        _ handler: (@Sendable ([ParticipantAudioLevel]) -> Void)?
    ) {
        audioLevelConfigLock.withLock {
            let token = withLock { () -> UInt64 in
                _audioLevelToken &+= 1
                return _audioLevelToken
            }
            guard let handler else {
                audio.adapter.setAudioLevelHandler(intervalMs: 0, nil)
                return
            }
            let localTrackID = config.audio.trackID
            audio.adapter.setAudioLevelHandler(intervalMs: intervalMs) { [weak self] raw in
                guard let self else { return }
                let enriched = self.enrichAudioLevels(raw, expectedToken: token, localTrackID: localTrackID)
                guard let enriched else { return }
                handler(enriched)
            }
        }
    }

    private func enrichAudioLevels(
        _ raw: [ParticipantAudioLevel],
        expectedToken: UInt64,
        localTrackID: UInt32
    ) -> [ParticipantAudioLevel]? {
        let (valid, selfPID, selfSID, localUID, identities, lastKnown) = withLock {
            (_audioLevelToken == expectedToken, _selfParticipantID, _sessionID, _localUserID, _participantIdentity, _lastKnownParticipantIdentity)
        }
        guard valid else { return nil }
        var evicted: [UInt32] = []
        let out = raw.map { entry in
            if entry.isLocal {
                return ParticipantAudioLevel(
                    participantID: selfPID,
                    userID: localUID,
                    sessionID: selfSID,
                    trackID: localTrackID,
                    ssrc: entry.ssrc,
                    level: entry.level,
                    dbov: entry.dbov,
                    isSpeaking: entry.isSpeaking,
                    isLocal: true,
                    fromExtension: false
                )
            }
            let live = identities[entry.participantID]
            let departed = lastKnown[entry.participantID]
            if live == nil && departed != nil && entry.level == 0 && !entry.isSpeaking {
                evicted.append(entry.participantID)
            }
            return ParticipantAudioLevel(
                participantID: entry.participantID,
                userID: live?.userID ?? departed?.userID ?? entry.userID,
                sessionID: live?.sessionID ?? departed?.sessionID ?? entry.sessionID,
                trackID: entry.trackID,
                ssrc: entry.ssrc,
                level: entry.level,
                dbov: entry.dbov,
                isSpeaking: entry.isSpeaking,
                isLocal: false,
                fromExtension: entry.fromExtension
            )
        }
        if !evicted.isEmpty {
            withLock {
                for pid in evicted where _participantIdentity[pid] == nil {
                    _lastKnownParticipantIdentity.removeValue(forKey: pid)
                }
            }
        }
        return out
    }

    @discardableResult
    public func onState(_ handler: @escaping @Sendable (PiccoloCallState) -> Void) -> @Sendable () -> Void {
        let id = UUID()
        withLock {
            stateHandlers.append(StateHandlerEntry(id: id, fn: handler))
        }
        return { [weak self] in
            guard let self else { return }
            self.withLock {
                self.stateHandlers.removeAll { $0.id == id }
            }
        }
    }

    @discardableResult
    public func onEvent(_ name: String, handler: @escaping @Sendable (Data) -> Void) -> @Sendable () -> Void {
        let id = UUID()
        withLock {
            customHandlers[name, default: []].append(EventHandlerEntry(id: id, fn: handler))
        }
        return { [weak self] in
            guard let self else { return }
            self.withLock {
                guard var list = self.customHandlers[name] else { return }
                list.removeAll { $0.id == id }
                if list.isEmpty {
                    self.customHandlers.removeValue(forKey: name)
                } else {
                    self.customHandlers[name] = list
                }
            }
        }
    }

    @discardableResult
    public func onEvent<T: Decodable & Sendable>(
        _ name: String,
        as type: T.Type,
        decoder: JSONDecoder = JSONDecoder(),
        handler: @escaping @Sendable (T) -> Void
    ) -> @Sendable () -> Void {
        let box = SendableDecoder(decoder)
        return onEvent(name) { data in
            guard let decoded = box.decode(T.self, from: data) else { return }
            handler(decoded)
        }
    }

    // MARK: - Internal lifecycle

    private func withLock<T>(_ body: () -> T) -> T {
        lock.withLock(body)
    }

    private func startEventBridge(_ bridge: PrioritizedEventBridge) {
        eventTask = Task { [weak self] in
            while let ev = await bridge.next() {
                guard let self else { break }
                if await self.handle(ev) {
                    self.continuation.yield(ev)
                }
            }
            self?.continuation.finish()
            self?.stateContinuation.finish()
        }
    }

    private func notifyStateChange() {
        let snapshot = state
        let handlers = withLock { stateHandlers }
        stateContinuation.yield(snapshot)
        for entry in handlers {
            entry.fn(snapshot)
        }
    }

    /// Drops inbound RTP packets belonging to locally muted `sessionID`s before forwarding to the audio adapter.
    func handleInboundRTP(_ pkt: InboundRTPPacket) {
        let sid: String
        if !pkt.publisherSessionID.isEmpty {
            sid = pkt.publisherSessionID
        } else {
            sid = withLock { _participantSessions[pkt.participantID] ?? "" }
        }
        if !sid.isEmpty && audio.isParticipantMuted(sessionID: sid) {
            return
        }
        audio.adapter.enqueueInboundRTP(pkt)
    }

    /// Dispatches a `CallEvent` through call state, audio controls, and custom event handlers.
    /// Returns false when the caller must suppress forwarding the event (e.g. failed attached startup).
    @discardableResult
    func handle(_ ev: CallEvent) async -> Bool {
        switch ev {
        case .stateChanged:
            notifyStateChange()
        case let .attached(info):
            withLock {
                _sessionID = info.sessionID
                _selfParticipantID = info.selfParticipantID
                _transport = info.transport
            }
            if info.generation > 1 {
                audio.adapter.onPathChanged()
            }
            notifyStateChange()
            // Match WebRTC startup order: bring up full-duplex VPIO and publish before subscribing or returning from join.
            if info.hasInitialPublishGrant && audio.isRecordPermissionGranted() {
                if let err = await audio.startAttachedFullDuplex() {
                    continuation.yield(.error(code: err.eventCode, message: err.eventMessage))
                    return false
                }
            } else if await audio.withdrawEarly() {
                audio.beginStartup(allowPermissionPrompt: false)
            }
        case let .callState(cs):
            let sessionMap = Dictionary(
                cs.participants.compactMap { p -> (UInt32, String)? in
                    p.sessionID.isEmpty ? nil : (p.participantID, p.sessionID)
                },
                uniquingKeysWith: { _, latest in latest }
            )
            let identityMap = Dictionary(
                cs.participants.map { p in
                    (p.participantID, (userID: p.userID, sessionID: p.sessionID))
                },
                uniquingKeysWith: { _, latest in latest }
            )
            withLock {
                let previousIdentities = _participantIdentity
                _participants = cs.participants
                _participantSessions = sessionMap
                _participantIdentity = identityMap
                for (pid, id) in previousIdentities where identityMap[pid] == nil {
                    _departedIdentitySeq &+= 1
                    _lastKnownParticipantIdentity[pid] = (userID: id.userID, sessionID: id.sessionID, seq: _departedIdentitySeq)
                }
                for pid in identityMap.keys {
                    _lastKnownParticipantIdentity.removeValue(forKey: pid)
                }
                if _lastKnownParticipantIdentity.count > 512 {
                    let dropCount = _lastKnownParticipantIdentity.count - 512
                    let oldest = _lastKnownParticipantIdentity
                        .sorted { $0.value.seq < $1.value.seq }
                        .prefix(dropCount)
                    for entry in oldest {
                        _lastKnownParticipantIdentity.removeValue(forKey: entry.key)
                    }
                }
                if _selfParticipantID != 0, let me = identityMap[_selfParticipantID] {
                    _localUserID = me.userID
                }
            }
            notifyStateChange()
            await reconcileSubscriptions(cs)
        case let .grantsChanged(g):
            let grantsChanged = withLock { () -> Bool in
                let changed = _grants != g
                _grants = g
                return changed
            }
            let audioChanged = await audio.applyGrants(g)
            if grantsChanged && !audioChanged {
                notifyStateChange()
            }
        case let .remoteMuted(rm):
            _ = audio.applyRemoteMute(rm)
        case let .customEvent(name, data):
            let handlers = withLock { customHandlers[name] ?? [] }
            for entry in handlers { entry.fn(data) }
        case .closed:
            cancelStatsTask()
            audioLevelConfigLock.withLock {
                withLock { _audioLevelToken &+= 1 }
                audio.adapter.setAudioLevelHandler(intervalMs: 0, nil)
            }
            audio.stopAndReset()
            watcher?.stop()
            clearSessionState()
            notifyStateChange()
        case .error:
            break
        }
        return true
    }

    private func cancelStatsTask() {
        let task = withLock { () -> Task<Void, Never>? in
            let t = statsTask
            statsTask = nil
            return t
        }
        task?.cancel()
    }

    private func clearSessionState() {
        withLock {
            _sessionID = ""
            _selfParticipantID = 0
            _transport = nil
            _participants = []
            _participantSessions = [:]
            _participantIdentity = [:]
            _lastKnownParticipantIdentity = [:]
            _departedIdentitySeq = 0
            _localUserID = ""
            _grants = nil
            _subscribedSessions = []
        }
    }

    private static func deriveQuality(
        state: ConnectionState,
        playedMs: UInt32,
        underruns: UInt32
    ) -> ConnectionQuality {
        if state == .reconnecting || state == .handover { return .poor }
        guard playedMs > 0 else { return .unknown }
        let frames = max(1, Double(playedMs) / 20.0)
        let lossRatio = Double(underruns) / frames
        if lossRatio < 0.01 { return .excellent }
        if lossRatio < 0.03 { return .good }
        if lossRatio < 0.08 { return .fair }
        return .poor
    }

    static let maxSubscriptions = 256

    static func selectSubscriptions(
        participants: [Participant],
        selfParticipantID: UInt32,
        selfSessionID: String,
        predicate: (Participant) -> Bool,
        limit: Int = maxSubscriptions
    ) -> [String] {
        let matched = participants.filter {
            $0.participantID != selfParticipantID && $0.sessionID != selfSessionID && !$0.sessionID.isEmpty && predicate($0)
        }
        guard matched.count > limit else {
            return matched.map(\.sessionID).sorted()
        }
        var withAudio: [String] = []
        var withoutAudio: [String] = []
        for p in matched {
            if p.tracks.contains(where: { $0.trackType == .audio }) {
                withAudio.append(p.sessionID)
            } else {
                withoutAudio.append(p.sessionID)
            }
        }
        withAudio.sort()
        if withAudio.count >= limit {
            return Array(withAudio.prefix(limit))
        }
        withoutAudio.sort()
        return (withAudio + withoutAudio.prefix(limit - withAudio.count)).sorted()
    }

    private func reconcileSubscriptions(_ state: CallState) async {
        let (selfPID, selfSID) = withLock { (_selfParticipantID, _sessionID) }
        guard selfPID != 0 || !selfSID.isEmpty else { return }
        let predicate: (Participant) -> Bool
        switch config.autoSubscribe {
        case .none:
            return
        case .all:
            predicate = { _ in true }
        case let .filter(pred):
            predicate = pred
        }
        let wanted = Self.selectSubscriptions(
            participants: state.participants,
            selfParticipantID: selfPID,
            selfSessionID: selfSID,
            predicate: predicate
        )
        let needsUpdate = withLock { _subscribedSessions != wanted }
        guard needsUpdate else { return }
        do {
            try await client.subscribe(subscriptions: wanted.map { Subscription(target: .session(id: $0, trackType: .audio)) })
            withLock { _subscribedSessions = wanted }
        } catch PiccoloError.closed {
            // Terminal .closed event is already in flight on eventBridge.
        } catch {
            eventBridge.yield(.error(code: "subscribe_failed", message: error.localizedDescription))
        }
    }

    static func statsSleepNanoseconds(for interval: TimeInterval?) -> UInt64? {
        guard let interval, interval.isFinite, interval > 0 else { return nil }
        return max(10_000_000, UInt64(min(interval, 3600) * 1_000_000_000))
    }

    func startStatsLoop() {
        guard let sleepNs = Self.statsSleepNanoseconds(for: config.statsInterval) else {
            cancelStatsTask()
            return
        }
        let prev = withLock { () -> Task<Void, Never>? in
            let t = statsTask
            statsTask = nil
            guard !_isLeaving else { return t }
            statsTask = Task { [weak self] in
                while !Task.isCancelled {
                    try? await Task.sleep(nanoseconds: sleepNs)
                    guard !Task.isCancelled, let self else { break }
                    guard self.client.state == .attached else { continue }
                    let seq = self.withLock { () -> UInt64 in
                        self._qst1Seq &+= 1
                        return self._qst1Seq
                    }
                    let (tracks, health) = self.audio.adapter.qst1Snapshot()
                    _ = self.client.sendStats(seq: seq, isFinal: false, tracks: tracks, health: health)
                    let played = tracks.reduce(0) { max($0, $1.playedMs) }
                    let drops = tracks.reduce(0) { $0 &+ $1.underruns }
                    self.audio.recordStats(playedMs: played, underruns: drops)
                }
            }
            return t
        }
        prev?.cancel()
    }
}
