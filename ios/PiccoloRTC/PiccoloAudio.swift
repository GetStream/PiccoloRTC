import AVFoundation
import Foundation
import PiccoloOpusCore
import PiccoloTransportBridge
import QuicAudioSignalCore

/// Thin Apple audio hardware adapter over the shared Rust `MediaEngine` (`QuicAudioSignalCore`)
/// and plain `libopus 1.6.1` (`PiccoloOpusCore`).
///
/// All RTP packetization, RFC 2198 RED (0..3), RFC 4588 RTX, RTCP SR/RR/NACK feedback,
/// RED-coupled bitrate control, adaptive NetEQ jitter buffering, WSOLA TSM, mixing, RMS
/// metering, and QST1 accounting live once in Rust (`crates/media-base/src/engine.rs`).
/// This file owns only `AVAudioSession`, `AVAudioEngine`, `AVAudioConverter`, lock-free
/// SPSC rings (`PiccoloFloatRing`), route/interruption observers, and `workQueue` serialization.
public final class AudioEngine: @unchecked Sendable {
    public static let sampleRate: Double = 48_000
    public static let frameSamples: Int = 960
    public static let maxOpusFrameBytes: Int = 1_275
    public static let maxReceivers: Int = 16
    public static let defaultBitrateBps: Int32 = 32_000
    public static let defaultLossHintPercent: Int32 = 0
    public static let maxLossHintPercent: Int32 = 50
    public static let defaultPayloadType: UInt8 = 111
    public static let defaultREDPayloadType: UInt8 = 63
    public static let defaultRTXPayloadType: UInt8 = 112
    public static let defaultOpusFmtp: String = "minptime=10;useinbandfec=1"

    public typealias AudioProcessor = @Sendable (UnsafeMutableBufferPointer<Float>) -> Void

    final class FloatRing: @unchecked Sendable {
        let raw: OpaquePointer
        let capacity: Int

        private static func nextPow2(_ v: Int) -> Int {
            guard v > 2 else { return 2 }
            var x = v - 1
            x |= x >> 1
            x |= x >> 2
            x |= x >> 4
            x |= x >> 8
            x |= x >> 16
            x |= x >> 32
            return x + 1
        }

        init(capacity: Int) {
            guard let ptr = PiccoloFloatRingCreate(capacity) else {
                preconditionFailure("PiccoloFloatRingCreate failed for capacity \(capacity)")
            }
            self.raw = ptr
            self.capacity = Self.nextPow2(capacity)
        }

        deinit {
            PiccoloFloatRingDestroy(raw)
        }

        func reset() {
            PiccoloFloatRingReset(raw)
        }

        @inline(__always)
        func write(from src: UnsafePointer<Float>, count: Int, stride: Int = 1) -> Int {
            PiccoloFloatRingWrite(raw, src, count, stride)
        }

        @inline(__always)
        func read(into dst: UnsafeMutablePointer<Float>, count: Int) -> Int {
            PiccoloFloatRingRead(raw, dst, count)
        }

        func available() -> Int { PiccoloFloatRingAvailable(raw) }

        func freeSpace() -> Int { max(0, capacity - available()) }

        func takeOverflowCount() -> UInt32 {
            PiccoloFloatRingTakeOverflowCount(raw)
        }

        func takeUnderflowCount() -> UInt32 {
            PiccoloFloatRingTakeUnderflowCount(raw)
        }

        func maxRead() -> Int {
            PiccoloFloatRingMaxRead(raw)
        }
    }

    private struct StatsSnapshot: Sendable {
        var tracks: [RxStats]
        var health: AudioHealth
    }

    private static let statsPublishIntervalMs: UInt64 = 200
    private static let maxCaptureReadsPerTick = 2
    private static let maxCaptureFramesPerTick = 4
    weak var mediaClient: PiccoloClient?
    private static let emitRTP: QAMediaEmitFn = { collectPacket($0, $1, $2, rtcp: false) }
    private static let emitRTCP: QAMediaEmitFn = { collectPacket($0, $1, $2, rtcp: true) }

    private static func collectPacket(
        _ ctx: UnsafeMutableRawPointer?, _ data: UnsafePointer<UInt8>?, _ len: Int, rtcp: Bool
    ) -> Bool {
        guard let ctx, let data, len > 0 else { return false }
        let engine = Unmanaged<AudioEngine>.fromOpaque(ctx).takeUnretainedValue()
        let cb = rtcp ? engine.sendRTCP : engine.onRTP
        guard let cb else { return false }
        return cb(Data(bytes: data, count: len))
    }

    private static let opusVTable: QAMediaCodecVTable = QAMediaCodecVTable(
        struct_size: UInt32(MemoryLayout<QAMediaCodecVTable>.size),
        _pad: 0,
        encoder_create: { sr, ch, bps in
            qa_opus_encoder_create(sr, ch, bps).map { UnsafeMutableRawPointer($0) }
        },
        encoder_destroy: { ptr in
            if let ptr { qa_opus_encoder_destroy(OpaquePointer(ptr)) }
        },
        encoder_set_bitrate: { ptr, bps in
            guard let ptr else { return -1 }
            return qa_opus_encoder_set_bitrate(OpaquePointer(ptr), bps)
        },
        encoder_set_dtx: { ptr, en in
            guard let ptr else { return -1 }
            return qa_opus_encoder_set_dtx(OpaquePointer(ptr), en)
        },
        encoder_set_packet_loss_perc: { ptr, pct in
            guard let ptr else { return -1 }
            return qa_opus_encoder_set_packet_loss_perc(OpaquePointer(ptr), pct)
        },
        encode_float: { ptr, pcm, n, out, cap in
            guard let ptr else { return -1 }
            return qa_opus_encode_float(OpaquePointer(ptr), pcm, n, out, cap)
        },
        decoder_create: { sr, ch in
            qa_opus_decoder_create(sr, ch).map { UnsafeMutableRawPointer($0) }
        },
        decoder_destroy: { ptr in
            if let ptr { qa_opus_decoder_destroy(OpaquePointer(ptr)) }
        },
        decode_float: { ptr, pkt, plen, out, n, fec in
            guard let ptr else { return -1 }
            return qa_opus_decode_float(OpaquePointer(ptr), pkt, plen, out, n, fec)
        },
        decoder_reset: { ptr in
            guard let ptr else { return -1 }
            return qa_opus_decoder_reset(OpaquePointer(ptr))
        }
    )

    private var engine = AVAudioEngine()
    private var sourceNode: AVAudioSourceNode?
    private var sinkNode: AVAudioSinkNode?
    let workQueue = DispatchQueue(label: "io.getstream.piccolo.audio", qos: .userInteractive)
    private let workQueueKey = DispatchSpecificKey<Bool>()
    private let levelCallbackQueue = DispatchQueue(label: "io.getstream.piccolo.audio.levels", qos: .userInitiated)

    private let monoFormat: AVAudioFormat
    private let captureRing = FloatRing(capacity: 48_000)
    let playoutRing = FloatRing(capacity: 9_600)
    private var audioTimer: DispatchSourceTimer?

    private let media: OpaquePointer

    private let statsLock = UnfairLock()
    private var cachedStats = StatsSnapshot(tracks: [], health: .init())
    private var _playoutRingUnderflows: UInt64 = 0

    var playoutRingUnderflows: UInt64 {
        statsLock.withLock { _playoutRingUnderflows }
    }

    func noteUplinkDrop() {
        workQueue.async { [weak self] in
            guard let self else { return }
            qa_signal_media_note_uplink_drops(self.media, 1)
        }
    }
    private let levelsLock = UnfairLock()
    private var _levels: AudioLevels = .zero
    private static let maxInboundRTPQueue = 256
    private static let maxInboundRTCPQueue = 64
    private static let maxInboundDrainBatch = 64
    private let inboundRTPLock = UnfairLock()
    private var inboundRTPQueue = BoundedRing<(UInt64, InboundRTPPacket)>(capacity: maxInboundRTPQueue)
    private var inboundRTPDrainScheduled = false
    private let inboundRTCPLock = UnfairLock()
    private var inboundRTCPQueue = BoundedRing<(UInt64, Data)>(capacity: maxInboundRTCPQueue)
    private var inboundRTCPDrainScheduled = false
    private let sessionGenLock = UnfairLock()
    private var _receiverGenSnapshot: UInt64 = 0
    private let configLock = UnfairLock()
    private var _managesAudioSession = true
    private var _onRouteChange: (@Sendable () -> Void)?
    private var _onEngineFailure: (@Sendable (Error) -> Void)?

    // workQueue-confined state
    var sessionGen: UInt64 = 0
    var receiverGen: UInt64 = 0
    private var maxSeenGeneration: UInt32 = 0
    var started = false
    private var inEmitCallback = false
    private var pendingStop = false
    var captureEnabled = true
    var preferredRoute: AudioRoute?
    private var explicitInputDeviceUID: String?
    private var autoPinnedEarpieceInput = false
    private var deferredInterruptionMinGen: UInt64?
    var interrupted = false
    var pendingConfigChange = false
    var restarting = false
    private var restartingMinGen: UInt64?
    private var muted = false
    private var outputMuted = false
    private var voiceProcessingEnabled = false
    var sessionActivated = false
    var configChangeDebounceMs: UInt64 = 120
    var restartRetryDelaysMs: [UInt64] = [150, 300, 600]
    private var configChangeWorkItem: DispatchWorkItem?
    private var restartRetryWorkItem: DispatchWorkItem?
    var lastInputSampleRate: Double = 0
    var lastInputChannels: AVAudioChannelCount = 0
    var lastOutputSampleRate: Double = 0
    var lastOutputChannels: AVAudioChannelCount = 0
    var lastIOBufferDuration: TimeInterval = 0
    var lastInputPortUID: String?
    var lastOutputPortUID: String?
    var lastRouteSnapshot: AudioRoute = .unknown
    #if os(iOS)
    var activateSession: () throws -> Void = {
        try AVAudioSession.sharedInstance().setActive(true)
    }
    var startEngine: (AVAudioEngine) throws -> Void = { engine in
        try engine.start()
    }
    #endif
    var onEngineFailure: (@Sendable (Error) -> Void)? {
        get { configLock.withLock { _onEngineFailure } }
        set { configLock.withLock { _onEngineFailure = newValue } }
    }
    var nowMsProvider: @Sendable () -> UInt64 = { DispatchTime.now().uptimeNanoseconds / 1_000_000 }
    private var bitrateBps: Int32 = defaultBitrateBps
    private var dtxEnabled = true
    private var echoCancellation = true
    private(set) var lossHintPercent: Int32 = defaultLossHintPercent
    private var resampler: AVAudioConverter?
    private var resampleInBuf: AVAudioPCMBuffer?
    private var resampleOutBuf: AVAudioPCMBuffer?
    private var captureReadScratch = [Float](repeating: 0, count: 4_800)
    private var frameFIFO = [Float]()
    private var frameFIFOReadOffset: Int = 0
    var encodeScratch = [Float](repeating: 0, count: frameSamples)
    private var renderScratch = [Float](repeating: 0, count: frameSamples)
    private var statsScratch = [QAMediaTrackStats](repeating: QAMediaTrackStats(), count: maxReceivers)
    private static let maxAudioLevelEntries = 2 * maxReceivers + 1
    private struct AudioLevelKey: Hashable, Sendable {
        let isLocal: Bool
        let participantID: UInt32
        let trackID: UInt32
    }
    private var audioLevelScratch = [QAMediaAudioLevel](repeating: QAMediaAudioLevel(), count: maxAudioLevelEntries)
    private var audioLevelIntervalMs: UInt32 = 0
    private let pendingLevelLock = UnfairLock()
    private var pendingLevels: [AudioLevelKey: ParticipantAudioLevel] = [:]
    private var pendingLevelHandler: (@Sendable ([ParticipantAudioLevel]) -> Void)?
    private var pendingLevelGen: UInt64 = 0
    private var pendingLevelIntervalMs: UInt32 = 0
    private var levelDrainScheduled = false
    private var lastStatsPublishMs: UInt64 = 0

    var sendSSRC: UInt32 = 0
    var sendPT: UInt8 = defaultPayloadType
    var redEnabled: Bool = true
    var rtxEnabled: Bool = true
    var redPayloadType: UInt8 = defaultREDPayloadType
    var rtxPayloadType: UInt8 = defaultRTXPayloadType
    var rtxSSRC: UInt32 = 0
    var isQUICTransport: @Sendable () -> Bool = { false }
    var sendRTCP: (@Sendable (Data) -> Bool)?
    var onRTP: (@Sendable (Data) -> Bool)?
    /// Suppresses encoding while `startEarly()` is warming up capture before the
    /// transport has queued `Attach`, preventing pre-connect `uplinkDrops` and
    /// unsent `rtx_history` entries. Latches off once `cachedMediaCapable()` is true.
    private var awaitingInitialMedia: Bool = false
    private var captureProcessor: AudioProcessor?
    private var observerTokens: [NSObjectProtocol] = []

    public var managesAudioSession: Bool {
        get { configLock.withLock { _managesAudioSession } }
        set { configLock.withLock { _managesAudioSession = newValue } }
    }

    public var onRouteChange: (@Sendable () -> Void)? {
        get { configLock.withLock { _onRouteChange } }
        set { configLock.withLock { _onRouteChange = newValue } }
    }

    public init() {
        self.monoFormat = AVAudioFormat(
            commonFormat: .pcmFormatFloat32,
            sampleRate: Self.sampleRate,
            channels: 1,
            interleaved: false
        )!
        var vt = Self.opusVTable
        guard let handle = qa_signal_media_new(&vt, UInt32(Self.defaultBitrateBps)) else {
            preconditionFailure("qa_signal_media_new returned nil")
        }
        self.media = handle
        self.frameFIFO.reserveCapacity(Self.frameSamples * 4)
        workQueue.setSpecific(key: workQueueKey, value: true)
    }

    deinit {
        stop()
        qa_signal_media_free(media)
    }

    private func onWorkQueue<T>(_ body: () throws -> T) rethrows -> T {
        if DispatchQueue.getSpecific(key: workQueueKey) == true {
            return try body()
        }
        return try workQueue.sync(execute: body)
    }

    public func setMuted(_ muted: Bool) {
        workQueue.async {
            let unmuting = self.muted && !muted
            self.muted = muted
            if unmuting {
                self.discardCaptureBuffered()
            }
            qa_signal_media_set_muted(self.media, muted)
        }
    }

    private func discardCaptureBuffered() {
        _ = captureRing.takeOverflowCount()
        let maxDrain = captureRing.capacity + captureReadScratch.count
        var drained = 0
        while drained < maxDrain {
            let got = captureReadScratch.withUnsafeMutableBufferPointer { ptr -> Int in
                captureRing.read(into: ptr.baseAddress!, count: ptr.count)
            }
            if got == 0 { break }
            drained += got
        }
        frameFIFO.removeAll(keepingCapacity: true)
        frameFIFOReadOffset = 0
        resampler?.reset()
    }

    public func setOutputMuted(_ muted: Bool) {
        workQueue.async {
            self.outputMuted = muted
            self.engine.mainMixerNode.outputVolume = muted ? 0.0 : 1.0
        }
    }

    #if os(iOS)
    private static func audioSessionOptions(includeDefaultToSpeaker: Bool) -> AVAudioSession.CategoryOptions {
        #if compiler(>=6.2)
        var opts: AVAudioSession.CategoryOptions = [.allowBluetoothHFP]
        #else
        var opts: AVAudioSession.CategoryOptions = [.allowBluetooth]
        #endif
        if includeDefaultToSpeaker {
            opts.insert(.defaultToSpeaker)
        }
        return opts
    }

    private func clearAutoPinnedInputLocked(_ session: AVAudioSession) {
        guard autoPinnedEarpieceInput else { return }
        autoPinnedEarpieceInput = false
        if let uid = explicitInputDeviceUID,
           let port = session.availableInputs?.first(where: { $0.uid == uid }) {
            try? session.setPreferredInput(port)
        } else {
            try? session.setPreferredInput(nil)
        }
    }

    private func applySpeakerRouteLocked(_ session: AVAudioSession) {
        preferredRoute = .speaker
        if captureEnabled && started {
            try? session.setCategory(
                .playAndRecord,
                mode: .voiceChat,
                options: Self.audioSessionOptions(includeDefaultToSpeaker: true)
            )
        }
        if !session.currentRoute.outputs.contains(where: { $0.portType == .builtInSpeaker }) {
            try? session.overrideOutputAudioPort(.speaker)
        }
        clearAutoPinnedInputLocked(session)
    }

    private func applyEarpieceRouteLocked(_ session: AVAudioSession, updateCategory: Bool) {
        preferredRoute = .earpiece
        if updateCategory && captureEnabled && started {
            try? session.setCategory(
                .playAndRecord,
                mode: .voiceChat,
                options: Self.audioSessionOptions(includeDefaultToSpeaker: false)
            )
        }
        try? session.overrideOutputAudioPort(.none)
        let builtInMic = session.availableInputs?.first(where: { $0.portType == .builtInMic })
        autoPinnedEarpieceInput = (builtInMic != nil)
        try? session.setPreferredInput(builtInMic)
    }

    private static func route(for portType: AVAudioSession.Port) -> AudioRoute {
        switch portType {
        case .builtInSpeaker: return .speaker
        case .builtInReceiver: return .earpiece
        case .bluetoothHFP, .bluetoothA2DP, .bluetoothLE: return .bluetooth
        case .headphones, .headsetMic, .usbAudio, .lineOut: return .wired
        default: return .unknown
        }
    }
    #endif

    public var currentRoute: AudioRoute {
        #if os(iOS)
        guard let port = AVAudioSession.sharedInstance().currentRoute.outputs.first else {
            return .unknown
        }
        return Self.route(for: port.portType)
        #else
        return .unknown
        #endif
    }

    public var inputDevices: [AudioDevice] {
        #if os(iOS)
        let inputs = AVAudioSession.sharedInstance().availableInputs ?? []
        return inputs.map {
            AudioDevice(id: $0.uid, name: $0.portName, kind: .input, route: Self.route(for: $0.portType))
        }
        #else
        return []
        #endif
    }

    public var outputDevices: [AudioDevice] {
        #if os(iOS)
        let session = AVAudioSession.sharedInstance()
        var seen = Set<String>(["speaker", "earpiece"])
        var result: [AudioDevice] = [
            AudioDevice(id: "speaker", name: "Speaker", kind: .output, route: .speaker),
            AudioDevice(id: "earpiece", name: "Earpiece", kind: .output, route: .earpiece),
        ]
        let candidates = (session.availableInputs ?? []) + session.currentRoute.outputs
        for port in candidates {
            let r = Self.route(for: port.portType)
            guard r == .bluetooth || r == .wired else { continue }
            guard seen.insert(port.uid).inserted else { continue }
            result.append(AudioDevice(id: port.uid, name: port.portName, kind: .output, route: r))
        }
        return result
        #else
        return []
        #endif
    }

    public func setInputDevice(_ id: String?) {
        #if os(iOS)
        workQueue.async {
            guard self.managesAudioSession else { return }
            let session = AVAudioSession.sharedInstance()
            self.explicitInputDeviceUID = id
            self.autoPinnedEarpieceInput = false
            if let id {
                if let port = session.availableInputs?.first(where: { $0.uid == id }) {
                    try? session.setPreferredInput(port)
                }
            } else {
                try? session.setPreferredInput(nil)
            }
            self.onRouteChange?()
        }
        #endif
    }

    public func setOutputDevice(_ id: String?) {
        #if os(iOS)
        workQueue.async {
            guard self.managesAudioSession else { return }
            let session = AVAudioSession.sharedInstance()
            switch id {
            case "speaker":
                self.applySpeakerRouteLocked(session)
            case "earpiece":
                self.applyEarpieceRouteLocked(session, updateCategory: true)
            case nil:
                self.preferredRoute = nil
                if self.captureEnabled && self.started {
                    try? session.setCategory(
                        .playAndRecord,
                        mode: .voiceChat,
                        options: Self.audioSessionOptions(includeDefaultToSpeaker: true)
                    )
                }
                try? session.overrideOutputAudioPort(.none)
                self.clearAutoPinnedInputLocked(session)
            case let uid?:
                self.preferredRoute = nil
                try? session.overrideOutputAudioPort(.none)
                if let port = session.availableInputs?.first(where: { $0.uid == uid }) {
                    try? session.setPreferredInput(port)
                }
            }
            self.onRouteChange?()
        }
        #endif
    }

    public func setRoute(_ route: AudioRoute) {
        #if os(iOS)
        workQueue.async {
            guard self.managesAudioSession else { return }
            let session = AVAudioSession.sharedInstance()
            self.preferredRoute = route
            switch route {
            case .speaker:
                self.applySpeakerRouteLocked(session)
            case .earpiece:
                self.applyEarpieceRouteLocked(session, updateCategory: true)
            case .unknown:
                try? session.overrideOutputAudioPort(.none)
                try? session.setPreferredInput(nil)
            case .bluetooth:
                try? session.overrideOutputAudioPort(.none)
                if let bt = session.availableInputs?.first(where: {
                    $0.portType == .bluetoothHFP || $0.portType == .bluetoothLE
                }) {
                    try? session.setPreferredInput(bt)
                }
            case .wired:
                try? session.overrideOutputAudioPort(.none)
                if let wired = session.availableInputs?.first(where: {
                    $0.portType == .headsetMic || $0.portType == .usbAudio
                }) {
                    try? session.setPreferredInput(wired)
                }
            }
            self.onRouteChange?()
        }
        #endif
    }

    public var levels: AudioLevels {
        levelsLock.withLock { _levels }
    }

    public func setBitrate(_ bitrateBps: Int32) {
        workQueue.async {
            let clamped = max(12_000, min(64_000, bitrateBps))
            self.bitrateBps = clamped
            qa_signal_media_set_bitrate(self.media, UInt32(clamped))
        }
    }

    public func setDTX(_ enabled: Bool) {
        workQueue.async {
            self.dtxEnabled = enabled
            qa_signal_media_set_dtx(self.media, enabled)
        }
    }

    public func onPathChanged() {
        workQueue.async {
            qa_signal_media_on_path_changed(self.media)
        }
    }

    public func setLossHint(_ percent: Int32) {
        workQueue.async {
            let clamped = max(0, min(Self.maxLossHintPercent, percent))
            self.lossHintPercent = clamped
            qa_signal_media_set_loss_hint(self.media, UInt8(clamped))
        }
    }

    public func setEchoCancellation(_ enabled: Bool) {
        workQueue.async {
            guard self.echoCancellation != enabled else { return }
            self.echoCancellation = enabled
            #if os(iOS)
            if self.started && self.captureEnabled {
                if self.interrupted {
                    self.pendingConfigChange = true
                    return
                }
                self.restartLocked(reconfigureSession: false)
            }
            #endif
        }
    }

    public func setProcessor(_ processor: AudioProcessor?) {
        workQueue.async { self.captureProcessor = processor }
    }

    /// Registers the single smoothed audio level handler (local + remote). Passing `nil` disables metering.
    public func setAudioLevelHandler(
        intervalMs: UInt32 = 100,
        _ handler: (@Sendable ([ParticipantAudioLevel]) -> Void)?
    ) {
        let clamped: UInt32 = handler == nil ? 0 : (intervalMs == 0 ? 100 : min(2_000, max(20, intervalMs)))
        let gen = pendingLevelLock.withLock { () -> UInt64 in
            pendingLevelGen &+= 1
            pendingLevelHandler = handler
            pendingLevelIntervalMs = clamped
            if handler == nil {
                pendingLevels.removeAll(keepingCapacity: true)
            }
            return pendingLevelGen
        }
        workQueue.async {
            let targetInterval = self.pendingLevelLock.withLock { () -> UInt32? in
                guard self.pendingLevelGen == gen else { return nil }
                return self.pendingLevelIntervalMs
            }
            guard let targetInterval else { return }
            self.audioLevelIntervalMs = targetInterval
            qa_signal_media_set_audio_level_interval_ms(self.media, targetInterval)
        }
    }

    public func configureRedundancy(
        red: Bool,
        rtx: Bool,
        redPayloadType: UInt8 = AudioEngine.defaultREDPayloadType,
        rtxPayloadType: UInt8 = AudioEngine.defaultRTXPayloadType,
        rtxSSRC: UInt32,
        isQUIC: @escaping @Sendable () -> Bool,
        sendRTCP: @escaping @Sendable (Data) -> Bool
    ) {
        workQueue.async {
            self.redEnabled = red
            self.rtxEnabled = rtx
            self.redPayloadType = redPayloadType
            self.rtxPayloadType = rtxPayloadType
            self.rtxSSRC = rtxSSRC
            self.isQUICTransport = isQUIC
            self.sendRTCP = sendRTCP
            if self.started { self.syncTxConfig(preserveClock: true) }
        }
    }

    public func start(
        ssrc: UInt32,
        payloadType: UInt8 = AudioEngine.defaultPayloadType,
        onRTP: @escaping @Sendable (Data) -> Bool
    ) throws {
        try start(ssrc: ssrc, payloadType: payloadType, captureEnabled: true, onRTP: onRTP)
    }

    public func start(
        ssrc: UInt32,
        payloadType: UInt8 = AudioEngine.defaultPayloadType,
        captureEnabled: Bool,
        onRTP: @escaping @Sendable (Data) -> Bool
    ) throws {
        guard payloadType <= 127 else {
            throw PiccoloError.invalidArgument("payloadType must be <= 127")
        }
        try onWorkQueue {
            let upgrading = started && captureEnabled && !self.captureEnabled
            if started {
                if upgrading {
                    if interrupted {
                        self.captureEnabled = true
                        self.sendSSRC = ssrc
                        self.sendPT = payloadType
                        self.onRTP = onRTP
                        _ = syncTxConfig(preserveClock: true)
                        self.pendingConfigChange = true
                        return
                    }
                    stopLocked(deactivateSession: false, preserveReceivers: true)
                } else {
                    return
                }
            }
            do {
                try startLocked(
                    ssrc: ssrc,
                    payloadType: payloadType,
                    preserveReceivers: upgrading,
                    captureEnabled: captureEnabled,
                    onRTP: onRTP
                )
            } catch {
                if upgrading {
                    stopLocked(deactivateSession: false, preserveReceivers: true)
                } else {
                    stopLocked()
                }
                throw error
            }
        }
    }

    public func stop() {
        onWorkQueue {
            if inEmitCallback {
                pendingStop = true
                return
            }
            stopLocked()
        }
    }

    private func finishEmitCallback() {
        inEmitCallback = false
        if pendingStop {
            pendingStop = false
            stopLocked()
        }
    }

    public func enqueueInboundRTP(_ pkt: InboundRTPPacket) {
        let gen = sessionGenLock.withLock { _receiverGenSnapshot }
        let shouldSchedule = inboundRTPLock.withLock { () -> Bool in
            inboundRTPQueue.pushOverwriteOldest((gen, pkt))
            if !inboundRTPDrainScheduled {
                inboundRTPDrainScheduled = true
                return true
            }
            return false
        }
        if shouldSchedule {
            scheduleInboundRTPDrain()
        }
    }

    private func scheduleInboundRTPDrain() {
        workQueue.async { [weak self] in
            self?.drainInboundRTPBatch()
        }
    }

    private func triggerInboundRTPDrain() {
        let shouldSchedule = inboundRTPLock.withLock { () -> Bool in
            if !inboundRTPQueue.isEmpty && !inboundRTPDrainScheduled {
                inboundRTPDrainScheduled = true
                return true
            }
            return false
        }
        if shouldSchedule {
            scheduleInboundRTPDrain()
        }
    }

    private func drainInboundRTPBatch() {
        var processed = 0
        while processed < Self.maxInboundDrainBatch {
            guard started else {
                inboundRTPLock.withLock { inboundRTPDrainScheduled = false }
                return
            }
            guard let item = inboundRTPLock.withLock({ () -> (UInt64, InboundRTPPacket)? in
                guard let popped = inboundRTPQueue.pop() else {
                    inboundRTPDrainScheduled = false
                    return nil
                }
                return popped
            }) else {
                return
            }
            processed += 1
            guard receiverGen == item.0 else { continue }
            handleInboundRTP(item.1)
        }
        let hasMore = inboundRTPLock.withLock { () -> Bool in
            let more = !inboundRTPQueue.isEmpty
            if !more {
                inboundRTPDrainScheduled = false
            }
            return more
        }
        if hasMore {
            scheduleInboundRTPDrain()
        }
    }

    public func enqueueInboundRTCP(_ data: Data) {
        let gen = sessionGenLock.withLock { _receiverGenSnapshot }
        let shouldSchedule = inboundRTCPLock.withLock { () -> Bool in
            inboundRTCPQueue.pushOverwriteOldest((gen, data))
            if !inboundRTCPDrainScheduled {
                inboundRTCPDrainScheduled = true
                return true
            }
            return false
        }
        if shouldSchedule {
            scheduleInboundRTCPDrain()
        }
    }

    private func scheduleInboundRTCPDrain() {
        workQueue.async { [weak self] in
            self?.drainInboundRTCPBatch()
        }
    }

    private func drainInboundRTCPBatch() {
        var processed = 0
        while processed < Self.maxInboundDrainBatch {
            guard let item = inboundRTCPLock.withLock({ () -> (UInt64, Data)? in
                guard let popped = inboundRTCPQueue.pop() else {
                    inboundRTCPDrainScheduled = false
                    return nil
                }
                return popped
            }) else {
                return
            }
            processed += 1
            guard started, receiverGen == item.0 else { continue }
            handleInboundRTCP(item.1)
        }
        let hasMore = inboundRTCPLock.withLock { () -> Bool in
            let more = !inboundRTCPQueue.isEmpty
            if !more {
                inboundRTCPDrainScheduled = false
            }
            return more
        }
        if hasMore {
            scheduleInboundRTCPDrain()
        }
    }

    public func dropReceiver(sessionID: String) {
        guard !sessionID.isEmpty else { return }
        inboundRTPLock.withLock {
            inboundRTPQueue.removeAll { $0.1.publisherSessionID == sessionID }
        }
        workQueue.async {
            self.inboundRTPLock.withLock {
                self.inboundRTPQueue.removeAll { $0.1.publisherSessionID == sessionID }
            }
            sessionID.withCString { qa_signal_media_drop_session(self.media, $0) }
            self.publishStatsSnapshot(force: true)
        }
    }

    public func qst1Snapshot() -> ([RxStats], AudioHealth) {
        let snap = statsLock.withLock { cachedStats }
        return (snap.tracks, snap.health)
    }

    public func flushStatsSnapshot() {
        onWorkQueue {
            self.publishStatsSnapshot(force: true)
        }
    }

    // MARK: - workQueue-confined Rust MediaEngine bridges

    @discardableResult
    func syncTxConfig(preserveClock: Bool) -> Bool {
        var cfg = QAMediaTxConfig(
            struct_size: UInt32(MemoryLayout<QAMediaTxConfig>.size),
            ssrc: sendSSRC,
            rtx_ssrc: rtxSSRC,
            payload_type: sendPT,
            rtx_pt: rtxPayloadType,
            red_pt: redPayloadType,
            red: redEnabled,
            rtx: rtxEnabled,
            publish: captureEnabled,
            dtx: dtxEnabled,
            preserve_clock: preserveClock,
            bitrate_bps: UInt32(max(12_000, min(64_000, bitrateBps))),
            initial_seq: preserveClock ? 0 : UInt16.random(in: 0...UInt16.max),
            initial_rtx_seq: preserveClock ? 0 : UInt16.random(in: 0...UInt16.max),
            initial_ts: preserveClock ? 0 : UInt32.random(in: 0...UInt32.max)
        )
        guard qa_signal_media_configure_tx(media, &cfg) else { return false }
        qa_signal_media_set_muted(media, muted)
        qa_signal_media_set_loss_hint(media, UInt8(max(0, min(Self.maxLossHintPercent, lossHintPercent))))
        return true
    }

    func startLocked(
        ssrc: UInt32,
        payloadType: UInt8,
        preserveClock: Bool = false,
        preserveReceivers: Bool = false,
        reconfigureSession: Bool = true,
        captureEnabled: Bool = true,
        onRTP: @escaping @Sendable (Data) -> Bool
    ) throws {
        if managesAudioSession && reconfigureSession {
            try configureAudioSession(captureEnabled: captureEnabled)
        }
        self.captureEnabled = captureEnabled

        var inputNode: AVAudioInputNode?
        var hwFormat: AVAudioFormat?
        if captureEnabled {
            let input = engine.inputNode
            #if os(iOS)
            if input.isVoiceProcessingEnabled != echoCancellation {
                #if targetEnvironment(simulator)
                try? input.setVoiceProcessingEnabled(echoCancellation)
                #else
                try input.setVoiceProcessingEnabled(echoCancellation)
                #endif
            }
            voiceProcessingEnabled = input.isVoiceProcessingEnabled
            #endif
            let fmt = input.outputFormat(forBus: 0)
            guard fmt.sampleRate > 0, fmt.channelCount > 0, fmt.commonFormat == .pcmFormatFloat32 else {
                throw PiccoloError.audioStartFailed("invalid input hardware format")
            }
            inputNode = input
            hwFormat = fmt
            lastInputSampleRate = fmt.sampleRate
            lastInputChannels = fmt.channelCount
        } else {
            #if os(iOS)
            if voiceProcessingEnabled {
                try? engine.inputNode.setVoiceProcessingEnabled(false)
                voiceProcessingEnabled = false
            }
            #endif
            lastInputSampleRate = 0
            lastInputChannels = 0
        }
        let outFmt = engine.outputNode.outputFormat(forBus: 0)
        lastOutputSampleRate = outFmt.sampleRate
        lastOutputChannels = outFmt.channelCount
        #if os(iOS)
        let curSession = AVAudioSession.sharedInstance()
        lastIOBufferDuration = curSession.ioBufferDuration
        lastInputPortUID = curSession.currentRoute.inputs.first?.uid
        lastOutputPortUID = curSession.currentRoute.outputs.first?.uid
        #endif
        lastRouteSnapshot = currentRoute

        self.sendSSRC = ssrc
        self.sendPT = payloadType
        self.onRTP = onRTP
        if !preserveClock && !preserveReceivers {
            qa_signal_media_clear_receivers(media)
            self.maxSeenGeneration = 0
        }
        guard syncTxConfig(preserveClock: preserveClock) else {
            throw PiccoloError.audioStartFailed("invalid media configuration or encoder initialization failed")
        }
        self.frameFIFO.removeAll(keepingCapacity: true)
        self.frameFIFOReadOffset = 0
        self.lastStatsPublishMs = 0
        self.captureRing.reset()
        if !preserveReceivers && sourceNode == nil && !engine.isRunning {
            self.playoutRing.reset()
        }
        self.sessionGen &+= 1
        let activeGen = self.sessionGen
        let activeReceiverGen = self.receiverGen
        sessionGenLock.withLock { _receiverGenSnapshot = activeReceiverGen }
        self.interrupted = false

        if let hwFormat, hwFormat.sampleRate != Self.sampleRate || hwFormat.channelCount != 1 {
            try installResampler(for: hwFormat)
        } else {
            clearResampler()
        }

        let outRing = self.playoutRing
        let node = AVAudioSourceNode(format: monoFormat) { _, _, frameCount, audioBufferList -> OSStatus in
            let abl = UnsafeMutableAudioBufferListPointer(audioBufferList)
            guard !abl.isEmpty, let dst = abl[0].mData?.assumingMemoryBound(to: Float.self) else {
                return noErr
            }
            let maxFloats = Int(abl[0].mDataByteSize) / MemoryLayout<Float>.size
            let n = min(Int(frameCount), maxFloats)
            let got = outRing.read(into: dst, count: n)
            if got < n {
                dst.advanced(by: got).initialize(repeating: 0, count: n - got)
            }
            abl[0].mDataByteSize = UInt32(n * MemoryLayout<Float>.size)
            return noErr
        }
        self.sourceNode = node
        engine.attach(node)
        engine.connect(node, to: engine.mainMixerNode, format: monoFormat)
        engine.mainMixerNode.outputVolume = outputMuted ? 0.0 : 1.0

        // Follow the device clock. Dynamically expand target playout when CoreAudio uses larger slices (e.g. lock screen).
        let timer = DispatchSource.makeTimerSource(queue: workQueue)
        timer.schedule(deadline: .now(), repeating: .milliseconds(5))
        timer.setEventHandler { [weak self] in
            guard let self, self.started, !self.interrupted, self.sessionGen == activeGen else { return }
            self.refillPlayoutRing(activeGen: activeGen)
            if captureEnabled, self.started, self.sessionGen == activeGen,
               self.captureRing.available() > 0 || (self.frameFIFO.count - self.frameFIFOReadOffset) >= Self.frameSamples {
                self.drainCaptureRing(activeGen: activeGen)
            }
            if self.started, self.sessionGen == activeGen {
                self.pollAudioLevelsLocked()
            }
        }
        timer.resume()
        self.audioTimer = timer

        if let input = inputNode, let hwFormat {
            let inRing = self.captureRing
            let isInterleaved = hwFormat.isInterleaved
            let sink = AVAudioSinkNode { _, frameCount, audioBufferList -> OSStatus in
                let abl = UnsafeMutableAudioBufferListPointer(UnsafeMutablePointer(mutating: audioBufferList))
                guard !abl.isEmpty, let src = abl[0].mData?.assumingMemoryBound(to: Float.self) else {
                    return noErr
                }
                let maxFloats = Int(abl[0].mDataByteSize) / MemoryLayout<Float>.size
                let stride = isInterleaved ? max(1, Int(abl[0].mNumberChannels)) : 1
                let n = min(Int(frameCount), maxFloats / stride)
                guard n > 0 else { return noErr }
                _ = inRing.write(from: src, count: n, stride: stride)
                return noErr
            }
            self.sinkNode = sink
            engine.attach(sink)
            engine.connect(input, to: sink, format: hwFormat)
        }

        // Seed one silent frame and prepare the graph so VPIO initializes its render/AEC buffers cleanly.
        if playoutRing.available() == 0 && playoutRing.freeSpace() >= Self.frameSamples {
            let zeros = [Float](repeating: 0, count: Self.frameSamples)
            zeros.withUnsafeBufferPointer { ptr in
                _ = playoutRing.write(from: ptr.baseAddress!, count: Self.frameSamples)
            }
        }
        engine.prepare()
        installSessionObservers()
        #if os(iOS)
        try startEngine(engine)
        #else
        try engine.start()
        #endif
        self.started = true
        triggerInboundRTPDrain()
        publishStatsSnapshot(force: true)
    }

    func computeTargetPlayoutSamples(hwBufferFrames: Int, observedMaxFrames: Int) -> Int {
        min(
            playoutRing.capacity - Self.frameSamples,
            max(2 * Self.frameSamples, max(hwBufferFrames, observedMaxFrames) + Self.frameSamples)
        )
    }

    func installResampler(for hwFormat: AVAudioFormat) throws {
        let outCap = AVAudioFrameCount(
            Int(Double(captureReadScratch.count) * (Self.sampleRate / hwFormat.sampleRate)) + 128
        )
        guard let hwMono = AVAudioFormat(
            commonFormat: .pcmFormatFloat32,
            sampleRate: hwFormat.sampleRate,
            channels: 1,
            interleaved: false
        ), let conv = AVAudioConverter(from: hwMono, to: monoFormat),
              let inBuf = AVAudioPCMBuffer(
                  pcmFormat: hwMono,
                  frameCapacity: AVAudioFrameCount(captureReadScratch.count)
              ),
              let outBuf = AVAudioPCMBuffer(pcmFormat: monoFormat, frameCapacity: outCap) else {
            throw PiccoloError.audioStartFailed("failed to create AVAudioConverter resampler")
        }
        conv.sampleRateConverterQuality = AVAudioQuality.medium.rawValue
        self.resampler = conv
        self.resampleInBuf = inBuf
        self.resampleOutBuf = outBuf
    }

    private func clearResampler() {
        self.resampler = nil
        self.resampleInBuf = nil
        self.resampleOutBuf = nil
    }

    func stopLocked(
        deactivateSession: Bool = true,
        preserveReceivers: Bool = false,
        cancelRetries: Bool = true,
        removeObservers: Bool = true
    ) {
        sessionGen &+= 1
        if !preserveReceivers {
            receiverGen &+= 1
        }
        let stoppedReceiverGen = receiverGen
        sessionGenLock.withLock { _receiverGenSnapshot = stoppedReceiverGen }
        let wasStarted = started
        let hadGraph = wasStarted || engine.isRunning || sinkNode != nil || sourceNode != nil
        started = false
        interrupted = false
        pendingConfigChange = false
        restarting = false
        restartingMinGen = nil
        deferredInterruptionMinGen = nil

        configChangeWorkItem?.cancel()
        configChangeWorkItem = nil
        if cancelRetries {
            restartRetryWorkItem?.cancel()
            restartRetryWorkItem = nil
        }

        if removeObservers {
            removeSessionObservers()
        }
        audioTimer?.cancel()
        audioTimer = nil

        if wasStarted || engine.isRunning {
            engine.stop()
        }
        if let sink = sinkNode {
            engine.disconnectNodeInput(sink)
            engine.detach(sink)
            sinkNode = nil
        }
        if let node = sourceNode {
            engine.disconnectNodeOutput(node)
            engine.detach(node)
            sourceNode = nil
        }
        #if os(iOS)
        if voiceProcessingEnabled {
            try? engine.inputNode.setVoiceProcessingEnabled(false)
            voiceProcessingEnabled = false
        }
        #endif
        if hadGraph {
            engine.reset()
        }

        clearResampler()
        if !preserveReceivers {
            qa_signal_media_clear_receivers(media)
            maxSeenGeneration = 0
            inboundRTPLock.withLock { inboundRTPQueue.clear() }
            inboundRTCPLock.withLock { inboundRTCPQueue.clear() }
            var offTx = QAMediaTxConfig(
                struct_size: UInt32(MemoryLayout<QAMediaTxConfig>.size),
                ssrc: 0,
                rtx_ssrc: 0,
                payload_type: sendPT,
                rtx_pt: 0,
                red_pt: 0,
                red: false,
                rtx: false,
                publish: false,
                dtx: dtxEnabled,
                preserve_clock: true,
                bitrate_bps: 0,
                initial_seq: 0,
                initial_rtx_seq: 0,
                initial_ts: 0
            )
            _ = qa_signal_media_configure_tx(media, &offTx)
            if audioLevelIntervalMs > 0 {
                pollAudioLevelsLocked(force: true)
            }
            onRTP = nil
        }
        awaitingInitialMedia = false
        frameFIFO.removeAll(keepingCapacity: true)
        frameFIFOReadOffset = 0
        lastStatsPublishMs = 0
        captureRing.reset()
        if !preserveReceivers && !engine.isRunning {
            playoutRing.reset()
        }
        levelsLock.withLock { _levels = .zero }

        #if os(iOS)
        if deactivateSession && sessionActivated {
            sessionActivated = false
            try? AVAudioSession.sharedInstance().setActive(false, options: .notifyOthersOnDeactivation)
        }
        #endif

        publishStatsSnapshot(force: true)
    }

    private func configureAudioSession(captureEnabled: Bool = true) throws {
        #if os(iOS)
        let session = AVAudioSession.sharedInstance()
        if captureEnabled {
            let opts = Self.audioSessionOptions(includeDefaultToSpeaker: preferredRoute != .earpiece)
            try session.setCategory(.playAndRecord, mode: .voiceChat, options: opts)
        } else {
            try session.setCategory(.playback, mode: .default, options: [])
        }
        try session.setPreferredSampleRate(Self.sampleRate)
        try session.setPreferredIOBufferDuration(0.020)
        try session.setActive(true)
        sessionActivated = true
        if captureEnabled && preferredRoute == .speaker,
           !session.currentRoute.outputs.contains(where: { $0.portType == .builtInSpeaker }) {
            try? session.overrideOutputAudioPort(.speaker)
        }
        #endif
    }

    private func installSessionObservers() {
        #if os(iOS)
        let activeGen = sessionGen
        let nc = NotificationCenter.default
        let cfgObs = nc.addObserver(forName: .AVAudioEngineConfigurationChange, object: engine, queue: nil) { [weak self] _ in
            guard let self else { return }
            self.workQueue.async { self.handleConfigurationChange(expectedGen: activeGen) }
        }
        let intObs = nc.addObserver(forName: AVAudioSession.interruptionNotification, object: nil, queue: nil) { [weak self] note in
            guard let self,
                  let info = note.userInfo,
                  let rawType = info[AVAudioSessionInterruptionTypeKey] as? UInt,
                  let type = AVAudioSession.InterruptionType(rawValue: rawType) else { return }
            let rawReason = info[AVAudioSessionInterruptionReasonKey] as? UInt
            let reason = rawReason.flatMap { AVAudioSession.InterruptionReason(rawValue: $0) }
            let wasSuspended = (reason == .appWasSuspended)
            self.workQueue.async {
                self.handleInterruption(began: type == .began, wasSuspended: wasSuspended, expectedGen: activeGen)
            }
        }
        let routeObs = nc.addObserver(forName: AVAudioSession.routeChangeNotification, object: nil, queue: nil) { [weak self] note in
            guard let self else { return }
            let rawReason = note.userInfo?[AVAudioSessionRouteChangeReasonKey] as? UInt
            let reason = rawReason.flatMap { AVAudioSession.RouteChangeReason(rawValue: $0) }
            self.workQueue.async {
                self.handleRouteChange(reason: reason)
            }
        }
        let resetObs = nc.addObserver(forName: AVAudioSession.mediaServicesWereResetNotification, object: nil, queue: nil) { [weak self] _ in
            guard let self else { return }
            self.workQueue.async { self.handleMediaServicesWereReset(expectedGen: activeGen) }
        }
        let oldTokens = observerTokens
        observerTokens = [cfgObs, intObs, routeObs, resetObs]
        for token in oldTokens {
            nc.removeObserver(token)
        }
        #endif
    }

    #if os(iOS)
    func restartLocked(reconfigureSession: Bool) {
        let preRestartGen = sessionGen
        let ssrc = sendSSRC
        let pt = sendPT
        let cb = onRTP
        let capture = captureEnabled
        stopLocked(deactivateSession: false, preserveReceivers: true, cancelRetries: true, removeObservers: false)
        guard let cb else {
            stopLocked()
            return
        }
        attemptRestartLocked(
            ssrc: ssrc,
            payloadType: pt,
            captureEnabled: capture,
            reconfigureSession: reconfigureSession,
            onRTP: cb,
            minGen: preRestartGen,
            attempt: 0
        )
    }

    private func attemptRestartLocked(
        ssrc: UInt32,
        payloadType: UInt8,
        captureEnabled: Bool,
        reconfigureSession: Bool,
        onRTP: @escaping @Sendable (Data) -> Bool,
        minGen: UInt64,
        attempt: Int
    ) {
        do {
            try startLocked(
                ssrc: ssrc,
                payloadType: payloadType,
                preserveClock: true,
                preserveReceivers: true,
                reconfigureSession: reconfigureSession,
                captureEnabled: captureEnabled,
                onRTP: onRTP
            )
            restarting = false
            restartingMinGen = nil
            restartRetryWorkItem = nil
        } catch {
            if attempt < restartRetryDelaysMs.count {
                let delayMs = restartRetryDelaysMs[attempt]
                stopLocked(deactivateSession: false, preserveReceivers: true, cancelRetries: false, removeObservers: false)
                if !engine.isRunning {
                    playoutRing.reset()
                }
                let retryGen = sessionGen
                restarting = true
                restartingMinGen = minGen
                installSessionObservers()
                let item = DispatchWorkItem { [weak self] in
                    guard let self else { return }
                    self.restartRetryWorkItem = nil
                    guard self.sessionGen == retryGen, self.restarting, !self.interrupted else { return }
                    self.attemptRestartLocked(
                        ssrc: ssrc,
                        payloadType: payloadType,
                        captureEnabled: captureEnabled,
                        reconfigureSession: reconfigureSession,
                        onRTP: onRTP,
                        minGen: minGen,
                        attempt: attempt + 1
                    )
                }
                restartRetryWorkItem = item
                workQueue.asyncAfter(deadline: .now() + .milliseconds(Int(delayMs)), execute: item)
                return
            }
            let failCB = onEngineFailure
            stopLocked()
            failCB?(error)
        }
    }

    func handleRouteChange(reason: AVAudioSession.RouteChangeReason?) {
        if reason == .newDeviceAvailable, managesAudioSession, preferredRoute == .earpiece {
            preferredRoute = nil
            clearAutoPinnedInputLocked(AVAudioSession.sharedInstance())
        }
        onRouteChange?()
    }

    func handleMediaServicesWereReset(expectedGen: UInt64) {
        let wasRestarting = restarting
        let matchesRestartGen = wasRestarting
            && (restartingMinGen.map { expectedGen >= $0 && expectedGen <= sessionGen } ?? (expectedGen == sessionGen))
        guard (started && sessionGen == expectedGen) || matchesRestartGen else { return }
        let preResetGen = expectedGen
        let wasInterrupted = interrupted
        let ssrc = sendSSRC
        let pt = sendPT
        let cb = onRTP
        let capture = captureEnabled
        stopLocked(
            deactivateSession: false,
            preserveReceivers: true,
            cancelRetries: true,
            removeObservers: false
        )
        engine = AVAudioEngine()
        voiceProcessingEnabled = false
        guard let cb else {
            stopLocked()
            return
        }
        if wasInterrupted {
            pendingConfigChange = true
            do {
                try startLocked(
                    ssrc: ssrc,
                    payloadType: pt,
                    preserveClock: true,
                    preserveReceivers: true,
                    reconfigureSession: managesAudioSession,
                    captureEnabled: capture,
                    onRTP: cb
                )
                pendingConfigChange = false
            } catch {
                stopLocked(
                    deactivateSession: false,
                    preserveReceivers: true,
                    cancelRetries: true,
                    removeObservers: false
                )
                engine = AVAudioEngine()
                voiceProcessingEnabled = false
                started = true
                interrupted = true
                pendingConfigChange = true
                deferredInterruptionMinGen = preResetGen
                installSessionObservers()
            }
            return
        }
        attemptRestartLocked(
            ssrc: ssrc,
            payloadType: pt,
            captureEnabled: capture,
            reconfigureSession: managesAudioSession,
            onRTP: cb,
            minGen: preResetGen,
            attempt: 0
        )
    }

    func hasAudioHardwareChanged() -> Bool {
        guard currentRoute == lastRouteSnapshot else { return true }
        let session = AVAudioSession.sharedInstance()
        if abs(session.ioBufferDuration - lastIOBufferDuration) > 0.001 {
            return true
        }
        if session.currentRoute.inputs.first?.uid != lastInputPortUID
            || session.currentRoute.outputs.first?.uid != lastOutputPortUID {
            return true
        }
        let outFmt = engine.outputNode.outputFormat(forBus: 0)
        if outFmt.sampleRate != lastOutputSampleRate || outFmt.channelCount != lastOutputChannels {
            return true
        }
        if captureEnabled && lastInputSampleRate > 0 {
            let inFmt = engine.inputNode.outputFormat(forBus: 0)
            if inFmt.sampleRate != lastInputSampleRate || inFmt.channelCount != lastInputChannels {
                return true
            }
        }
        return false
    }

    func isBenignConfigurationChange() -> Bool {
        engine.isRunning && !hasAudioHardwareChanged()
    }

    func handleConfigurationChange(expectedGen: UInt64) {
        guard started, sessionGen == expectedGen else { return }
        if interrupted {
            pendingConfigChange = true
            return
        }
        configChangeWorkItem?.cancel()
        if !engine.isRunning || configChangeDebounceMs == 0 {
            configChangeWorkItem = nil
            if isBenignConfigurationChange() { return }
            restartLocked(reconfigureSession: false)
            return
        }
        let item = DispatchWorkItem { [weak self] in
            guard let self else { return }
            self.configChangeWorkItem = nil
            guard self.started, self.sessionGen == expectedGen, !self.interrupted else { return }
            if self.isBenignConfigurationChange() { return }
            self.restartLocked(reconfigureSession: false)
        }
        configChangeWorkItem = item
        workQueue.asyncAfter(deadline: .now() + .milliseconds(Int(configChangeDebounceMs)), execute: item)
    }

    func handleInterruption(began: Bool, wasSuspended: Bool = false, expectedGen: UInt64) {
        let matchesRestart = restarting
            && (restartingMinGen.map { expectedGen >= $0 && expectedGen <= sessionGen } ?? (expectedGen == sessionGen))
        let matchesDeferredEnd = !began && interrupted
            && deferredInterruptionMinGen.map { expectedGen >= $0 && expectedGen <= sessionGen } == true
        guard (started && (sessionGen == expectedGen || matchesDeferredEnd)) || (began && matchesRestart) else { return }
        if began {
            if wasSuspended {
                if !engine.isRunning && !interrupted && !restarting {
                    restartLocked(reconfigureSession: managesAudioSession)
                }
                return
            }
            configChangeWorkItem?.cancel()
            configChangeWorkItem = nil
            restartRetryWorkItem?.cancel()
            restartRetryWorkItem = nil
            if restarting {
                restarting = false
                restartingMinGen = nil
                started = true
                pendingConfigChange = true
                deferredInterruptionMinGen = expectedGen
            }
            interrupted = true
            if engine.isRunning { engine.stop() }
            if !engine.isRunning {
                playoutRing.reset()
                captureRing.reset()
                frameFIFO.removeAll(keepingCapacity: true)
                frameFIFOReadOffset = 0
                resampler?.reset()
            }
            levelsLock.withLock { _levels = .zero }
            qa_signal_media_reset_rebuffer(media)
            pollAudioLevelsLocked(force: true)
            publishStatsSnapshot(force: true)
            return
        }
        guard interrupted else { return }
        deferredInterruptionMinGen = nil
        if engine.isRunning { engine.stop() }
        if !engine.isRunning { playoutRing.reset() }
        qa_signal_media_reset_rebuffer(media)
        if pendingConfigChange || (hasAudioHardwareChanged() && onRTP != nil) {
            pendingConfigChange = false
            restartLocked(reconfigureSession: managesAudioSession)
            return
        }
        attemptResumeFromInterruption(expectedGen: sessionGen, attempt: 0)
    }

    private func attemptResumeFromInterruption(expectedGen: UInt64, attempt: Int) {
        if pendingConfigChange || (hasAudioHardwareChanged() && onRTP != nil) {
            pendingConfigChange = false
            restartLocked(reconfigureSession: managesAudioSession)
            return
        }
        do {
            if !engine.isRunning {
                if managesAudioSession {
                    try activateSession()
                    sessionActivated = true
                }
                try startEngine(engine)
            }
            interrupted = false
            restartRetryWorkItem = nil
            publishStatsSnapshot(force: true)
        } catch {
            if attempt < restartRetryDelaysMs.count {
                let delayMs = restartRetryDelaysMs[attempt]
                let item = DispatchWorkItem { [weak self] in
                    guard let self else { return }
                    self.restartRetryWorkItem = nil
                    guard self.started, self.sessionGen == expectedGen else { return }
                    self.attemptResumeFromInterruption(expectedGen: expectedGen, attempt: attempt + 1)
                }
                restartRetryWorkItem = item
                workQueue.asyncAfter(deadline: .now() + .milliseconds(Int(delayMs)), execute: item)
                return
            }
            if onRTP != nil {
                restartLocked(reconfigureSession: managesAudioSession)
                return
            }
            let failCB = onEngineFailure
            stopLocked()
            failCB?(error)
        }
    }
    #endif

    private func removeSessionObservers() {
        let nc = NotificationCenter.default
        for tok in observerTokens { nc.removeObserver(tok) }
        observerTokens.removeAll()
    }

    private func refillPlayoutRing(activeGen: UInt64) {
        guard started, !interrupted, sessionGen == activeGen else { return }
        #if os(iOS)
        let hwBufferFrames = max(0, Int((AVAudioSession.sharedInstance().ioBufferDuration * Self.sampleRate).rounded(.up)))
        #else
        let hwBufferFrames = 0
        #endif
        let targetPlayoutSamples = computeTargetPlayoutSamples(
            hwBufferFrames: hwBufferFrames,
            observedMaxFrames: playoutRing.maxRead()
        )
        while started, !interrupted, sessionGen == activeGen,
              playoutRing.available() < targetPlayoutSamples,
              playoutRing.freeSpace() >= Self.frameSamples {
            mixAndQueuePlayoutFrame()
        }
    }

    private func drainCaptureRing(activeGen: UInt64) {
        let overflow = captureRing.takeOverflowCount()
        if overflow > 0 {
            qa_signal_media_note_uplink_drops(media, overflow)
        }
        var reads = 0
        while reads < Self.maxCaptureReadsPerTick {
            let got = captureReadScratch.withUnsafeMutableBufferPointer { ptr -> Int in
                captureRing.read(into: ptr.baseAddress!, count: ptr.count)
            }
            if got == 0 { break }
            reads += 1
            if let resampler {
                resampleAndAppend(samples: got, resampler: resampler)
            } else {
                frameFIFO.append(contentsOf: captureReadScratch[0..<got])
            }
        }
        var encoded = 0
        while started, !interrupted, sessionGen == activeGen,
              encoded < Self.maxCaptureFramesPerTick,
              (frameFIFO.count - frameFIFOReadOffset) >= Self.frameSamples {
            let offset = frameFIFOReadOffset
            frameFIFO.withUnsafeBufferPointer { src in
                encodeScratch.withUnsafeMutableBufferPointer { dst in
                    dst.baseAddress!.update(from: src.baseAddress! + offset, count: Self.frameSamples)
                }
            }
            frameFIFOReadOffset += Self.frameSamples
            if frameFIFOReadOffset == frameFIFO.count {
                frameFIFO.removeAll(keepingCapacity: true)
                frameFIFOReadOffset = 0
            } else if frameFIFOReadOffset >= Self.frameSamples * 4 {
                frameFIFO.removeFirst(frameFIFOReadOffset)
                frameFIFOReadOffset = 0
            }
            encodeFrame()
            encoded += 1
            refillPlayoutRing(activeGen: activeGen)
        }
        if started && sessionGen == activeGen {
            publishStatsSnapshot()
        }
    }

    func resampleAndAppend(samples: Int, resampler: AVAudioConverter) {
        final class ResampleCursor: @unchecked Sendable {
            let inBuf: AVAudioPCMBuffer
            let inPtr: UnsafeMutablePointer<Float>
            let srcBase: UnsafePointer<Float>
            let samples: Int
            var offset = 0
            init(
                inBuf: AVAudioPCMBuffer,
                inPtr: UnsafeMutablePointer<Float>,
                srcBase: UnsafePointer<Float>,
                samples: Int
            ) {
                self.inBuf = inBuf
                self.inPtr = inPtr
                self.srcBase = srcBase
                self.samples = samples
            }
        }
        guard let inBuf = resampleInBuf,
              let outBuf = resampleOutBuf,
              samples <= Int(inBuf.frameCapacity),
              samples <= captureReadScratch.count,
              let inPtr = inBuf.floatChannelData?[0] else {
            qa_signal_media_note_uplink_drops(media, 1)
            return
        }
        captureReadScratch.withUnsafeBufferPointer { src in
            guard let srcBase = src.baseAddress else { return }
            let cursor = ResampleCursor(inBuf: inBuf, inPtr: inPtr, srcBase: srcBase, samples: samples)
            var drainedAfterEOF = false
            while cursor.offset < samples || !drainedAfterEOF {
                let prevOffset = cursor.offset
                outBuf.frameLength = 0
                var err: NSError?
                let status = resampler.convert(to: outBuf, error: &err) { inNumberOfPackets, outStatus in
                    let remaining = cursor.samples - cursor.offset
                    if remaining <= 0 {
                        outStatus.pointee = .noDataNow
                        return nil
                    }
                    let take = min(remaining, max(1, Int(inNumberOfPackets)), Int(cursor.inBuf.frameCapacity))
                    cursor.inPtr.update(from: cursor.srcBase + cursor.offset, count: take)
                    cursor.inBuf.frameLength = AVAudioFrameCount(take)
                    cursor.offset += take
                    outStatus.pointee = .haveData
                    return cursor.inBuf
                }
                if (status == .haveData || status == .inputRanDry) && outBuf.frameLength > 0,
                   let outPtr = outBuf.floatChannelData?[0] {
                    frameFIFO.append(contentsOf: UnsafeBufferPointer(start: outPtr, count: Int(outBuf.frameLength)))
                }
                if err != nil || status == .error || status == .endOfStream {
                    if err != nil {
                        qa_signal_media_note_uplink_drops(media, 1)
                    }
                    break
                }
                if cursor.offset >= samples {
                    if status == .inputRanDry || outBuf.frameLength == 0 {
                        drainedAfterEOF = true
                    }
                } else if cursor.offset == prevOffset && outBuf.frameLength == 0 {
                    break
                }
            }
        }
    }

    func feedCaptureSamplesForTesting(_ samples: [Float]) {
        guard !samples.isEmpty else { return }
        var pos = 0
        while pos < samples.count {
            let take = min(samples.count - pos, captureReadScratch.count)
            for i in 0..<take {
                captureReadScratch[i] = samples[pos + i]
            }
            if let resampler {
                resampleAndAppend(samples: take, resampler: resampler)
            } else {
                frameFIFO.append(contentsOf: captureReadScratch[0..<take])
            }
            pos += take
        }
    }

    func bufferedCaptureSampleCountForTesting() -> Int {
        max(0, frameFIFO.count - frameFIFOReadOffset)
    }

    public func setAwaitingInitialMedia(_ waiting: Bool) {
        workQueue.async { [weak self] in
            self?.awaitingInitialMedia = waiting
        }
    }

    func encodeFrame() {
        if awaitingInitialMedia {
            guard mediaClient?.cachedMediaCapable() == true else { return }
            awaitingInitialMedia = false
        }
        let now = nowMsProvider()
        let remainingAfter = (frameFIFO.count - frameFIFOReadOffset) / Self.frameSamples
        let offsetMs = UInt64(remainingAfter) * 20
        let frameMs = now >= offsetMs ? now - offsetMs : 0
        if !muted, let proc = captureProcessor {
            encodeScratch.withUnsafeMutableBufferPointer { proc($0) }
        }
        let maxDG = mediaClient?.cachedMaxMediaDatagramSize() ?? 0
        let ctx = Unmanaged.passUnretained(self).toOpaque()
        let txRMS = withExtendedLifetime(self) {
            inEmitCallback = true
            defer { finishEmitCallback() }
            return encodeScratch.withUnsafeBufferPointer { pcm in
                qa_signal_media_encode_frame(
                    media,
                    pcm.baseAddress,
                    pcm.count,
                    isQUICTransport(),
                    maxDG,
                    frameMs,
                    ctx,
                    onRTP == nil ? nil : Self.emitRTP
                )
            }
        }
        updateLevels(tx: txRMS)
    }

    func handleInboundRTCP(_ data: Data, nowMs: UInt64? = nil) {
        let ctx = Unmanaged.passUnretained(self).toOpaque()
        let ts = nowMs ?? nowMsProvider()
        withExtendedLifetime(self) {
            inEmitCallback = true
            defer { finishEmitCallback() }
            data.withUnsafeBytes { raw in
                guard let base = raw.bindMemory(to: UInt8.self).baseAddress, !raw.isEmpty else { return }
                qa_signal_media_ingest_rtcp(
                    media,
                    base,
                    raw.count,
                    isQUICTransport(),
                    0,
                    ts,
                    ctx,
                    onRTP == nil ? nil : Self.emitRTP
                )
            }
        }
    }

    func handleInboundRTP(_ pkt: InboundRTPPacket) {
        guard !interrupted else { return }
        guard pkt.codec == .opus || pkt.codec == .unspecified else { return }
        guard pkt.receiverID != 0 || pkt.trackID != 0 else { return }
        let now = nowMsProvider()
        let arrival = (pkt.arrivalMs > 0 && pkt.arrivalMs <= now && (now - pkt.arrivalMs) < 60_000) ? pkt.arrivalMs : now
        let ingressIsQUIC = isQUICTransport()
        let ctx = Unmanaged.passUnretained(self).toOpaque()
        withExtendedLifetime(self) {
            inEmitCallback = true
            defer { finishEmitCallback() }
            pkt.data.withUnsafeBytes { raw in
                guard let base = raw.bindMemory(to: UInt8.self).baseAddress, !raw.isEmpty else { return }
                if pkt.generation > maxSeenGeneration {
                    maxSeenGeneration = pkt.generation
                }
                let currentGen = maxSeenGeneration
                pkt.publisherSessionID.withCString { sidPtr in
                    var meta = QAMediaRxMeta(
                        struct_size: UInt32(MemoryLayout<QAMediaRxMeta>.size),
                        receiver_id: pkt.receiverID,
                        participant_id: pkt.participantID,
                        track_id: pkt.trackID,
                        generation: pkt.generation,
                        current_gen: currentGen,
                        is_rtx: pkt.isRTX,
                        is_red: pkt.isRED,
                        is_quic: ingressIsQUIC,
                        _pad: 0,
                        rtt_ms: 0,
                        fallback_rtx_primary_ssrc: 0,
                        session_key: sidPtr
                    )
                    qa_signal_media_ingest_rtp(media, base, raw.count, &meta, arrival, now, ctx, sendRTCP == nil ? nil : Self.emitRTCP)
                }
            }
        }
    }

    func mixAndQueuePlayoutFrame() {
        guard !interrupted else { return }
        guard playoutRing.freeSpace() >= Self.frameSamples else { return }
        let ts = nowMsProvider()
        let rxRMS = renderScratch.withUnsafeMutableBufferPointer { dst in
            qa_signal_media_render_frame(media, ts, dst.baseAddress, dst.count)
        }
        updateLevels(rx: rxRMS)
        renderScratch.withUnsafeBufferPointer { ptr in
            _ = playoutRing.write(from: ptr.baseAddress!, count: Self.frameSamples)
        }
        let ctx = Unmanaged.passUnretained(self).toOpaque()
        withExtendedLifetime(self) {
            inEmitCallback = true
            defer { finishEmitCallback() }
            qa_signal_media_tick_rtcp(media, ts, 0, ctx, sendRTCP == nil ? nil : Self.emitRTCP)
        }
        publishStatsSnapshot()
    }

    private func recordPlayoutRingUnderflows() {
        let delta = playoutRing.takeUnderflowCount()
        guard delta > 0 else { return }
        statsLock.withLock { _playoutRingUnderflows &+= UInt64(delta) }
    }

    private func updateLevels(rx: Float? = nil, tx: Float? = nil) {
        levelsLock.withLock {
            _levels = AudioLevels(rx: rx ?? _levels.rx, tx: tx ?? _levels.tx)
        }
    }

    private func publishStatsSnapshot(force: Bool = false) {
        recordPlayoutRingUnderflows()
        let nowMs = nowMsProvider()
        if !force && lastStatsPublishMs != 0 && (nowMs &- lastStatsPublishMs) < Self.statsPublishIntervalMs {
            return
        }
        lastStatsPublishMs = nowMs
        var healthC = QAMediaHealthStats()
        let count = statsScratch.withUnsafeMutableBufferPointer { buf in
            qa_signal_media_stats(media, buf.baseAddress, buf.count, &healthC)
        }
        let take = min(count, statsScratch.count)
        var trackStats: [RxStats] = []
        trackStats.reserveCapacity(take)
        for i in 0..<take {
            let s = statsScratch[i]
            trackStats.append(RxStats(
                trackID: s.track_id,
                sourceEpoch: s.source_epoch,
                playedMs: s.played_ms,
                concealedMs: s.concealed_ms,
                underruns: s.underruns,
                bufferMs: s.buffer_ms,
                packetsLost: s.packets_lost,
                packetsRecovered: s.packets_recovered
            ))
        }
        let health = AudioHealth(maxGlitchMs: healthC.max_glitch_ms, uplinkDrops: healthC.uplink_drops)
        statsLock.withLock { cachedStats = StatsSnapshot(tracks: trackStats, health: health) }
    }

    func pollAudioLevelsLocked(nowMs: UInt64? = nil, force: Bool = false) {
        guard audioLevelIntervalMs > 0 else { return }
        let ts = nowMs ?? nowMsProvider()
        let count = audioLevelScratch.withUnsafeMutableBufferPointer { buf in
            qa_signal_media_poll_audio_levels(media, ts, force, buf.baseAddress, buf.count)
        }
        guard count > 0 else { return }
        let take = min(count, audioLevelScratch.count)
        let shouldSchedule = pendingLevelLock.withLock { () -> Bool in
            if pendingLevelHandler != nil {
                for i in 0..<take {
                    let lv = audioLevelScratch[i]
                    let key = AudioLevelKey(
                        isLocal: lv.is_local,
                        participantID: lv.participant_id,
                        trackID: lv.track_id
                    )
                    if pendingLevels[key] == nil && pendingLevels.count >= Self.maxAudioLevelEntries {
                        continue
                    }
                    pendingLevels[key] = ParticipantAudioLevel(
                        participantID: lv.participant_id,
                        userID: "",
                        sessionID: "",
                        trackID: lv.track_id,
                        ssrc: lv.ssrc,
                        level: lv.level,
                        dbov: lv.dbov,
                        isSpeaking: lv.is_speaking,
                        isLocal: lv.is_local,
                        fromExtension: lv.from_extension
                    )
                }
                if !pendingLevels.isEmpty && !levelDrainScheduled {
                    levelDrainScheduled = true
                    return true
                }
            }
            return false
        }
        if shouldSchedule {
            levelCallbackQueue.async { [weak self] in
                self?.drainPendingAudioLevels()
            }
        }
    }

    private func drainPendingAudioLevels() {
        while true {
            guard let batch = pendingLevelLock.withLock({ () -> (UInt64, (@Sendable ([ParticipantAudioLevel]) -> Void), [ParticipantAudioLevel])? in
                guard !pendingLevels.isEmpty, let handler = pendingLevelHandler else {
                    levelDrainScheduled = false
                    return nil
                }
                let expectedGen = pendingLevelGen
                let rawValues = Array(pendingLevels.values)
                pendingLevels.removeAll(keepingCapacity: true)
                return (expectedGen, handler, rawValues)
            }) else {
                return
            }

            let snapshot = batch.2.sorted { a, b in
                if a.level != b.level { return a.level > b.level }
                if a.isLocal != b.isLocal { return a.isLocal }
                if a.participantID != b.participantID { return a.participantID < b.participantID }
                if a.trackID != b.trackID { return a.trackID < b.trackID }
                return a.ssrc < b.ssrc
            }
            let stillValid = pendingLevelLock.withLock {
                pendingLevelGen == batch.0 && pendingLevelHandler != nil
            }
            if stillValid {
                batch.1(snapshot)
            }
        }
    }
}
