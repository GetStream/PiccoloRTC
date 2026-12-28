import AVFoundation
import Foundation
import os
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
    }

    private final class ResampleInput: @unchecked Sendable {
        var buffer: AVAudioPCMBuffer?
        var fed = false
    }

    private struct StatsSnapshot: Sendable {
        var tracks: [RxStats]
        var health: AudioHealth
    }

    private static let statsPublishIntervalMs: UInt64 = 200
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

    private let engine = AVAudioEngine()
    private var sourceNode: AVAudioSourceNode?
    private var sinkNode: AVAudioSinkNode?
    let workQueue = DispatchQueue(label: "io.getstream.piccolo.audio", qos: .userInteractive)
    private let workQueueKey = DispatchSpecificKey<Bool>()

    private let monoFormat: AVAudioFormat
    private let captureRing = FloatRing(capacity: 48_000)
    let playoutRing = FloatRing(capacity: 9_600)
    private var audioTimer: DispatchSourceTimer?

    private let media: OpaquePointer

    private var statsLock = os_unfair_lock()
    private var cachedStats = StatsSnapshot(tracks: [], health: .init())
    private var levelsLock = os_unfair_lock()
    private var _levels: AudioLevels = .zero
    private struct BoundedQueue<Element> {
        private var buffer: [Element?]
        private var head = 0
        private var count = 0
        let capacity: Int

        init(capacity: Int) {
            self.capacity = max(1, capacity)
            self.buffer = Array(repeating: nil, count: self.capacity)
        }

        mutating func pushOverwriteOldest(_ element: Element) {
            if count == capacity {
                buffer[head] = element
                head = (head + 1) % capacity
            } else {
                let tail = (head + count) % capacity
                buffer[tail] = element
                count += 1
            }
        }

        mutating func pop() -> Element? {
            guard count > 0 else { return nil }
            let element = buffer[head]
            buffer[head] = nil
            head = (head + 1) % capacity
            count -= 1
            return element
        }

        var isEmpty: Bool { count == 0 }

        mutating func clear() {
            guard count > 0 else {
                head = 0
                return
            }
            for i in 0..<count {
                buffer[(head + i) % capacity] = nil
            }
            head = 0
            count = 0
        }
    }

    private static let maxInboundRTPQueue = 256
    private static let maxInboundRTCPQueue = 64
    private static let maxInboundDrainBatch = 64
    private var inboundRTPLock = os_unfair_lock()
    private var inboundRTPQueue = BoundedQueue<(UInt64, InboundRTPPacket)>(capacity: maxInboundRTPQueue)
    private var inboundRTPDrainScheduled = false
    private var inboundRTCPLock = os_unfair_lock()
    private var inboundRTCPQueue = BoundedQueue<(UInt64, Data)>(capacity: maxInboundRTCPQueue)
    private var inboundRTCPDrainScheduled = false
    private var sessionGenLock = os_unfair_lock()
    private var _sessionGenSnapshot: UInt64 = 0
    private var _receiverGenSnapshot: UInt64 = 0
    private var configLock = os_unfair_lock()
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
    var interrupted = false
    var pendingConfigChange = false
    private var muted = false
    private var outputMuted = false
    var sessionActivated = false
    #if os(iOS)
    var activateSession: () throws -> Void = {
        try AVAudioSession.sharedInstance().setActive(true)
    }
    var startEngine: (AVAudioEngine) throws -> Void = { engine in
        try engine.start()
    }
    #endif
    var onEngineFailure: (@Sendable (Error) -> Void)? {
        get {
            os_unfair_lock_lock(&configLock)
            let cb = _onEngineFailure
            os_unfair_lock_unlock(&configLock)
            return cb
        }
        set {
            os_unfair_lock_lock(&configLock)
            _onEngineFailure = newValue
            os_unfair_lock_unlock(&configLock)
        }
    }
    var nowMsProvider: @Sendable () -> UInt64 = { DispatchTime.now().uptimeNanoseconds / 1_000_000 }
    private var bitrateBps: Int32 = defaultBitrateBps
    private var dtxEnabled = true
    private var echoCancellation = true
    private(set) var lossHintPercent: Int32 = defaultLossHintPercent
    private var resampler: AVAudioConverter?
    private var resampleInBuf: AVAudioPCMBuffer?
    private var resampleOutBuf: AVAudioPCMBuffer?
    private let resampleInput = ResampleInput()
    private var captureReadScratch = [Float](repeating: 0, count: 4_800)
    private var frameFIFO = [Float]()
    private var frameFIFOReadOffset: Int = 0
    var encodeScratch = [Float](repeating: 0, count: frameSamples)
    private var renderScratch = [Float](repeating: 0, count: frameSamples)
    private var statsScratch = [QAMediaTrackStats](repeating: QAMediaTrackStats(), count: maxReceivers)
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
    private var captureProcessor: AudioProcessor?
    private var observerTokens: [NSObjectProtocol] = []

    public var managesAudioSession: Bool {
        get {
            os_unfair_lock_lock(&configLock)
            let v = _managesAudioSession
            os_unfair_lock_unlock(&configLock)
            return v
        }
        set {
            os_unfair_lock_lock(&configLock)
            _managesAudioSession = newValue
            os_unfair_lock_unlock(&configLock)
        }
    }

    public var onRouteChange: (@Sendable () -> Void)? {
        get {
            os_unfair_lock_lock(&configLock)
            let cb = _onRouteChange
            os_unfair_lock_unlock(&configLock)
            return cb
        }
        set {
            os_unfair_lock_lock(&configLock)
            _onRouteChange = newValue
            os_unfair_lock_unlock(&configLock)
        }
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
            self.muted = muted
            qa_signal_media_set_muted(self.media, muted)
        }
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
        var opts: AVAudioSession.CategoryOptions = [.allowBluetoothHFP, .allowBluetoothA2DP]
        #else
        var opts: AVAudioSession.CategoryOptions = [.allowBluetooth, .allowBluetoothA2DP]
        #endif
        if includeDefaultToSpeaker {
            opts.insert(.defaultToSpeaker)
        }
        return opts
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
                self.preferredRoute = .speaker
                if !session.currentRoute.outputs.contains(where: { $0.portType == .builtInSpeaker }) {
                    try? session.overrideOutputAudioPort(.speaker)
                }
            case "earpiece", nil:
                self.preferredRoute = .earpiece
                if self.captureEnabled && self.started {
                    try? session.setCategory(
                        .playAndRecord,
                        mode: .voiceChat,
                        options: Self.audioSessionOptions(includeDefaultToSpeaker: false)
                    )
                }
                try? session.overrideOutputAudioPort(.none)
                try? session.setPreferredInput(nil)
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
                if !session.currentRoute.outputs.contains(where: { $0.portType == .builtInSpeaker }) {
                    try? session.overrideOutputAudioPort(.speaker)
                }
            case .earpiece, .unknown:
                if route == .earpiece && self.captureEnabled && self.started {
                    try? session.setCategory(
                        .playAndRecord,
                        mode: .voiceChat,
                        options: Self.audioSessionOptions(includeDefaultToSpeaker: false)
                    )
                }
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
        os_unfair_lock_lock(&levelsLock)
        let v = _levels
        os_unfair_lock_unlock(&levelsLock)
        return v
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
                self.restartLocked(reconfigureSession: false)
            }
            #endif
        }
    }

    public func setProcessor(_ processor: AudioProcessor?) {
        workQueue.async { self.captureProcessor = processor }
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
                    stopLocked(deactivateSession: false, preserveReceivers: true)
                    qa_signal_media_reset_rebuffer(media)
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
                stopLocked()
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
        os_unfair_lock_lock(&sessionGenLock)
        let gen = _receiverGenSnapshot
        os_unfair_lock_unlock(&sessionGenLock)
        os_unfair_lock_lock(&inboundRTPLock)
        inboundRTPQueue.pushOverwriteOldest((gen, pkt))
        let shouldSchedule = !inboundRTPDrainScheduled
        if shouldSchedule {
            inboundRTPDrainScheduled = true
        }
        os_unfair_lock_unlock(&inboundRTPLock)
        if shouldSchedule {
            scheduleInboundRTPDrain()
        }
    }

    private func scheduleInboundRTPDrain() {
        workQueue.async { [weak self] in
            self?.drainInboundRTPBatch()
        }
    }

    private func drainInboundRTPBatch() {
        var processed = 0
        while processed < Self.maxInboundDrainBatch {
            os_unfair_lock_lock(&inboundRTPLock)
            guard let item = inboundRTPQueue.pop() else {
                inboundRTPDrainScheduled = false
                os_unfair_lock_unlock(&inboundRTPLock)
                return
            }
            os_unfair_lock_unlock(&inboundRTPLock)
            processed += 1
            guard started, receiverGen == item.0 else { continue }
            handleInboundRTP(item.1)
        }
        os_unfair_lock_lock(&inboundRTPLock)
        let hasMore = !inboundRTPQueue.isEmpty
        if !hasMore {
            inboundRTPDrainScheduled = false
        }
        os_unfair_lock_unlock(&inboundRTPLock)
        if hasMore {
            scheduleInboundRTPDrain()
        }
    }

    public func enqueueInboundRTCP(_ data: Data) {
        os_unfair_lock_lock(&sessionGenLock)
        let gen = _receiverGenSnapshot
        os_unfair_lock_unlock(&sessionGenLock)
        os_unfair_lock_lock(&inboundRTCPLock)
        inboundRTCPQueue.pushOverwriteOldest((gen, data))
        let shouldSchedule = !inboundRTCPDrainScheduled
        if shouldSchedule {
            inboundRTCPDrainScheduled = true
        }
        os_unfair_lock_unlock(&inboundRTCPLock)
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
            os_unfair_lock_lock(&inboundRTCPLock)
            guard let item = inboundRTCPQueue.pop() else {
                inboundRTCPDrainScheduled = false
                os_unfair_lock_unlock(&inboundRTCPLock)
                return
            }
            os_unfair_lock_unlock(&inboundRTCPLock)
            processed += 1
            guard started, receiverGen == item.0 else { continue }
            handleInboundRTCP(item.1)
        }
        os_unfair_lock_lock(&inboundRTCPLock)
        let hasMore = !inboundRTCPQueue.isEmpty
        if !hasMore {
            inboundRTCPDrainScheduled = false
        }
        os_unfair_lock_unlock(&inboundRTCPLock)
        if hasMore {
            scheduleInboundRTCPDrain()
        }
    }

    public func dropReceiver(sessionID: String) {
        guard !sessionID.isEmpty else { return }
        workQueue.async {
            sessionID.withCString { qa_signal_media_drop_session(self.media, $0) }
            self.publishStatsSnapshot(force: true)
        }
    }

    public func qst1Snapshot() -> ([RxStats], AudioHealth) {
        os_unfair_lock_lock(&statsLock)
        let snap = cachedStats
        os_unfair_lock_unlock(&statsLock)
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
            #endif
            let fmt = input.outputFormat(forBus: 0)
            guard fmt.sampleRate > 0, fmt.channelCount > 0, fmt.commonFormat == .pcmFormatFloat32 else {
                throw PiccoloError.audioStartFailed("invalid input hardware format")
            }
            inputNode = input
            hwFormat = fmt
        }

        self.sendSSRC = ssrc
        self.sendPT = payloadType
        self.onRTP = onRTP
        if !preserveClock && !preserveReceivers {
            qa_signal_media_clear_receivers(media)
            self.maxSeenGeneration = 0
            self.receiverGen &+= 1
        }
        guard syncTxConfig(preserveClock: preserveClock) else {
            throw PiccoloError.audioStartFailed("invalid media configuration or encoder initialization failed")
        }
        self.frameFIFO.removeAll(keepingCapacity: true)
        self.frameFIFOReadOffset = 0
        self.lastStatsPublishMs = 0
        self.captureRing.reset()
        if sourceNode == nil && !engine.isRunning {
            self.playoutRing.reset()
        }
        self.sessionGen &+= 1
        let activeGen = self.sessionGen
        let activeReceiverGen = self.receiverGen
        os_unfair_lock_lock(&sessionGenLock)
        _sessionGenSnapshot = activeGen
        _receiverGenSnapshot = activeReceiverGen
        os_unfair_lock_unlock(&sessionGenLock)
        self.interrupted = false

        if let hwFormat, hwFormat.sampleRate != Self.sampleRate || hwFormat.channelCount != 1 {
            let outCap = AVAudioFrameCount(
                Int(Double(captureReadScratch.count) * (Self.sampleRate / hwFormat.sampleRate)) + 32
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
            self.resampleInput.buffer = inBuf
            self.resampleInput.fed = false
        } else {
            self.resampler = nil
            self.resampleInBuf = nil
            self.resampleOutBuf = nil
            self.resampleInput.buffer = nil
            self.resampleInput.fed = false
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

        // Follow the device clock. Maintain at least 2 frames (or hwBuffer + 1 frame) buffered.
        let hwBufferFrames: Int
        #if os(iOS)
        hwBufferFrames = max(0, Int((AVAudioSession.sharedInstance().ioBufferDuration * Self.sampleRate).rounded(.up)))
        #else
        hwBufferFrames = 0
        #endif
        let targetPlayoutSamples = min(
            self.playoutRing.capacity - Self.frameSamples,
            max(2 * Self.frameSamples, hwBufferFrames + Self.frameSamples)
        )
        let timer = DispatchSource.makeTimerSource(queue: workQueue)
        timer.schedule(deadline: .now(), repeating: .milliseconds(5))
        timer.setEventHandler { [weak self] in
            guard let self, self.started, !self.interrupted, self.sessionGen == activeGen else { return }
            while self.started, self.sessionGen == activeGen,
                  self.playoutRing.available() < targetPlayoutSamples,
                  self.playoutRing.freeSpace() >= Self.frameSamples {
                self.mixAndQueuePlayoutFrame()
            }
            if captureEnabled, self.started, self.sessionGen == activeGen, self.captureRing.available() > 0 {
                self.drainCaptureRing()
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

        installSessionObservers()
        #if os(iOS)
        try startEngine(engine)
        #else
        try engine.start()
        #endif
        self.started = true
        publishStatsSnapshot(force: true)
    }

    private func stopLocked(deactivateSession: Bool = true, preserveReceivers: Bool = false) {
        sessionGen &+= 1
        if !preserveReceivers {
            receiverGen &+= 1
        }
        let stoppedGen = sessionGen
        let stoppedReceiverGen = receiverGen
        os_unfair_lock_lock(&sessionGenLock)
        _sessionGenSnapshot = stoppedGen
        _receiverGenSnapshot = stoppedReceiverGen
        os_unfair_lock_unlock(&sessionGenLock)
        let wasStarted = started
        started = false
        interrupted = false
        pendingConfigChange = false

        removeSessionObservers()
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

        resampler = nil
        resampleInBuf = nil
        resampleOutBuf = nil
        resampleInput.buffer = nil
        resampleInput.fed = false
        if !preserveReceivers {
            qa_signal_media_clear_receivers(media)
            maxSeenGeneration = 0
            os_unfair_lock_lock(&inboundRTPLock)
            inboundRTPQueue.clear()
            os_unfair_lock_unlock(&inboundRTPLock)
            os_unfair_lock_lock(&inboundRTCPLock)
            inboundRTCPQueue.clear()
            os_unfair_lock_unlock(&inboundRTCPLock)
        }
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
        frameFIFO.removeAll(keepingCapacity: true)
        frameFIFOReadOffset = 0
        lastStatsPublishMs = 0
        captureRing.reset()
        if !engine.isRunning {
            playoutRing.reset()
        }
        onRTP = nil
        os_unfair_lock_lock(&levelsLock)
        _levels = .zero
        os_unfair_lock_unlock(&levelsLock)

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
            if preferredRoute == .speaker,
               !session.currentRoute.outputs.contains(where: { $0.portType == .builtInSpeaker }) {
                try? session.overrideOutputAudioPort(.speaker)
            }
        } else {
            try session.setCategory(.playback, mode: .default, options: [])
        }
        try session.setPreferredSampleRate(Self.sampleRate)
        try session.setPreferredIOBufferDuration(0.020)
        try session.setActive(true)
        sessionActivated = true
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
                  let rawType = note.userInfo?[AVAudioSessionInterruptionTypeKey] as? UInt,
                  let type = AVAudioSession.InterruptionType(rawValue: rawType) else { return }
            self.workQueue.async { self.handleInterruption(began: type == .began, expectedGen: activeGen) }
        }
        let routeObs = nc.addObserver(forName: AVAudioSession.routeChangeNotification, object: nil, queue: nil) { [weak self] _ in
            self?.onRouteChange?()
        }
        observerTokens = [cfgObs, intObs, routeObs]
        #endif
    }

    #if os(iOS)
    func restartLocked(reconfigureSession: Bool) {
        let ssrc = sendSSRC
        let pt = sendPT
        let cb = onRTP
        let capture = captureEnabled
        stopLocked(deactivateSession: false, preserveReceivers: true)
        qa_signal_media_reset_rebuffer(media)
        guard let cb else {
            stopLocked()
            return
        }
        do {
            try startLocked(
                ssrc: ssrc,
                payloadType: pt,
                preserveClock: true,
                reconfigureSession: reconfigureSession,
                captureEnabled: capture,
                onRTP: cb
            )
        } catch {
            let failCB = onEngineFailure
            stopLocked()
            failCB?(error)
        }
    }

    func handleConfigurationChange(expectedGen: UInt64) {
        guard started, sessionGen == expectedGen else { return }
        if interrupted {
            pendingConfigChange = true
            return
        }
        restartLocked(reconfigureSession: false)
    }

    func handleInterruption(began: Bool, expectedGen: UInt64) {
        guard started, sessionGen == expectedGen else { return }
        if began {
            interrupted = true
            if engine.isRunning { engine.stop() }
            if !engine.isRunning {
                playoutRing.reset()
                captureRing.reset()
                frameFIFO.removeAll(keepingCapacity: true)
                frameFIFOReadOffset = 0
                resampler?.reset()
            }
            qa_signal_media_reset_rebuffer(media)
            publishStatsSnapshot(force: true)
            return
        }
        if engine.isRunning { engine.stop() }
        if !engine.isRunning { playoutRing.reset() }
        qa_signal_media_reset_rebuffer(media)
        if pendingConfigChange {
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
            publishStatsSnapshot(force: true)
        } catch {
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

    private func drainCaptureRing() {
        let overflow = captureRing.takeOverflowCount()
        if overflow > 0 {
            qa_signal_media_note_uplink_drops(media, overflow)
        }
        while true {
            let got = captureReadScratch.withUnsafeMutableBufferPointer { ptr -> Int in
                captureRing.read(into: ptr.baseAddress!, count: ptr.count)
            }
            if got == 0 { break }
            if let resampler {
                resampleAndAppend(samples: got, resampler: resampler)
            } else {
                frameFIFO.append(contentsOf: captureReadScratch[0..<got])
            }
        }
        let activeGen = sessionGen
        while started, sessionGen == activeGen, (frameFIFO.count - frameFIFOReadOffset) >= Self.frameSamples {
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
        }
        if started && sessionGen == activeGen {
            publishStatsSnapshot()
        }
    }

    private func resampleAndAppend(samples: Int, resampler: AVAudioConverter) {
        guard let inBuf = resampleInBuf,
              let outBuf = resampleOutBuf,
              samples <= Int(inBuf.frameCapacity),
              let inPtr = inBuf.floatChannelData?[0] else {
            qa_signal_media_note_uplink_drops(media, 1)
            return
        }
        captureReadScratch.withUnsafeBufferPointer { src in
            inPtr.update(from: src.baseAddress!, count: samples)
        }
        inBuf.frameLength = AVAudioFrameCount(samples)
        outBuf.frameLength = 0
        let inputBox = resampleInput
        inputBox.buffer = inBuf
        inputBox.fed = false
        var err: NSError?
        let status = resampler.convert(to: outBuf, error: &err) { _, outStatus in
            if inputBox.fed {
                outStatus.pointee = .noDataNow
                return nil
            }
            inputBox.fed = true
            outStatus.pointee = .haveData
            return inputBox.buffer
        }
        if (status == .haveData || status == .inputRanDry) && outBuf.frameLength > 0,
           let outPtr = outBuf.floatChannelData?[0] {
            frameFIFO.append(contentsOf: UnsafeBufferPointer(start: outPtr, count: Int(outBuf.frameLength)))
        } else if err != nil {
            qa_signal_media_note_uplink_drops(media, 1)
        }
    }

    func encodeFrame() {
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
        let ts = nowMsProvider()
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
                        is_quic: isQUICTransport(),
                        _pad: 0,
                        rtt_ms: 0,
                        fallback_rtx_primary_ssrc: 0,
                        session_key: sidPtr
                    )
                    qa_signal_media_ingest_rtp(media, base, raw.count, &meta, ts, ts, ctx, sendRTCP == nil ? nil : Self.emitRTCP)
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

    private func updateLevels(rx: Float? = nil, tx: Float? = nil) {
        os_unfair_lock_lock(&levelsLock)
        _levels = AudioLevels(rx: rx ?? _levels.rx, tx: tx ?? _levels.tx)
        os_unfair_lock_unlock(&levelsLock)
    }

    private func publishStatsSnapshot(force: Bool = false) {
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
        os_unfair_lock_lock(&statsLock)
        cachedStats = StatsSnapshot(tracks: trackStats, health: health)
        os_unfair_lock_unlock(&statsLock)
    }
}
