import AVFoundation
import AudioToolbox
import Foundation
import os
import QASignalTransportBridge
import QuicAudioSignalCore

/// Real-time-safe, single-owner 48 kHz mono 20 ms (960-sample) Opus + RTP/QST1 adapter.
///
/// Key guarantees:
/// - All mutable codec state, converters, jitter buffers, and mixer state are owned
///   strictly by `workQueue`. Converter disposal happens ONLY inside `workQueue.sync`
///   after stopping capture and bumping the session generation.
/// - Capture tap performs ZERO heap allocations and ZERO `DispatchQueue.async` calls:
///   it writes raw mono/interleaved samples into a preallocated SPSC float ring buffer
///   and signals a `DispatchSourceUserDataAdd` coalescer consumed on `workQueue`.
/// - Resamples any hardware sample rate (16 kHz HFP, 24 kHz, 44.1 kHz, 48 kHz) to
///   48 kHz mono using a persistent `AVAudioConverter`, accumulating into exact
///   960-sample frames.
/// - Uses a 1,275-byte Opus encode output buffer (RFC 6716 max single frame) with
///   persistent input storage owned by each converter (never transient Swift scoped buffers).
/// - Uses `kAudioConverterErr_NoDataNow` (temporary lack of input) — never reports EOS on live frames.
/// - Maintains bounded per-receiver decoders, RTP-timestamp jitter buffers, duplicate
///   suppression, reordering, and honest RED recovery accounting (max 16 receivers).
/// - Mixes multiple concurrent speakers into one 48 kHz output interval via a single
///   `AVAudioSourceNode` pull callback reading from a preallocated lock-free SPSC output ring.
/// - Advances RTP timestamps continuously during mute and encoder failures.
/// - Transactional `start()` rollback, safe restart, and `AVAudioSession` route/interruption handling.
public final class QASignalAudio: @unchecked Sendable {
    public static let sampleRate: Double = 48_000
    public static let frameSamples: Int = 960
    public static let maxOpusFrameBytes: Int = 1_275
    public static let maxReceivers: Int = 16
    /// Error code returned by `AudioConverterComplexInputDataProc` when live input
    /// is temporarily unavailable (not end-of-stream).
    private static let errNoDataNow: OSStatus = 0x21646174 // '!dat'

    // Preallocated single-producer / single-consumer float ring buffer backed by
    // C11 _Atomic acquire/release indices in QASignalTransportBridge (zero locks, zero allocs).
    final class FloatRing: @unchecked Sendable {
        let capacity: Int
        private let raw: OpaquePointer

        init(capacity: Int) {
            guard let ptr = QASignalFloatRingCreate(capacity) else {
                preconditionFailure("QASignalFloatRingCreate failed for capacity \(capacity)")
            }
            self.raw = ptr
            self.capacity = capacity
        }

        deinit {
            QASignalFloatRingDestroy(raw)
        }

        func reset() {
            QASignalFloatRingReset(raw)
        }

        @inline(__always)
        func write(from src: UnsafePointer<Float>, count: Int, stride: Int = 1) -> Int {
            QASignalFloatRingWrite(raw, src, count, stride)
        }

        @inline(__always)
        func read(into dst: UnsafeMutablePointer<Float>, count: Int) -> Int {
            QASignalFloatRingRead(raw, dst, count)
        }

        func available() -> Int {
            QASignalFloatRingAvailable(raw)
        }

        func takeOverflowCount() -> UInt32 {
            QASignalFloatRingTakeOverflowCount(raw)
        }
    }

    // Double-buffered persistent converter input storage so the previous buffer stays
    // valid and unmodified until the next AudioConverterComplexInputDataProc invocation.
    private final class EncoderInputBox {
        let slots: (UnsafeMutablePointer<Float>, UnsafeMutablePointer<Float>)
        private var writeSlot = 0
        var activePtr: UnsafeMutablePointer<Float>
        var bytes: UInt32 = 0
        var available = false
        init() {
            let s0 = UnsafeMutablePointer<Float>.allocate(capacity: QASignalAudio.frameSamples)
            s0.initialize(repeating: 0, count: QASignalAudio.frameSamples)
            let s1 = UnsafeMutablePointer<Float>.allocate(capacity: QASignalAudio.frameSamples)
            s1.initialize(repeating: 0, count: QASignalAudio.frameSamples)
            self.slots = (s0, s1)
            self.activePtr = s0
        }
        deinit {
            slots.0.deinitialize(count: QASignalAudio.frameSamples)
            slots.0.deallocate()
            slots.1.deinitialize(count: QASignalAudio.frameSamples)
            slots.1.deallocate()
        }
        func nextSlot() -> UnsafeMutablePointer<Float> {
            let ptr = writeSlot == 0 ? slots.0 : slots.1
            writeSlot ^= 1
            activePtr = ptr
            return ptr
        }
    }

    final class DecoderInputBox {
        let dataSlots: (UnsafeMutablePointer<UInt8>, UnsafeMutablePointer<UInt8>)
        let descSlots: (UnsafeMutablePointer<AudioStreamPacketDescription>, UnsafeMutablePointer<AudioStreamPacketDescription>)
        private var writeSlot = 0
        var activeData: UnsafeMutablePointer<UInt8>
        var activeDesc: UnsafeMutablePointer<AudioStreamPacketDescription>
        var len: UInt32 = 0
        var available = false
        init() {
            let d0 = UnsafeMutablePointer<UInt8>.allocate(capacity: QASignalAudio.maxOpusFrameBytes)
            d0.initialize(repeating: 0, count: QASignalAudio.maxOpusFrameBytes)
            let d1 = UnsafeMutablePointer<UInt8>.allocate(capacity: QASignalAudio.maxOpusFrameBytes)
            d1.initialize(repeating: 0, count: QASignalAudio.maxOpusFrameBytes)
            let p0 = UnsafeMutablePointer<AudioStreamPacketDescription>.allocate(capacity: 1)
            p0.initialize(to: AudioStreamPacketDescription())
            let p1 = UnsafeMutablePointer<AudioStreamPacketDescription>.allocate(capacity: 1)
            p1.initialize(to: AudioStreamPacketDescription())
            self.dataSlots = (d0, d1)
            self.descSlots = (p0, p1)
            self.activeData = d0
            self.activeDesc = p0
        }
        deinit {
            dataSlots.0.deinitialize(count: QASignalAudio.maxOpusFrameBytes)
            dataSlots.0.deallocate()
            dataSlots.1.deinitialize(count: QASignalAudio.maxOpusFrameBytes)
            dataSlots.1.deallocate()
            descSlots.0.deinitialize(count: 1)
            descSlots.0.deallocate()
            descSlots.1.deinitialize(count: 1)
            descSlots.1.deallocate()
        }
        func nextSlot() -> (UnsafeMutablePointer<UInt8>, UnsafeMutablePointer<AudioStreamPacketDescription>) {
            let d = writeSlot == 0 ? dataSlots.0 : dataSlots.1
            let p = writeSlot == 0 ? descSlots.0 : descSlots.1
            writeSlot ^= 1
            activeData = d
            activeDesc = p
            return (d, p)
        }
    }

    struct JitterEntry {
        let extSeq: Int64
        let timestamp: UInt32
        let payload: [UInt8]
        let isRecovered: Bool
    }

    final class ReceiverState {
        let receiverID: UInt32
        var participantID: UInt32
        var ssrc: UInt32
        var trackID: UInt32
        var sourceEpoch: UInt32
        var decoder: AudioConverterRef?
        let decInput = DecoderInputBox()
        let pcmScratch: UnsafeMutablePointer<Float>

        // Sequence extension, duplicate suppression & drift/starvation recovery
        var maxExtSeq: Int64?
        var nextPlayTS: UInt32?
        var jitter: [UInt32: JitterEntry] = [:] // keyed by RTP timestamp
        var lastActiveMs: UInt64 = 0
        var consecutiveMisses = 0
        var singlePacketWaitTicks = 0
        var currentGlitchMs: UInt32 = 0

        // Honest QST1 counters
        var playedMs: UInt32 = 0
        var concealedMs: UInt32 = 0
        var underruns: UInt32 = 0
        var packetsLost: UInt32 = 0
        var packetsRecovered: UInt32 = 0

        // Bounded reorder buffer (20 ms frames -> max 10 frames = 200 ms)
        static let maxJitterFrames = 10
        static let initialJitterFrames = 2
        static let maxConsecutiveMisses = 15            // 300 ms starvation -> rebuffer
        static let resyncThresholdSamples: Int32 = 48_000 // 1 s drift/jump -> resync

        init?(receiverID: UInt32, participantID: UInt32, ssrc: UInt32, trackID: UInt32, sourceEpoch: UInt32) {
            self.receiverID = receiverID
            self.participantID = participantID
            self.ssrc = ssrc
            self.trackID = trackID
            self.sourceEpoch = sourceEpoch
            self.pcmScratch = .allocate(capacity: QASignalAudio.frameSamples)
            self.pcmScratch.initialize(repeating: 0, count: QASignalAudio.frameSamples)
            guard let dec = QASignalAudio.makeOpusDecoder() else {
                // `deinit` runs automatically on return nil after all stored properties are initialized.
                return nil
            }
            self.decoder = dec
        }

        deinit {
            if let d = decoder {
                AudioConverterDispose(d)
                decoder = nil
            }
            pcmScratch.deinitialize(count: QASignalAudio.frameSamples)
            pcmScratch.deallocate()
        }

        func extendSeq(_ seq: UInt16) -> Int64 {
            guard let prev = maxExtSeq else { return Int64(seq) }
            let delta = Int16(bitPattern: seq &- UInt16(truncatingIfNeeded: prev))
            return prev + Int64(delta)
        }

        func resetForRebuffer() {
            jitter.removeAll(keepingCapacity: true)
            nextPlayTS = nil
            consecutiveMisses = 0
            singlePacketWaitTicks = 0
            currentGlitchMs = 0
        }

        func insert(extSeq: Int64, ts: UInt32, payload: [UInt8], isRecovered: Bool, nowMs: UInt64) {
            lastActiveMs = nowMs
            if let playTS = nextPlayTS {
                let tsDelta = Int32(bitPattern: ts &- playTS)
                if tsDelta < -Self.resyncThresholdSamples || tsDelta > Self.resyncThresholdSamples {
                    // Sender clock reset, restart, or large DTX jump: resync cleanly instead of silencing forever.
                    jitter.removeAll(keepingCapacity: true)
                    nextPlayTS = nil
                    consecutiveMisses = 0
                    singlePacketWaitTicks = 0
                    maxExtSeq = extSeq
                } else if tsDelta < 0 {
                    return
                }
            }
            // Duplicate suppression by timestamp.
            if jitter[ts] != nil { return }
            var evictedExpected = false
            if jitter.count >= Self.maxJitterFrames {
                if let oldest = jitter.keys.min(by: { Int32(bitPattern: $0 &- $1) < 0 }) {
                    jitter.removeValue(forKey: oldest)
                    if let playTS = nextPlayTS, Int32(bitPattern: playTS &- oldest) <= 0 {
                        evictedExpected = true
                    }
                }
            }
            jitter[ts] = JitterEntry(extSeq: extSeq, timestamp: ts, payload: payload, isRecovered: isRecovered)
            if evictedExpected, let playTS = nextPlayTS,
               let earliest = jitter.keys.min(by: { Int32(bitPattern: $0 &- $1) < 0 }) {
                let skippedSamples = Int32(bitPattern: earliest &- playTS)
                if skippedSamples > 0 {
                    let frameTS = Int32(QASignalAudio.frameSamples)
                    let skippedFrames = (skippedSamples + frameTS - 1) / frameTS
                    packetsLost &+= UInt32(skippedFrames)
                    nextPlayTS = earliest
                    consecutiveMisses = 0
                    singlePacketWaitTicks = 0
                }
            }
            if nextPlayTS == nil && jitter.count >= Self.initialJitterFrames {
                nextPlayTS = jitter.keys.min(by: { Int32(bitPattern: $0 &- $1) < 0 })
                consecutiveMisses = 0
                singlePacketWaitTicks = 0
            }
        }

        func popNextFrame(into dst: UnsafeMutablePointer<Float>) -> Bool {
            if nextPlayTS == nil {
                if !jitter.isEmpty {
                    singlePacketWaitTicks += 1
                    if singlePacketWaitTicks >= Self.initialJitterFrames {
                        nextPlayTS = jitter.keys.min(by: { Int32(bitPattern: $0 &- $1) < 0 })
                        consecutiveMisses = 0
                        singlePacketWaitTicks = 0
                    }
                } else {
                    singlePacketWaitTicks = 0
                }
            }
            guard let playTS = nextPlayTS else { return false }
            let frameTS = UInt32(QASignalAudio.frameSamples)
            nextPlayTS = playTS &+ frameTS

            if let entry = jitter.removeValue(forKey: playTS) {
                consecutiveMisses = 0
                if decode(entry.payload, into: dst) {
                    playedMs &+= 20
                    currentGlitchMs = 0
                    if entry.isRecovered {
                        packetsRecovered &+= 1
                    }
                    return true
                }
                playedMs &+= 20
                concealedMs &+= 20
                currentGlitchMs &+= 20
                return false
            }

            // Missing expected frame: honest loss, concealment, underrun, and glitch accounting.
            underruns &+= 1
            packetsLost &+= 1
            playedMs &+= 20
            concealedMs &+= 20
            currentGlitchMs &+= 20
            consecutiveMisses += 1
            if consecutiveMisses >= Self.maxConsecutiveMisses {
                // Stop chasing an empty timeline so subsequent packets rebuffer cleanly.
                nextPlayTS = nil
                consecutiveMisses = 0
                singlePacketWaitTicks = 0
            }
            if decodePLC(into: dst) {
                return true
            }
            return false
        }

        private func decode(_ bytes: [UInt8], into dst: UnsafeMutablePointer<Float>) -> Bool {
            guard let dec = decoder, !bytes.isEmpty, bytes.count <= QASignalAudio.maxOpusFrameBytes else {
                dst.initialize(repeating: 0, count: QASignalAudio.frameSamples)
                return false
            }
            let (dataPtr, descPtr) = decInput.nextSlot()
            bytes.withUnsafeBufferPointer { src in
                if let base = src.baseAddress {
                    dataPtr.update(from: base, count: src.count)
                }
            }
            decInput.len = UInt32(bytes.count)
            descPtr.pointee = AudioStreamPacketDescription(
                mStartOffset: 0,
                mVariableFramesInPacket: UInt32(QASignalAudio.frameSamples),
                mDataByteSize: UInt32(bytes.count)
            )
            decInput.available = true

            var ioPackets = UInt32(QASignalAudio.frameSamples)
            var outABL = AudioBufferList(
                mNumberBuffers: 1,
                mBuffers: AudioBuffer(
                    mNumberChannels: 1,
                    mDataByteSize: UInt32(QASignalAudio.frameSamples * MemoryLayout<Float>.size),
                    mData: dst
                )
            )
            let status = AudioConverterFillComplexBuffer(dec, { _, ioPkts, ioData, outDesc, userData in
                guard let userData else { return -1 }
                let box = Unmanaged<DecoderInputBox>.fromOpaque(userData).takeUnretainedValue()
                if !box.available {
                    ioPkts.pointee = 0
                    return QASignalAudio.errNoDataNow
                }
                box.available = false
                ioPkts.pointee = 1
                ioData.pointee.mBuffers.mNumberChannels = 1
                ioData.pointee.mBuffers.mDataByteSize = box.len
                ioData.pointee.mBuffers.mData = UnsafeMutableRawPointer(box.activeData)
                if let outDesc {
                    outDesc.pointee = box.activeDesc
                }
                return noErr
            }, Unmanaged.passUnretained(decInput).toOpaque(), &ioPackets, &outABL, nil)

            let produced = Int(ioPackets)
            guard (status == noErr || status == QASignalAudio.errNoDataNow) && produced > 0 else {
                dst.initialize(repeating: 0, count: QASignalAudio.frameSamples)
                return false
            }
            if produced < QASignalAudio.frameSamples {
                dst.advanced(by: produced).initialize(repeating: 0, count: QASignalAudio.frameSamples - produced)
            }
            return true
        }

        private func decodePLC(into dst: UnsafeMutablePointer<Float>) -> Bool {
            guard let dec = decoder else {
                dst.initialize(repeating: 0, count: QASignalAudio.frameSamples)
                return false
            }
            // Apple's Opus AudioConverter invokes real in-band PLC when fed 1 packet with
            // mDataByteSize == 0 and a valid non-nil persistent buffer pointer.
            // Never return 0 packets with noErr (which poisons the converter with EOS).
            let (_, descPtr) = decInput.nextSlot()
            decInput.len = 0
            descPtr.pointee = AudioStreamPacketDescription(
                mStartOffset: 0,
                mVariableFramesInPacket: UInt32(QASignalAudio.frameSamples),
                mDataByteSize: 0
            )
            decInput.available = true

            var ioPackets = UInt32(QASignalAudio.frameSamples)
            var outABL = AudioBufferList(
                mNumberBuffers: 1,
                mBuffers: AudioBuffer(
                    mNumberChannels: 1,
                    mDataByteSize: UInt32(QASignalAudio.frameSamples * MemoryLayout<Float>.size),
                    mData: dst
                )
            )
            let status = AudioConverterFillComplexBuffer(dec, { _, ioPkts, ioData, outDesc, userData in
                guard let userData else { return -1 }
                let box = Unmanaged<DecoderInputBox>.fromOpaque(userData).takeUnretainedValue()
                if !box.available {
                    ioPkts.pointee = 0
                    return QASignalAudio.errNoDataNow
                }
                box.available = false
                ioPkts.pointee = 1
                ioData.pointee.mBuffers.mNumberChannels = 1
                ioData.pointee.mBuffers.mDataByteSize = 0
                ioData.pointee.mBuffers.mData = UnsafeMutableRawPointer(box.activeData)
                if let outDesc {
                    outDesc.pointee = box.activeDesc
                }
                return noErr
            }, Unmanaged.passUnretained(decInput).toOpaque(), &ioPackets, &outABL, nil)

            let produced = Int(ioPackets)
            guard (status == noErr || status == QASignalAudio.errNoDataNow) && produced > 0 else {
                dst.initialize(repeating: 0, count: QASignalAudio.frameSamples)
                return false
            }
            if produced < QASignalAudio.frameSamples {
                dst.advanced(by: produced).initialize(repeating: 0, count: QASignalAudio.frameSamples - produced)
            }
            return true
        }
    }

    private struct StatsSnapshot: Sendable {
        var tracks: [QASignalRxStats]
        var health: QASignalAudioHealth
    }

    private let engine = AVAudioEngine()
    private var sourceNode: AVAudioSourceNode?
    let workQueue = DispatchQueue(label: "io.getstream.qasignal.audio", qos: .userInteractive)
    private let workQueueKey = DispatchSpecificKey<Bool>()

    private let monoFormat: AVAudioFormat
    private let captureRing = FloatRing(capacity: 48_000)   // 1 s headroom at hardware rate
    let playoutRing = FloatRing(capacity: 9_600)    // 200 ms headroom at 48 kHz
    private var captureSignal: DispatchSourceUserDataAdd?
    private var playoutTimer: DispatchSourceTimer?

    private var statsLock = os_unfair_lock()
    private var cachedStats = StatsSnapshot(tracks: [], health: .init())
    private var configLock = os_unfair_lock()
    private var _managesAudioSession = true

    // workQueue-confined state
    var sessionGen: UInt64 = 0
    var started = false
    var interrupted = false
    private var muted = false
    var sessionActivated = false
    #if os(iOS)
    var activateSession: () throws -> Void = {
        try AVAudioSession.sharedInstance().setActive(true)
    }
    var startEngine: (AVAudioEngine) throws -> Void = { engine in
        try engine.start()
    }
    #endif
    private var encoder: AudioConverterRef?
    private let encInput = EncoderInputBox()
    private var resampler: AVAudioConverter?
    private var inputHWFormat: AVAudioFormat?
    private var captureReadScratch = [Float](repeating: 0, count: 4_800)
    private var frameFIFO = [Float]()
    private var encodeScratch = [Float](repeating: 0, count: frameSamples)
    private var opusOutScratch = [UInt8](repeating: 0, count: maxOpusFrameBytes)
    private var rtpOutScratch = [UInt8](repeating: 0, count: 12 + maxOpusFrameBytes)
    private var mixAccum = [Float](repeating: 0, count: frameSamples)
    var receivers: [UInt32: ReceiverState] = [:]

    private var sendSSRC: UInt32 = 0
    private var sendPT: UInt8 = 96
    private var sendSeq: UInt16 = 0
    private var sendTS: UInt32 = 0
    private var uplinkDrops: UInt32 = 0
    private var maxGlitchMs: UInt32 = 0
    private var onRTP: (@Sendable (Data) -> Void)?
    private var observerTokens: [NSObjectProtocol] = []

    /// When `true`, `QASignalAudio` activates and configures `AVAudioSession` on `start()`
    /// and deactivates it on `stop()`. Set `false` if the host application manages `AVAudioSession`.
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

    public init() {
        self.monoFormat = AVAudioFormat(
            commonFormat: .pcmFormatFloat32,
            sampleRate: Self.sampleRate,
            channels: 1,
            interleaved: false
        )!
        self.frameFIFO.reserveCapacity(Self.frameSamples * 4)
        workQueue.setSpecific(key: workQueueKey, value: true)
    }

    deinit {
        stop()
    }

    private func onWorkQueue<T>(_ body: () throws -> T) rethrows -> T {
        if DispatchQueue.getSpecific(key: workQueueKey) == true {
            return try body()
        }
        return try workQueue.sync(execute: body)
    }

    public func setMuted(_ muted: Bool) {
        workQueue.async { self.muted = muted }
    }

    /// Transactional startup. On failure, rolls back every partially initialized resource
    /// so a subsequent `start()` can succeed cleanly.
    public func start(
        ssrc: UInt32,
        payloadType: UInt8 = 96,
        onRTP: @escaping @Sendable (Data) -> Void
    ) throws {
        guard payloadType <= 127 else {
            throw QASignalError.invalidArgument("payloadType must be <= 127")
        }
        try onWorkQueue {
            guard !started else { return }
            do {
                try startLocked(ssrc: ssrc, payloadType: payloadType, onRTP: onRTP)
            } catch {
                stopLocked()
                throw error
            }
        }
    }

    public func stop() {
        onWorkQueue {
            stopLocked()
        }
    }

    public func enqueueInboundRTP(_ pkt: QASignalInboundRTPPacket) {
        let gen = onWorkQueue { sessionGen }
        workQueue.async {
            guard self.started, self.sessionGen == gen else { return }
            self.handleInboundRTP(pkt)
        }
    }

    /// Queue-safe, deadlock-free QST1 stats snapshot (safe to call from `onRTP` or any thread).
    public func qst1Snapshot() -> ([QASignalRxStats], QASignalAudioHealth) {
        os_unfair_lock_lock(&statsLock)
        let snap = cachedStats
        os_unfair_lock_unlock(&statsLock)
        return (snap.tracks, snap.health)
    }

    // MARK: - workQueue-confined lifecycle

    private func startLocked(
        ssrc: UInt32,
        payloadType: UInt8,
        preserveClock: Bool = false,
        reconfigureSession: Bool = true,
        onRTP: @escaping @Sendable (Data) -> Void
    ) throws {
        if managesAudioSession && reconfigureSession {
            try configureAudioSession()
        }

        let input = engine.inputNode
        #if os(iOS)
        if !input.isVoiceProcessingEnabled {
            #if targetEnvironment(simulator)
            try? input.setVoiceProcessingEnabled(true)
            #else
            try input.setVoiceProcessingEnabled(true)
            #endif
        }
        #endif
        let hwFormat = input.outputFormat(forBus: 0)
        guard hwFormat.sampleRate > 0, hwFormat.channelCount > 0 else {
            throw QASignalError.audioStartFailed("invalid input hardware format")
        }

        guard let enc = Self.makeOpusEncoder() else {
            throw QASignalError.audioStartFailed("failed to create Opus AudioConverter encoder")
        }
        self.encoder = enc
        self.sendSSRC = ssrc
        self.sendPT = payloadType
        if !preserveClock {
            self.sendSeq = 0
            self.sendTS = 0
            self.uplinkDrops = 0
            self.maxGlitchMs = 0
            self.receivers.removeAll(keepingCapacity: true)
        }
        self.onRTP = onRTP
        self.frameFIFO.removeAll(keepingCapacity: true)
        self.captureRing.reset()
        self.playoutRing.reset()
        self.sessionGen &+= 1
        let activeGen = self.sessionGen
        self.interrupted = false

        self.inputHWFormat = hwFormat
        if hwFormat.sampleRate != Self.sampleRate || hwFormat.channelCount != 1 {
            guard let hwMono = AVAudioFormat(
                commonFormat: .pcmFormatFloat32,
                sampleRate: hwFormat.sampleRate,
                channels: 1,
                interleaved: false
            ), let conv = AVAudioConverter(from: hwMono, to: monoFormat) else {
                throw QASignalError.audioStartFailed("failed to create AVAudioConverter resampler")
            }
            conv.sampleRateConverterQuality = AVAudioQuality.medium.rawValue
            self.resampler = conv
        } else {
            self.resampler = nil
        }

        // Attach single lock-free pull-mode source node for mixed multi-speaker playout.
        let outRing = self.playoutRing
        let node = AVAudioSourceNode(format: monoFormat) { _, _, frameCount, audioBufferList -> OSStatus in
            let abl = UnsafeMutableAudioBufferListPointer(audioBufferList)
            guard !abl.isEmpty, let dst = abl[0].mData?.assumingMemoryBound(to: Float.self) else {
                return noErr
            }
            let n = Int(frameCount)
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

        // Coalescing wakeup from real-time tap -> workQueue (zero tap allocations or async closures).
        let sig = DispatchSource.makeUserDataAddSource(queue: workQueue)
        sig.setEventHandler { [weak self] in
            guard let self, self.started, self.sessionGen == activeGen else { return }
            self.drainCaptureRing()
        }
        sig.resume()
        self.captureSignal = sig

        // 20 ms mixed playout tick driving all per-receiver jitter buffers.
        let pTimer = DispatchSource.makeTimerSource(queue: workQueue)
        pTimer.schedule(deadline: .now() + .milliseconds(20), repeating: .milliseconds(20))
        pTimer.setEventHandler { [weak self] in
            guard let self, self.started, self.sessionGen == activeGen else { return }
            self.mixAndQueuePlayoutFrame()
        }
        pTimer.resume()
        self.playoutTimer = pTimer

        // Real-time capture tap: writes directly into preallocated lock-free ring + signals coalescer.
        let inRing = self.captureRing
        let isInterleaved = hwFormat.isInterleaved
        let channels = Int(hwFormat.channelCount)
        let tapFrames = AVAudioFrameCount(max(Int(hwFormat.sampleRate * 0.020), 256))
        input.installTap(onBus: 0, bufferSize: tapFrames, format: hwFormat) { buf, _ in
            let n = Int(buf.frameLength)
            guard n > 0 else { return }
            if let fData = buf.floatChannelData {
                let stride = isInterleaved ? channels : 1
                _ = inRing.write(from: fData[0], count: n, stride: stride)
                sig.add(data: 1)
            }
        }

        installSessionObservers()
        try engine.start()
        self.started = true
        publishStatsSnapshot()
    }

    private func stopLocked(deactivateSession: Bool = true, preserveReceivers: Bool = false) {
        sessionGen &+= 1
        let wasStarted = started
        started = false
        interrupted = false

        removeSessionObservers()
        engine.inputNode.removeTap(onBus: 0)
        captureSignal?.cancel()
        captureSignal = nil
        playoutTimer?.cancel()
        playoutTimer = nil

        if wasStarted || engine.isRunning {
            engine.stop()
        }
        if let node = sourceNode {
            engine.disconnectNodeOutput(node)
            engine.detach(node)
            sourceNode = nil
        }

        resampler = nil
        inputHWFormat = nil
        if let e = encoder {
            AudioConverterDispose(e)
            encoder = nil
        }
        if !preserveReceivers {
            receivers.removeAll(keepingCapacity: true)
        }
        frameFIFO.removeAll(keepingCapacity: true)
        captureRing.reset()
        playoutRing.reset()
        onRTP = nil

        #if os(iOS)
        if deactivateSession && sessionActivated {
            sessionActivated = false
            try? AVAudioSession.sharedInstance().setActive(false, options: .notifyOthersOnDeactivation)
        }
        #endif

        publishStatsSnapshot()
    }

    private func configureAudioSession() throws {
        #if os(iOS)
        let session = AVAudioSession.sharedInstance()
        let opts: AVAudioSession.CategoryOptions = [.defaultToSpeaker, .allowBluetoothHFP, .allowBluetoothA2DP]
        try session.setCategory(
            .playAndRecord,
            mode: .voiceChat,
            options: opts
        )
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
        let cfgObs = nc.addObserver(
            forName: .AVAudioEngineConfigurationChange,
            object: engine,
            queue: nil
        ) { [weak self] _ in
            guard let self else { return }
            self.workQueue.async {
                self.handleConfigurationChange(expectedGen: activeGen)
            }
        }
        let intObs = nc.addObserver(
            forName: AVAudioSession.interruptionNotification,
            object: nil,
            queue: nil
        ) { [weak self] note in
            guard let self,
                  let rawType = note.userInfo?[AVAudioSessionInterruptionTypeKey] as? UInt,
                  let type = AVAudioSession.InterruptionType(rawValue: rawType) else { return }
            self.workQueue.async {
                self.handleInterruption(began: type == .began, expectedGen: activeGen)
            }
        }
        observerTokens = [cfgObs, intObs]
        #endif
    }

    #if os(iOS)
    func handleConfigurationChange(expectedGen: UInt64) {
        guard started, sessionGen == expectedGen else { return }
        let ssrc = sendSSRC
        let pt = sendPT
        let cb = onRTP
        stopLocked(deactivateSession: false, preserveReceivers: true)
        guard let cb else {
            stopLocked()
            return
        }
        do {
            try startLocked(
                ssrc: ssrc,
                payloadType: pt,
                preserveClock: true,
                reconfigureSession: false,
                onRTP: cb
            )
        } catch {
            stopLocked()
        }
    }

    func handleInterruption(began: Bool, expectedGen: UInt64) {
        guard started, sessionGen == expectedGen else { return }
        if began {
            interrupted = true
            playoutRing.reset()
            for rx in receivers.values {
                rx.resetForRebuffer()
            }
            publishStatsSnapshot()
            return
        }
        playoutRing.reset()
        for rx in receivers.values {
            rx.resetForRebuffer()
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
            publishStatsSnapshot()
        } catch {
            stopLocked()
        }
    }
    #endif

    private func removeSessionObservers() {
        let nc = NotificationCenter.default
        for tok in observerTokens {
            nc.removeObserver(tok)
        }
        observerTokens.removeAll()
    }

    // MARK: - Capture, Resampling & Opus Encoding

    private func drainCaptureRing() {
        let overflow = captureRing.takeOverflowCount()
        if overflow > 0 {
            uplinkDrops &+= overflow
        }
        while true {
            let got = captureReadScratch.withUnsafeMutableBufferPointer { ptr -> Int in
                captureRing.read(into: ptr.baseAddress!, count: ptr.count)
            }
            if got == 0 { break }
            if let resampler, let hwFormat = inputHWFormat {
                resampleAndAppend(samples: got, hwSampleRate: hwFormat.sampleRate, resampler: resampler)
            } else {
                frameFIFO.append(contentsOf: captureReadScratch[0..<got])
            }
        }

        let activeGen = sessionGen
        while started, sessionGen == activeGen, frameFIFO.count >= Self.frameSamples {
            frameFIFO.withUnsafeBufferPointer { src in
                encodeScratch.withUnsafeMutableBufferPointer { dst in
                    dst.baseAddress!.update(from: src.baseAddress!, count: Self.frameSamples)
                }
            }
            // Pop before encoding/invoking onRTP so reentrant stop()/start() cannot corrupt frameFIFO.
            frameFIFO.removeFirst(Self.frameSamples)
            encodeFrame()
        }
        if started && sessionGen == activeGen {
            publishStatsSnapshot()
        }
    }

    private func resampleAndAppend(samples: Int, hwSampleRate: Double, resampler: AVAudioConverter) {
        guard let inFmt = AVAudioFormat(
            commonFormat: .pcmFormatFloat32,
            sampleRate: hwSampleRate,
            channels: 1,
            interleaved: false
        ), let inBuf = AVAudioPCMBuffer(pcmFormat: inFmt, frameCapacity: AVAudioFrameCount(samples)),
              let inPtr = inBuf.floatChannelData?[0] else {
            uplinkDrops &+= 1
            return
        }
        captureReadScratch.withUnsafeBufferPointer { src in
            inPtr.update(from: src.baseAddress!, count: samples)
        }
        inBuf.frameLength = AVAudioFrameCount(samples)

        let ratio = Self.sampleRate / hwSampleRate
        let outCap = AVAudioFrameCount(Int(Double(samples) * ratio) + 32)
        guard let outBuf = AVAudioPCMBuffer(pcmFormat: monoFormat, frameCapacity: outCap) else {
            uplinkDrops &+= 1
            return
        }

        final class ResampleInput: @unchecked Sendable {
            let buffer: AVAudioPCMBuffer
            var fed = false
            init(_ buffer: AVAudioPCMBuffer) { self.buffer = buffer }
        }
        let inputBox = ResampleInput(inBuf)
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
            uplinkDrops &+= 1
        }
    }

    private func encodeFrame() {
        // Always advance the RTP media clock continuously even during mute or encode failures.
        let seq = sendSeq
        let ts = sendTS
        sendTS &+= UInt32(Self.frameSamples)

        guard !muted, let enc = encoder, let cb = onRTP else { return }

        let pcmPtr = encInput.nextSlot()
        encodeScratch.withUnsafeBufferPointer { src in
            pcmPtr.update(from: src.baseAddress!, count: Self.frameSamples)
        }
        encInput.bytes = UInt32(Self.frameSamples * MemoryLayout<Float>.size)
        encInput.available = true

        var pktDesc = AudioStreamPacketDescription()
        var outPackets: UInt32 = 1
        let err: OSStatus = opusOutScratch.withUnsafeMutableBufferPointer { oPtr in
            var outABL = AudioBufferList(
                mNumberBuffers: 1,
                mBuffers: AudioBuffer(
                    mNumberChannels: 1,
                    mDataByteSize: UInt32(oPtr.count),
                    mData: oPtr.baseAddress
                )
            )
            return AudioConverterFillComplexBuffer(enc, { _, ioPackets, ioData, _, userData in
                guard let userData else { return -1 }
                let box = Unmanaged<EncoderInputBox>.fromOpaque(userData).takeUnretainedValue()
                if !box.available {
                    ioPackets.pointee = 0
                    return QASignalAudio.errNoDataNow
                }
                box.available = false
                ioPackets.pointee = UInt32(QASignalAudio.frameSamples)
                ioData.pointee.mBuffers.mNumberChannels = 1
                ioData.pointee.mBuffers.mDataByteSize = box.bytes
                ioData.pointee.mBuffers.mData = UnsafeMutableRawPointer(box.activePtr)
                return noErr
            }, Unmanaged.passUnretained(encInput).toOpaque(), &outPackets, &outABL, &pktDesc)
        }

        let encodedLen = (err == noErr || err == Self.errNoDataNow) ? Int(pktDesc.mDataByteSize) : 0
        guard encodedLen > 0, encodedLen <= Self.maxOpusFrameBytes else {
            uplinkDrops &+= 1
            return
        }

        sendSeq &+= 1
        let n = rtpOutScratch.withUnsafeMutableBufferPointer { dst in
            opusOutScratch.withUnsafeBufferPointer { src in
                qa_signal_pack_rtp(
                    sendPT, false, seq, ts, sendSSRC, src.baseAddress, encodedLen, dst.baseAddress, dst.count
                )
            }
        }
        guard n > 0 else {
            uplinkDrops &+= 1
            return
        }
        cb(Data(rtpOutScratch.prefix(n)))
    }

    // MARK: - Inbound Routing, Per-Receiver Jitter & Mixing

    func handleInboundRTP(_ pkt: QASignalInboundRTPPacket) {
        guard !interrupted else { return }
        // Filter out RTX and non-Opus tracks cleanly using resolved media route.
        guard !pkt.isRTX else { return }
        guard pkt.codec == .opus || pkt.codec == .unspecified else { return }
        guard pkt.receiverID != 0 || pkt.trackID != 0 else { return }

        var pt: UInt8 = 0
        var marker = false
        var seq: UInt16 = 0
        var ts: UInt32 = 0
        var ssrc: UInt32 = 0
        var pOff = 0
        var pLen = 0
        let parsed = pkt.data.withUnsafeBytes { raw -> Bool in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return false }
            return qa_signal_parse_rtp(base, raw.count, &pt, &marker, &seq, &ts, &ssrc, &pOff, &pLen)
        }
        guard parsed, pLen > 0, pOff + pLen <= pkt.data.count else { return }

        let key = pkt.receiverID != 0 ? pkt.receiverID : pkt.ssrc
        let nowMs = DispatchTime.now().uptimeNanoseconds / 1_000_000
        let rx: ReceiverState
        if let existing = receivers[key] {
            if existing.trackID != pkt.trackID
                || existing.sourceEpoch != pkt.generation
                || existing.participantID != pkt.participantID
                || existing.ssrc != ssrc
            {
                // Reassigned receiver: reset decoder & jitter state cleanly.
                guard let replacement = ReceiverState(
                    receiverID: key,
                    participantID: pkt.participantID,
                    ssrc: ssrc,
                    trackID: pkt.trackID,
                    sourceEpoch: pkt.generation
                ) else {
                    return
                }
                receivers[key] = replacement
                rx = replacement
            } else {
                rx = existing
            }
        } else {
            if receivers.count >= Self.maxReceivers {
                if let oldestKey = receivers.min(by: { $0.value.lastActiveMs < $1.value.lastActiveMs })?.key {
                    receivers.removeValue(forKey: oldestKey)
                }
            }
            guard let created = ReceiverState(
                receiverID: key,
                participantID: pkt.participantID,
                ssrc: ssrc,
                trackID: pkt.trackID,
                sourceEpoch: pkt.generation
            ) else {
                return
            }
            receivers[key] = created
            rx = created
        }

        let extSeq = rx.extendSeq(seq)
        if let prev = rx.maxExtSeq {
            if extSeq > prev {
                rx.maxExtSeq = extSeq
            }
        } else {
            rx.maxExtSeq = extSeq
        }

        let baseIdx = pkt.data.startIndex
        if pkt.isRED {
            var ppt: UInt8 = 0
            var primOff = 0
            var primLen = 0
            var rpt: UInt8 = 0
            var rtsOff: UInt16 = 0
            var redOff = 0
            var redLen = 0
            let count = pkt.data.withUnsafeBytes { raw -> Int in
                guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return 0 }
                return qa_signal_unpack_red(
                    base, raw.count, &ppt, &primOff, &primLen, &rpt, &rtsOff, &redOff, &redLen
                )
            }
            guard count > 0, primLen > 0, primOff + primLen <= pkt.data.count else { return }
            if count == 2, redLen > 0, redOff + redLen <= pkt.data.count {
                let redTS = ts &- UInt32(rtsOff)
                let redBytes = Array(pkt.data[(baseIdx + redOff)..<(baseIdx + redOff + redLen)])
                rx.insert(extSeq: extSeq - 1, ts: redTS, payload: redBytes, isRecovered: true, nowMs: nowMs)
            }
            let primBytes = Array(pkt.data[(baseIdx + primOff)..<(baseIdx + primOff + primLen)])
            rx.insert(extSeq: extSeq, ts: ts, payload: primBytes, isRecovered: false, nowMs: nowMs)
        } else {
            let opusBytes = Array(pkt.data[(baseIdx + pOff)..<(baseIdx + pOff + pLen)])
            rx.insert(extSeq: extSeq, ts: ts, payload: opusBytes, isRecovered: false, nowMs: nowMs)
        }
    }

    func mixAndQueuePlayoutFrame() {
        guard !interrupted else { return }
        mixAccum.withUnsafeMutableBufferPointer { ptr in
            ptr.baseAddress!.initialize(repeating: 0, count: Self.frameSamples)
        }
        var active = 0
        for rx in receivers.values {
            if rx.popNextFrame(into: rx.pcmScratch) {
                active += 1
                for i in 0..<Self.frameSamples {
                    mixAccum[i] += rx.pcmScratch[i]
                }
            }
            if rx.currentGlitchMs > maxGlitchMs {
                maxGlitchMs = rx.currentGlitchMs
            }
        }
        if active > 1 {
            // Soft limiter clamp to [-1, 1] without harsh wrapping.
            for i in 0..<Self.frameSamples {
                mixAccum[i] = max(-1.0, min(1.0, mixAccum[i]))
            }
        }
        mixAccum.withUnsafeBufferPointer { ptr in
            _ = playoutRing.write(from: ptr.baseAddress!, count: Self.frameSamples)
        }
        publishStatsSnapshot()
    }

    private func publishStatsSnapshot() {
        let trackStats = receivers.values.map { rx in
            QASignalRxStats(
                trackID: rx.trackID,
                sourceEpoch: rx.sourceEpoch,
                playedMs: rx.playedMs,
                concealedMs: rx.concealedMs,
                underruns: rx.underruns,
                bufferMs: UInt32(rx.jitter.count * 20),
                packetsLost: rx.packetsLost,
                packetsRecovered: rx.packetsRecovered
            )
        }
        let health = QASignalAudioHealth(maxGlitchMs: maxGlitchMs, uplinkDrops: uplinkDrops)
        os_unfair_lock_lock(&statsLock)
        cachedStats = StatsSnapshot(tracks: trackStats, health: health)
        os_unfair_lock_unlock(&statsLock)
    }

    // MARK: - AudioConverter Factories

    static func makeOpusEncoder() -> AudioConverterRef? {
        var pcm = pcmASBD()
        var opus = opusASBD()
        var enc: AudioConverterRef?
        guard AudioConverterNew(&pcm, &opus, &enc) == noErr else { return nil }
        return enc
    }

    static func makeOpusDecoder() -> AudioConverterRef? {
        var opus = opusASBD()
        var pcm = pcmASBD()
        var dec: AudioConverterRef?
        guard AudioConverterNew(&opus, &pcm, &dec) == noErr else { return nil }
        return dec
    }

    private static func pcmASBD() -> AudioStreamBasicDescription {
        AudioStreamBasicDescription(
            mSampleRate: sampleRate,
            mFormatID: kAudioFormatLinearPCM,
            mFormatFlags: kAudioFormatFlagIsFloat | kAudioFormatFlagIsPacked,
            mBytesPerPacket: 4,
            mFramesPerPacket: 1,
            mBytesPerFrame: 4,
            mChannelsPerFrame: 1,
            mBitsPerChannel: 32,
            mReserved: 0
        )
    }

    private static func opusASBD() -> AudioStreamBasicDescription {
        AudioStreamBasicDescription(
            mSampleRate: sampleRate,
            mFormatID: kAudioFormatOpus,
            mFormatFlags: 0,
            mBytesPerPacket: 0,
            mFramesPerPacket: UInt32(frameSamples),
            mBytesPerFrame: 0,
            mChannelsPerFrame: 1,
            mBitsPerChannel: 0,
            mReserved: 0
        )
    }
}
