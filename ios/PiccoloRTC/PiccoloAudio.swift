import AVFoundation
import Foundation
import os
import PiccoloOpusCore
import PiccoloTransportBridge
import QuicAudioSignalCore

/// Real-time-safe, single-owner 48 kHz mono 20 ms (960-sample) bundled libopus + RTP/QST1 adapter.
///
/// Key guarantees:
/// - All mutable codec state, jitter buffers, and mixer state are owned strictly by `workQueue`.
///   Codec disposal happens ONLY inside `workQueue.sync` after stopping capture and bumping
///   the session generation.
/// - Bundles plain `libopus 1.6.1` (`PiccoloOpusCore`) — zero OS codec dependency, real in-band
///   FEC (LBRR, 10% expected loss default), native Opus PLC, and explicit DTX/bitrate controls.
/// - Capture tap performs ZERO heap allocations and ZERO `DispatchQueue.async` calls:
///   it writes raw mono/interleaved samples into a preallocated SPSC float ring buffer
///   and signals a `DispatchSourceUserDataAdd` coalescer consumed on `workQueue`.
/// - Resamples any hardware sample rate (16 kHz HFP, 24 kHz, 44.1 kHz, 48 kHz) to
///   48 kHz mono using a persistent `AVAudioConverter`, accumulating into exact
///   960-sample frames.
/// - Uses a 1,275-byte Opus encode output buffer (RFC 6716 max single frame).
/// - Maintains bounded per-receiver decoders, RTP-timestamp jitter buffers, duplicate
///   suppression, reordering, LBRR FEC, and honest RED recovery accounting (max 16 receivers).
/// - Mixes multiple concurrent speakers into one 48 kHz output interval via a single
///   `AVAudioSourceNode` pull callback reading from a preallocated lock-free SPSC output ring.
/// - Advances RTP timestamps continuously during mute and encoder failures.
/// - Transactional `start()` rollback, safe restart, and `AVAudioSession` route/interruption handling.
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
    static let maxREDPrevBytes: Int = 1_023
    static let maxREDTimestampOffset: UInt32 = 16_384
    static let maxREDDatagramBytes: Int = 1_400
    static let maxREDRedundantBlocks: Int = 3
    static let rtxHistorySize: Int = 64
    static let rtxHeaderBytes: Int = 2
    static let nackMinIntervalMs: UInt64 = 40
    static let nackRetryIntervalMs: UInt64 = 40
    static let nackMaxRetries: UInt8 = 3
    static let nackMaxBatch: Int = 16
    static let nackMaxGapFrames: Int64 = 64
    public typealias AudioProcessor = @Sendable (UnsafeMutableBufferPointer<Float>) -> Void

    // Preallocated single-producer / single-consumer float ring buffer backed by
    // C11 _Atomic acquire/release indices in PiccoloTransportBridge (zero locks, zero allocs).
    final class FloatRing: @unchecked Sendable {
        let capacity: Int
        private let raw: OpaquePointer

        init(capacity: Int) {
            guard let ptr = PiccoloFloatRingCreate(capacity) else {
                preconditionFailure("PiccoloFloatRingCreate failed for capacity \(capacity)")
            }
            self.raw = ptr
            self.capacity = capacity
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

        func available() -> Int {
            PiccoloFloatRingAvailable(raw)
        }

        func takeOverflowCount() -> UInt32 {
            PiccoloFloatRingTakeOverflowCount(raw)
        }
    }

    struct JitterEntry {
        let extSeq: Int64
        let timestamp: UInt32
        let slot: Int
        let length: Int
        let isRecovered: Bool
    }

    struct REDSpanBlock {
        var back: Int64 = 0
        var tsOffset: UInt16 = 0
        var offset: Int = 0
        var length: Int = 0
    }

    struct ParsedRED {
        var redundantCount: Int = 0
        var r0 = REDSpanBlock()
        var r1 = REDSpanBlock()
        var r2 = REDSpanBlock()
        var primaryOffset: Int = 0
        var primaryLength: Int = 0

        @inline(__always)
        mutating func setRedundant(_ index: Int, _ block: REDSpanBlock) {
            switch index {
            case 0: r0 = block
            case 1: r1 = block
            default: r2 = block
            }
        }

        @inline(__always)
        func redundant(at index: Int) -> REDSpanBlock {
            switch index {
            case 0: return r0
            case 1: return r1
            default: return r2
            }
        }
    }

    typealias REDSpan = (ts: UInt32, ptr: UnsafePointer<UInt8>?, len: Int)

    final class ReceiverState {
        let receiverID: UInt32
        var participantID: UInt32
        var ssrc: UInt32
        let trackID: UInt32
        let sourceEpoch: UInt32
        var lastGeneration: UInt32
        var sessionKey: String = ""
        var decoder: OpaquePointer?
        let pcmScratch: UnsafeMutablePointer<Float>
        private let payloadSlab: UnsafeMutablePointer<UInt8>
        private var usedSlotMask: UInt16 = 0

        struct NackEntry {
            var attempts: UInt8 = 0
            var lastSentMs: UInt64 = 0
        }

        // Sequence extension, duplicate suppression & drift/starvation recovery
        var maxExtSeq: Int64?
        var lastPlayedExtSeq: Int64?
        var nextPlayTS: UInt32?
        var jitter: [UInt32: JitterEntry] = [:] // keyed by RTP timestamp
        var missingSeqs: Set<Int64> = []
        var nackState: [Int64: NackEntry] = [:]
        var pruneNackScratch: [Int64] = []
        var lastNackMs: UInt64 = 0
        var lastActiveMs: UInt64 = 0
        var consecutiveMisses = 0
        var singlePacketWaitTicks = 0
        var currentGlitchMs: UInt32 = 0
        var inSilence = false

        // Honest QST1 counters
        var playedMs: UInt32 = 0
        var concealedMs: UInt32 = 0
        var underruns: UInt32 = 0
        var packetsLost: UInt32 = 0
        var packetsRecovered: UInt32 = 0

        // Bounded reorder buffer (20 ms frames -> max 10 frames = 200 ms)
        static let maxJitterFrames = 10
        static let initialJitterFrames = 2
        static let maxPLCFrames = 5                     // 100 ms PLC cap for non-DTX loss
        static let maxConsecutiveMisses = 15            // 300 ms starvation -> rebuffer
        static let resyncThresholdSamples: Int32 = 48_000 // 1 s drift/jump -> resync

        init?(receiverID: UInt32, participantID: UInt32, ssrc: UInt32, trackID: UInt32, sourceEpoch: UInt32, generation: UInt32 = 0) {
            self.receiverID = receiverID
            self.participantID = participantID
            self.ssrc = ssrc
            self.trackID = trackID
            self.sourceEpoch = sourceEpoch
            self.lastGeneration = generation
            self.pcmScratch = .allocate(capacity: AudioEngine.frameSamples)
            self.pcmScratch.initialize(repeating: 0, count: AudioEngine.frameSamples)
            self.payloadSlab = .allocate(capacity: Self.maxJitterFrames * AudioEngine.maxOpusFrameBytes)
            self.jitter.reserveCapacity(Self.maxJitterFrames)
            self.pruneNackScratch.reserveCapacity(Int(AudioEngine.nackMaxGapFrames))
            guard let dec = qa_opus_decoder_create(Int32(AudioEngine.sampleRate), 1) else {
                // `deinit` runs automatically on return nil after all stored properties are initialized.
                return nil
            }
            self.decoder = dec
        }

        deinit {
            if let d = decoder {
                qa_opus_decoder_destroy(d)
                decoder = nil
            }
            payloadSlab.deallocate()
            pcmScratch.deinitialize(count: AudioEngine.frameSamples)
            pcmScratch.deallocate()
        }

        @inline(__always)
        private func slotPtr(_ slot: Int) -> UnsafeMutablePointer<UInt8> {
            payloadSlab.advanced(by: slot * AudioEngine.maxOpusFrameBytes)
        }

        @inline(__always)
        private func allocSlot() -> Int {
            let free = ~usedSlotMask
            let bit = free.trailingZeroBitCount
            precondition(bit < Self.maxJitterFrames)
            usedSlotMask |= (1 << bit)
            return bit
        }

        @inline(__always)
        private func releaseSlot(_ slot: Int) {
            usedSlotMask &= ~(1 << slot)
        }

        func removeJitterEntry(forKey ts: UInt32) {
            if let removed = jitter.removeValue(forKey: ts) {
                releaseSlot(removed.slot)
            }
        }

        @inline(__always)
        static func isOpusDTXSilence(_ ptr: UnsafePointer<UInt8>, count: Int) -> Bool {
            if count <= 2 { return true }
            if count == 3 {
                return ptr[0] == 0xf8 && ptr[1] == 0xff && ptr[2] == 0xfe
            }
            return false
        }

        func extendSeq(_ seq: UInt16) -> Int64 {
            guard let prev = maxExtSeq else { return Int64(seq) }
            let delta = Int16(bitPattern: seq &- UInt16(truncatingIfNeeded: prev))
            return prev + Int64(delta)
        }

        func resetForRebuffer() {
            jitter.removeAll(keepingCapacity: true)
            usedSlotMask = 0
            missingSeqs.removeAll(keepingCapacity: true)
            nackState.removeAll(keepingCapacity: true)
            lastNackMs = 0
            nextPlayTS = nil
            lastPlayedExtSeq = nil
            consecutiveMisses = 0
            singlePacketWaitTicks = 0
            currentGlitchMs = 0
            inSilence = false
            if let d = decoder {
                _ = qa_opus_decoder_reset(d)
            }
        }

        func insert(extSeq: Int64, ts: UInt32, payload: [UInt8], isRecovered: Bool, nowMs: UInt64) {
            payload.withUnsafeBufferPointer { buf in
                insert(
                    extSeq: extSeq,
                    ts: ts,
                    payload: buf.baseAddress,
                    length: buf.count,
                    isRecovered: isRecovered,
                    nowMs: nowMs
                )
            }
        }

        func insert(
            extSeq: Int64,
            ts: UInt32,
            payload: UnsafePointer<UInt8>?,
            length: Int,
            isRecovered: Bool,
            nowMs: UInt64
        ) {
            guard length >= 0, length <= AudioEngine.maxOpusFrameBytes else { return }
            lastActiveMs = nowMs
            if let playTS = nextPlayTS {
                let tsDelta = Int32(bitPattern: ts &- playTS)
                if tsDelta < -Self.resyncThresholdSamples || tsDelta > Self.resyncThresholdSamples {
                    // Sender clock reset, restart, or large DTX jump: resync cleanly instead of silencing forever.
                    jitter.removeAll(keepingCapacity: true)
                    usedSlotMask = 0
                    missingSeqs.removeAll(keepingCapacity: true)
                    nackState.removeAll(keepingCapacity: true)
                    lastNackMs = 0
                    nextPlayTS = nil
                    lastPlayedExtSeq = nil
                    consecutiveMisses = 0
                    singlePacketWaitTicks = 0
                    inSilence = false
                    maxExtSeq = extSeq
                    if let d = decoder {
                        _ = qa_opus_decoder_reset(d)
                    }
                } else if tsDelta < 0 {
                    return
                }
            }
            // Duplicate suppression by timestamp, while letting an original packet replace a RED copy.
            if let existing = jitter[ts] {
                if existing.isRecovered && !isRecovered {
                    if length > 0, let payload {
                        slotPtr(existing.slot).update(from: payload, count: length)
                    }
                    jitter[ts] = JitterEntry(
                        extSeq: extSeq,
                        timestamp: ts,
                        slot: existing.slot,
                        length: length,
                        isRecovered: false
                    )
                }
                return
            }
            var evictedExpected = false
            if jitter.count >= Self.maxJitterFrames {
                if let oldest = jitter.keys.min(by: { Int32(bitPattern: $0 &- $1) < 0 }),
                   let removed = jitter.removeValue(forKey: oldest) {
                    releaseSlot(removed.slot)
                    if let playTS = nextPlayTS, Int32(bitPattern: playTS &- oldest) <= 0 {
                        evictedExpected = true
                    }
                }
            }
            let slot = allocSlot()
            if length > 0, let payload {
                slotPtr(slot).update(from: payload, count: length)
            }
            jitter[ts] = JitterEntry(extSeq: extSeq, timestamp: ts, slot: slot, length: length, isRecovered: isRecovered)
            if evictedExpected, let playTS = nextPlayTS,
               let earliest = jitter.keys.min(by: { Int32(bitPattern: $0 &- $1) < 0 }) {
                let skippedSamples = Int32(bitPattern: earliest &- playTS)
                if skippedSamples > 0 {
                    let frameTS = Int32(AudioEngine.frameSamples)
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
            let frameTS = UInt32(AudioEngine.frameSamples)
            nextPlayTS = playTS &+ frameTS

            if let entry = jitter.removeValue(forKey: playTS) {
                defer { releaseSlot(entry.slot) }
                consecutiveMisses = 0
                lastPlayedExtSeq = max(lastPlayedExtSeq ?? entry.extSeq, entry.extSeq)
                let src = UnsafePointer(slotPtr(entry.slot))
                if decode(src, count: entry.length, into: dst) {
                    inSilence = Self.isOpusDTXSilence(src, count: entry.length)
                    playedMs &+= 20
                    currentGlitchMs = 0
                    if entry.isRecovered {
                        packetsRecovered &+= 1
                    }
                    return true
                }
                inSilence = false
                playedMs &+= 20
                concealedMs &+= 20
                currentGlitchMs &+= 20
                return false
            }

            // Intentional mute/DTX gap: sender advanced RTP timestamp without advancing sequence number.
            if let lastSeq = lastPlayedExtSeq,
               let earliest = jitter.values.min(by: { Int32(bitPattern: $0.timestamp &- $1.timestamp) < 0 }),
               earliest.extSeq == lastSeq + 1
            {
                inSilence = true
                dst.initialize(repeating: 0, count: AudioEngine.frameSamples)
                consecutiveMisses = 0
                currentGlitchMs = 0
                return false
            }

            // Following an Opus DTX frame or mute gap, stay cleanly in silence without fake PLC/underruns.
            if inSilence {
                dst.initialize(repeating: 0, count: AudioEngine.frameSamples)
                consecutiveMisses = 0
                currentGlitchMs = 0
                return false
            }

            // Missing expected frame: try 1-frame in-band LBRR FEC from the next buffered packet first.
            if let next = jitter[playTS &+ frameTS],
               decodeFEC(UnsafePointer(slotPtr(next.slot)), count: next.length, into: dst) {
                consecutiveMisses = 0
                playedMs &+= 20
                packetsLost &+= 1
                packetsRecovered &+= 1
                currentGlitchMs = 0
                return true
            }

            // Unrecovered missing frame: honest loss, concealment, underrun, and glitch accounting.
            underruns &+= 1
            packetsLost &+= 1
            playedMs &+= 20
            concealedMs &+= 20
            currentGlitchMs &+= 20
            consecutiveMisses += 1
            let didPLC: Bool
            if consecutiveMisses <= Self.maxPLCFrames {
                didPLC = decodePLC(into: dst)
            } else {
                dst.initialize(repeating: 0, count: AudioEngine.frameSamples)
                didPLC = false
            }
            if consecutiveMisses >= Self.maxConsecutiveMisses {
                // Stop chasing an empty timeline so subsequent packets rebuffer cleanly.
                nextPlayTS = nil
                lastPlayedExtSeq = nil
                inSilence = false
                consecutiveMisses = 0
                singlePacketWaitTicks = 0
                if let d = decoder {
                    _ = qa_opus_decoder_reset(d)
                }
            }
            return didPLC
        }

        private func decode(_ src: UnsafePointer<UInt8>, count: Int, into dst: UnsafeMutablePointer<Float>) -> Bool {
            guard let dec = decoder, count > 0, count <= AudioEngine.maxOpusFrameBytes else {
                dst.initialize(repeating: 0, count: AudioEngine.frameSamples)
                return false
            }
            let produced = Int(qa_opus_decode_float(dec, src, Int32(count), dst, Int32(AudioEngine.frameSamples), 0))
            guard produced > 0 else {
                dst.initialize(repeating: 0, count: AudioEngine.frameSamples)
                return false
            }
            if produced < AudioEngine.frameSamples {
                dst.advanced(by: produced).initialize(repeating: 0, count: AudioEngine.frameSamples - produced)
            }
            return true
        }

        private func decodeFEC(_ nextPtr: UnsafePointer<UInt8>, count: Int, into dst: UnsafeMutablePointer<Float>) -> Bool {
            guard let dec = decoder, count > 0, count <= AudioEngine.maxOpusFrameBytes else {
                return false
            }
            let produced = Int(qa_opus_decode_float(dec, nextPtr, Int32(count), dst, Int32(AudioEngine.frameSamples), 1))
            guard produced > 0 else {
                return false
            }
            if produced < AudioEngine.frameSamples {
                dst.advanced(by: produced).initialize(repeating: 0, count: AudioEngine.frameSamples - produced)
            }
            return true
        }

        private func decodePLC(into dst: UnsafeMutablePointer<Float>) -> Bool {
            guard let dec = decoder else {
                dst.initialize(repeating: 0, count: AudioEngine.frameSamples)
                return false
            }
            let produced = Int(qa_opus_decode_float(dec, nil, 0, dst, Int32(AudioEngine.frameSamples), 0))
            guard produced > 0 else {
                dst.initialize(repeating: 0, count: AudioEngine.frameSamples)
                return false
            }
            if produced < AudioEngine.frameSamples {
                dst.advanced(by: produced).initialize(repeating: 0, count: AudioEngine.frameSamples - produced)
            }
            return true
        }
    }

    private static let statsPublishIntervalMs: UInt64 = 200

    private final class ResampleInput: @unchecked Sendable {
        var buffer: AVAudioPCMBuffer?
        var fed = false
    }

    private struct TxPacket {
        var seq: UInt16 = 0
        var ts: UInt32 = 0
        var length: Int = 0
        var valid: Bool = false
    }

    private struct StatsSnapshot: Sendable {
        var tracks: [RxStats]
        var health: AudioHealth
    }

    private let engine = AVAudioEngine()
    private var sourceNode: AVAudioSourceNode?
    let workQueue = DispatchQueue(label: "io.getstream.piccolo.audio", qos: .userInteractive)
    private let workQueueKey = DispatchSpecificKey<Bool>()

    private let monoFormat: AVAudioFormat
    private let captureRing = FloatRing(capacity: 48_000)   // 1 s headroom at hardware rate
    let playoutRing = FloatRing(capacity: 9_600)    // 200 ms headroom at 48 kHz
    private var captureSignal: DispatchSourceUserDataAdd?
    private var playoutTimer: DispatchSourceTimer?

    private var statsLock = os_unfair_lock()
    private var cachedStats = StatsSnapshot(tracks: [], health: .init())
    private var levelsLock = os_unfair_lock()
    private var _levels: AudioLevels = .zero
    private var sessionGenLock = os_unfair_lock()
    private var _sessionGenSnapshot: UInt64 = 0
    private var configLock = os_unfair_lock()
    private var _managesAudioSession = true
    private var _onRouteChange: (@Sendable () -> Void)?

    // workQueue-confined state
    var sessionGen: UInt64 = 0
    var started = false
    var captureEnabled = true
    var inputTapInstalled = false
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
    var encoder: OpaquePointer?
    var maxDatagramSizeProvider: (@Sendable () -> Int)?
    var onEngineFailure: (@Sendable (Error) -> Void)?
    var nowMsProvider: @Sendable () -> UInt64 = { DispatchTime.now().uptimeNanoseconds / 1_000_000 }
    private var bitrateBps: Int32 = defaultBitrateBps
    private var dtxEnabled = true
    private var echoCancellation = true
    private var lossHintPercent: Int32 = defaultLossHintPercent
    private var resampler: AVAudioConverter?
    private var inputHWFormat: AVAudioFormat?
    private var hwMonoFormat: AVAudioFormat?
    private var resampleInBuf: AVAudioPCMBuffer?
    private var resampleOutBuf: AVAudioPCMBuffer?
    private let resampleInput = ResampleInput()
    private var captureReadScratch = [Float](repeating: 0, count: 4_800)
    private var frameFIFO = [Float]()
    private var frameFIFOReadOffset: Int = 0
    var encodeScratch = [Float](repeating: 0, count: frameSamples)
    private var rtpOutScratch = [UInt8](repeating: 0, count: maxREDDatagramBytes)
    private var rtxOutScratch = [UInt8](repeating: 0, count: 12 + rtxHeaderBytes + maxOpusFrameBytes)
    private var mixAccum = [Float](repeating: 0, count: frameSamples)
    private var lastStatsPublishMs: UInt64 = 0
    var receivers: [UInt32: ReceiverState] = [:]
    private var receiverAlias: [UInt32: UInt32] = [:]
    private var nextSourceEpoch: UInt32 = 1

    private func allocSourceEpoch() -> UInt32 {
        let e = nextSourceEpoch
        nextSourceEpoch = nextSourceEpoch &+ 1
        if nextSourceEpoch == 0 { nextSourceEpoch = 1 }
        return e
    }

    var sendSSRC: UInt32 = 0
    var sendPT: UInt8 = defaultPayloadType
    var sendSeq: UInt16 = 0
    var sendTS: UInt32 = 0
    var redEnabled: Bool = true
    var rtxEnabled: Bool = true
    var redPayloadType: UInt8 = defaultREDPayloadType
    var rtxPayloadType: UInt8 = defaultRTXPayloadType
    var rtxSSRC: UInt32 = 0
    private var rtxSeq: UInt16 = 0
    var isQUICTransport: @Sendable () -> Bool = { false }
    var sendRTCP: (@Sendable (Data) -> Void)?
    private let txPayloadSlab: UnsafeMutablePointer<UInt8>
    private var txRing = Array(repeating: TxPacket(), count: rtxHistorySize)
    private var prevTxSlots: (Int, Int, Int) = (-1, -1, -1)
    private var prevTxCount: Int = 0
    var adaptiveRed = AdaptiveRed()
    private var uplinkDrops: UInt32 = 0
    private var maxGlitchMs: UInt32 = 0
    var onRTP: (@Sendable (Data) -> Void)?
    private var captureProcessor: AudioProcessor?
    private var observerTokens: [NSObjectProtocol] = []

    /// When `true`, `AudioEngine` activates and configures `AVAudioSession` on `start()`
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
        self.txPayloadSlab = .allocate(capacity: Self.rtxHistorySize * Self.maxOpusFrameBytes)
        self.frameFIFO.reserveCapacity(Self.frameSamples * 4)
        workQueue.setSpecific(key: workQueueKey, value: true)
    }

    deinit {
        stop()
        txPayloadSlab.deallocate()
    }

    @inline(__always)
    private func txSlotPtr(_ slot: Int) -> UnsafeMutablePointer<UInt8> {
        txPayloadSlab.advanced(by: slot * Self.maxOpusFrameBytes)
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

    /// Mutes or unmutes decoded playout without tearing down the audio session or jitter buffers.
    public func setOutputMuted(_ muted: Bool) {
        workQueue.async {
            self.outputMuted = muted
            self.engine.mainMixerNode.outputVolume = muted ? 0.0 : 1.0
        }
    }

    #if os(iOS)
    private static func route(for portType: AVAudioSession.Port) -> AudioRoute {
        switch portType {
        case .builtInSpeaker:
            return .speaker
        case .builtInReceiver:
            return .earpiece
        case .bluetoothHFP, .bluetoothA2DP, .bluetoothLE:
            return .bluetooth
        case .headphones, .headsetMic, .usbAudio, .lineOut:
            return .wired
        default:
            return .unknown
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
                try? session.overrideOutputAudioPort(.speaker)
            case "earpiece", nil:
                self.preferredRoute = .earpiece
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
                try? session.overrideOutputAudioPort(.speaker)
            case .earpiece, .unknown:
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
            let clamped = max(500, min(512_000, bitrateBps))
            self.bitrateBps = clamped
            if let enc = self.encoder {
                _ = qa_opus_encoder_set_bitrate(enc, clamped)
            }
        }
    }

    public func setDTX(_ enabled: Bool) {
        workQueue.async {
            self.dtxEnabled = enabled
            if let enc = self.encoder {
                _ = qa_opus_encoder_set_dtx(enc, enabled ? 1 : 0)
            }
        }
    }

    public func setLossHint(_ percent: Int32) {
        workQueue.async {
            let clamped = max(0, min(50, percent))
            self.lossHintPercent = clamped
            if let enc = self.encoder {
                _ = qa_opus_encoder_set_packet_loss_perc(enc, clamped)
            }
        }
    }

    /// Enables or disables platform voice processing (AEC/NS/AGC).
    /// Restarts the audio engine in place if already running on iOS.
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

    /// Sets or clears an optional in-place capture processor run on `workQueue` (off CoreAudio's RT thread)
    /// before RMS metering and Opus encoding.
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
        sendRTCP: @escaping @Sendable (Data) -> Void
    ) {
        workQueue.async {
            self.redEnabled = red
            self.rtxEnabled = rtx
            self.redPayloadType = redPayloadType
            self.rtxPayloadType = rtxPayloadType
            self.rtxSSRC = rtxSSRC
            self.isQUICTransport = isQUIC
            self.sendRTCP = sendRTCP
        }
    }

    /// Transactional startup. On failure, rolls back every partially initialized resource
    /// so a subsequent `start()` can succeed cleanly.
    public func start(
        ssrc: UInt32,
        payloadType: UInt8 = AudioEngine.defaultPayloadType,
        onRTP: @escaping @Sendable (Data) -> Void
    ) throws {
        try start(ssrc: ssrc, payloadType: payloadType, captureEnabled: true, onRTP: onRTP)
    }

    public func start(
        ssrc: UInt32,
        payloadType: UInt8 = AudioEngine.defaultPayloadType,
        captureEnabled: Bool,
        onRTP: @escaping @Sendable (Data) -> Void
    ) throws {
        guard payloadType <= 127 else {
            throw PiccoloError.invalidArgument("payloadType must be <= 127")
        }
        try onWorkQueue {
            let upgrading = started && captureEnabled && !self.captureEnabled
            if started {
                if upgrading {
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

    public func enqueueInboundRTP(_ pkt: InboundRTPPacket) {
        os_unfair_lock_lock(&sessionGenLock)
        let gen = _sessionGenSnapshot
        os_unfair_lock_unlock(&sessionGenLock)
        workQueue.async {
            guard self.started, self.sessionGen == gen else { return }
            self.handleInboundRTP(pkt)
        }
    }

    public func enqueueInboundRTCP(_ data: Data) {
        os_unfair_lock_lock(&sessionGenLock)
        let gen = _sessionGenSnapshot
        os_unfair_lock_unlock(&sessionGenLock)
        workQueue.async {
            guard self.started, self.sessionGen == gen else { return }
            self.handleInboundRTCP(data)
        }
    }

    public func dropReceiver(sessionID: String) {
        guard !sessionID.isEmpty else { return }
        workQueue.async {
            let droppedKeys = Set(
                self.receivers.compactMap { key, rx in
                    rx.sessionKey == sessionID ? key : nil
                }
            )
            guard !droppedKeys.isEmpty else { return }
            for key in droppedKeys {
                self.receivers.removeValue(forKey: key)
            }
            self.receiverAlias = self.receiverAlias.filter { !droppedKeys.contains($0.value) }
            self.publishStatsSnapshot(force: true)
        }
    }

    /// Queue-safe, deadlock-free QST1 stats snapshot (safe to call from `onRTP` or any thread).
    public func qst1Snapshot() -> ([RxStats], AudioHealth) {
        os_unfair_lock_lock(&statsLock)
        let snap = cachedStats
        os_unfair_lock_unlock(&statsLock)
        return (snap.tracks, snap.health)
    }

    /// Synchronously flushes the QST1 stats snapshot on `workQueue` so final stats do not lag.
    public func flushStatsSnapshot() {
        onWorkQueue {
            self.publishStatsSnapshot(force: true)
        }
    }

    // MARK: - workQueue-confined lifecycle

    func startLocked(
        ssrc: UInt32,
        payloadType: UInt8,
        preserveClock: Bool = false,
        preserveReceivers: Bool = false,
        reconfigureSession: Bool = true,
        captureEnabled: Bool = true,
        onRTP: @escaping @Sendable (Data) -> Void
    ) throws {
        if managesAudioSession && reconfigureSession {
            try configureAudioSession(captureEnabled: captureEnabled)
        }

        self.captureEnabled = captureEnabled
        self.inputTapInstalled = false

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
            guard fmt.sampleRate > 0, fmt.channelCount > 0 else {
                throw PiccoloError.audioStartFailed("invalid input hardware format")
            }
            guard let enc = Self.makeOpusEncoder(bitrateBps: bitrateBps) else {
                throw PiccoloError.audioStartFailed("failed to create Opus encoder")
            }
            _ = qa_opus_encoder_set_dtx(enc, dtxEnabled ? 1 : 0)
            _ = qa_opus_encoder_set_packet_loss_perc(enc, lossHintPercent)
            self.encoder = enc
            inputNode = input
            hwFormat = fmt
        }

        self.sendSSRC = ssrc
        self.sendPT = payloadType
        if !preserveClock {
            self.sendSeq = 0
            self.sendTS = 0
            self.rtxSeq = 0
            self.prevTxSlots = (-1, -1, -1)
            self.prevTxCount = 0
            self.adaptiveRed.reset()
            for i in 0..<self.txRing.count {
                self.txRing[i].valid = false
            }
            self.uplinkDrops = 0
            self.maxGlitchMs = 0
            if !preserveReceivers {
                self.receivers.removeAll(keepingCapacity: true)
                self.receiverAlias.removeAll(keepingCapacity: true)
            }
        }
        self.onRTP = onRTP
        self.frameFIFO.removeAll(keepingCapacity: true)
        self.frameFIFOReadOffset = 0
        self.lastStatsPublishMs = 0
        self.captureRing.reset()
        if sourceNode == nil && !engine.isRunning {
            self.playoutRing.reset()
        }
        self.sessionGen &+= 1
        let activeGen = self.sessionGen
        os_unfair_lock_lock(&sessionGenLock)
        _sessionGenSnapshot = activeGen
        os_unfair_lock_unlock(&sessionGenLock)
        self.interrupted = false

        self.inputHWFormat = hwFormat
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
            self.hwMonoFormat = hwMono
            self.resampler = conv
            self.resampleInBuf = inBuf
            self.resampleOutBuf = outBuf
            self.resampleInput.buffer = inBuf
            self.resampleInput.fed = false
        } else {
            self.hwMonoFormat = nil
            self.resampler = nil
            self.resampleInBuf = nil
            self.resampleOutBuf = nil
            self.resampleInput.buffer = nil
            self.resampleInput.fed = false
        }

        // Attach single lock-free pull-mode source node for mixed multi-speaker playout.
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

        // 20 ms mixed playout tick driving all per-receiver jitter buffers.
        let pTimer = DispatchSource.makeTimerSource(queue: workQueue)
        pTimer.schedule(deadline: .now() + .milliseconds(20), repeating: .milliseconds(20))
        pTimer.setEventHandler { [weak self] in
            guard let self, self.started, self.sessionGen == activeGen else { return }
            self.mixAndQueuePlayoutFrame()
        }
        pTimer.resume()
        self.playoutTimer = pTimer

        if let input = inputNode, let hwFormat {
            // Coalescing wakeup from real-time tap -> workQueue (zero tap allocations or async closures).
            let sig = DispatchSource.makeUserDataAddSource(queue: workQueue)
            sig.setEventHandler { [weak self] in
                guard let self, self.started, self.sessionGen == activeGen else { return }
                self.drainCaptureRing()
            }
            sig.resume()
            self.captureSignal = sig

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
            self.inputTapInstalled = true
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
        let stoppedGen = sessionGen
        os_unfair_lock_lock(&sessionGenLock)
        _sessionGenSnapshot = stoppedGen
        os_unfair_lock_unlock(&sessionGenLock)
        let wasStarted = started
        let hadTap = inputTapInstalled
        started = false
        inputTapInstalled = false
        interrupted = false
        pendingConfigChange = false

        removeSessionObservers()
        if hadTap {
            engine.inputNode.removeTap(onBus: 0)
        }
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
        hwMonoFormat = nil
        resampleInBuf = nil
        resampleOutBuf = nil
        resampleInput.buffer = nil
        resampleInput.fed = false
        if let e = encoder {
            qa_opus_encoder_destroy(e)
            encoder = nil
        }
        if !preserveReceivers {
            receivers.removeAll(keepingCapacity: true)
            receiverAlias.removeAll(keepingCapacity: true)
            prevTxSlots = (-1, -1, -1)
            prevTxCount = 0
            adaptiveRed.reset()
            for i in 0..<txRing.count {
                txRing[i].valid = false
            }
        }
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
            #if compiler(>=6.2)
            let opts: AVAudioSession.CategoryOptions = [.allowBluetoothHFP, .allowBluetoothA2DP]
            #else
            let opts: AVAudioSession.CategoryOptions = [.allowBluetooth, .allowBluetoothA2DP]
            #endif
            try session.setCategory(
                .playAndRecord,
                mode: .voiceChat,
                options: opts
            )
            if preferredRoute == .speaker {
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
        let routeObs = nc.addObserver(
            forName: AVAudioSession.routeChangeNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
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
            if engine.isRunning {
                engine.stop()
            }
            if !engine.isRunning {
                playoutRing.reset()
            }
            for rx in receivers.values {
                rx.resetForRebuffer()
            }
            publishStatsSnapshot(force: true)
            return
        }
        if engine.isRunning {
            engine.stop()
        }
        if !engine.isRunning {
            playoutRing.reset()
        }
        for rx in receivers.values {
            rx.resetForRebuffer()
        }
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
        while started, sessionGen == activeGen, (frameFIFO.count - frameFIFOReadOffset) >= Self.frameSamples {
            let offset = frameFIFOReadOffset
            frameFIFO.withUnsafeBufferPointer { src in
                encodeScratch.withUnsafeMutableBufferPointer { dst in
                    dst.baseAddress!.update(from: src.baseAddress! + offset, count: Self.frameSamples)
                }
            }
            // Advance offset before encoding/invoking onRTP so reentrant stop()/start() cannot corrupt frameFIFO.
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

    private func resampleAndAppend(samples: Int, hwSampleRate: Double, resampler: AVAudioConverter) {
        _ = hwSampleRate
        guard let inBuf = resampleInBuf,
              let outBuf = resampleOutBuf,
              samples <= Int(inBuf.frameCapacity),
              let inPtr = inBuf.floatChannelData?[0] else {
            uplinkDrops &+= 1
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
            uplinkDrops &+= 1
        }
    }

    func encodeFrame() {
        // Always advance the RTP media clock continuously even during mute or encode failures.
        let seq = sendSeq
        let ts = sendTS
        sendTS &+= UInt32(Self.frameSamples)

        guard !muted, let enc = encoder, let cb = onRTP else {
            prevTxSlots = (-1, -1, -1)
            prevTxCount = 0
            updateLevels(tx: 0)
            return
        }

        if let proc = captureProcessor {
            encodeScratch.withUnsafeMutableBufferPointer { proc($0) }
        }

        let txRMS = encodeScratch.withUnsafeBufferPointer { Self.computeRMS($0) }
        updateLevels(tx: txRMS)

        let slot = Int(seq) & (Self.rtxHistorySize - 1)
        let slotDst = txSlotPtr(slot)
        let encodedLen = Int(encodeScratch.withUnsafeBufferPointer { pcmPtr in
            qa_opus_encode_float(
                enc,
                pcmPtr.baseAddress,
                Int32(Self.frameSamples),
                slotDst,
                Int32(Self.maxOpusFrameBytes)
            )
        })
        guard encodedLen > 0, encodedLen <= Self.maxOpusFrameBytes else {
            txRing[slot].valid = false
            uplinkDrops &+= 1
            return
        }

        sendSeq &+= 1
        txRing[slot] = TxPacket(seq: seq, ts: ts, length: encodedLen, valid: true)

        let nowMs = Self.monotonicNowMs()
        let targetDepth = Int(adaptiveRed.depth(nowMs: nowMs))
        var n = 0
        if redEnabled && redPayloadType <= 127 && isQUICTransport() && targetDepth > 0 && prevTxCount > 0 {
            let maxBack = min(targetDepth, min(prevTxCount, 3))
            var prevTriple: (REDSpan, REDSpan, REDSpan) = ((0, nil, 0), (0, nil, 0), (0, nil, 0))
            var revSlots: (Int, Int, Int) = (-1, -1, -1)
            var revCount = 0
            var expectedSeq = seq &- 1
            for step in 0..<maxBack {
                let idx = prevTxCount - 1 - step
                let slotIdx = idx == 0 ? prevTxSlots.0 : (idx == 1 ? prevTxSlots.1 : prevTxSlots.2)
                if slotIdx >= 0 && txRing[slotIdx].valid && txRing[slotIdx].seq == expectedSeq {
                    if revCount == 0 { revSlots.0 = slotIdx }
                    else if revCount == 1 { revSlots.1 = slotIdx }
                    else { revSlots.2 = slotIdx }
                    revCount += 1
                    expectedSeq &-= 1
                } else {
                    break
                }
            }
            if revCount > 0 {
                for i in 0..<revCount {
                    let revIdx = revCount - 1 - i
                    let slotIdx = revIdx == 0 ? revSlots.0 : (revIdx == 1 ? revSlots.1 : revSlots.2)
                    let p = txRing[slotIdx]
                    let span: REDSpan = (ts: p.ts, ptr: UnsafePointer(txSlotPtr(slotIdx)), len: p.length)
                    if i == 0 { prevTriple.0 = span }
                    else if i == 1 { prevTriple.1 = span }
                    else { prevTriple.2 = span }
                }
                let maxBytes = maxDatagramSizeProvider.map { min($0(), rtpOutScratch.count) }
                n = withUnsafePointer(to: &prevTriple) { tuplePtr in
                    tuplePtr.withMemoryRebound(to: REDSpan.self, capacity: 3) { spanBase in
                        Self.packREDMultiSpans(
                            redPT: redPayloadType,
                            primaryPT: sendPT,
                            marker: false,
                            seq: seq,
                            ts: ts,
                            ssrc: sendSSRC,
                            prev: UnsafeBufferPointer(start: spanBase, count: revCount),
                            currPtr: UnsafePointer(slotDst),
                            currLen: encodedLen,
                            into: &rtpOutScratch,
                            maxBytes: maxBytes
                        )
                    }
                }
            }
        }
        if n == 0 {
            n = rtpOutScratch.withUnsafeMutableBufferPointer { dst in
                qa_signal_pack_rtp(
                    sendPT, false, seq, ts, sendSSRC, slotDst, encodedLen, dst.baseAddress, dst.count
                )
            }
        }
        let lastIdx = prevTxCount - 1
        let isContig: Bool
        if prevTxCount > 0 {
            let lastSlot = lastIdx == 0 ? prevTxSlots.0 : (lastIdx == 1 ? prevTxSlots.1 : prevTxSlots.2)
            isContig = lastSlot >= 0 && txRing[lastSlot].valid && seq == txRing[lastSlot].seq &+ 1
        } else {
            isContig = false
        }
        if !isContig {
            prevTxSlots = (slot, -1, -1)
            prevTxCount = 1
        } else if prevTxCount == 1 {
            prevTxSlots = (prevTxSlots.0, slot, -1)
            prevTxCount = 2
        } else if prevTxCount == 2 {
            prevTxSlots = (prevTxSlots.0, prevTxSlots.1, slot)
            prevTxCount = 3
        } else {
            prevTxSlots = (prevTxSlots.1, prevTxSlots.2, slot)
        }

        guard n > 0 else {
            uplinkDrops &+= 1
            adaptiveRed.onUplinkDrop(nowMs: nowMs)
            return
        }
        cb(Data(rtpOutScratch.prefix(n)))
    }

    static func packREDMultiSpans(
        redPT: UInt8,
        primaryPT: UInt8,
        marker: Bool,
        seq: UInt16,
        ts: UInt32,
        ssrc: UInt32,
        prev: UnsafeBufferPointer<REDSpan>,
        currPtr: UnsafePointer<UInt8>,
        currLen: Int,
        into out: inout [UInt8],
        maxBytes: Int? = nil
    ) -> Int {
        let limit = min(out.count, maxBytes ?? out.count)
        guard redPT <= 127, primaryPT <= 127, currLen > 0, limit >= 12 else { return 0 }
        var start = max(0, prev.count - maxREDRedundantBlocks)
        for i in start..<prev.count {
            let offset = ts &- prev[i].ts
            if prev[i].len == 0 || prev[i].ptr == nil || prev[i].len > maxREDPrevBytes || offset >= maxREDTimestampOffset {
                start = i + 1
            }
        }
        var total = 0
        while true {
            let chosenCount = prev.count - start
            guard chosenCount > 0 else { return 0 }
            let hdrLen = 4 * chosenCount + 1
            var dataLen = 0
            for i in start..<prev.count {
                dataLen += prev[i].len
            }
            let needed = 12 + hdrLen + dataLen + currLen
            if needed <= limit {
                total = needed
                break
            }
            start += 1
        }
        out.withUnsafeMutableBufferPointer { dst in
            guard let base = dst.baseAddress else { return }
            base[0] = 0x80
            base[1] = (marker ? 0x80 : 0) | redPT
            base[2] = UInt8(truncatingIfNeeded: seq >> 8)
            base[3] = UInt8(truncatingIfNeeded: seq)
            base[4] = UInt8(truncatingIfNeeded: ts >> 24)
            base[5] = UInt8(truncatingIfNeeded: ts >> 16)
            base[6] = UInt8(truncatingIfNeeded: ts >> 8)
            base[7] = UInt8(truncatingIfNeeded: ts)
            base[8] = UInt8(truncatingIfNeeded: ssrc >> 24)
            base[9] = UInt8(truncatingIfNeeded: ssrc >> 16)
            base[10] = UInt8(truncatingIfNeeded: ssrc >> 8)
            base[11] = UInt8(truncatingIfNeeded: ssrc)
            var pos = 12
            for i in start..<prev.count {
                let blk = prev[i]
                let offset = ts &- blk.ts
                let len = blk.len
                base[pos] = 0x80 | primaryPT
                base[pos + 1] = UInt8(truncatingIfNeeded: offset >> 6)
                base[pos + 2] = UInt8(truncatingIfNeeded: ((offset & 0x3F) << 2) | UInt32((len >> 8) & 0x03))
                base[pos + 3] = UInt8(truncatingIfNeeded: len & 0xFF)
                pos += 4
            }
            base[pos] = primaryPT
            pos += 1
            for i in start..<prev.count {
                let blk = prev[i]
                if let blkPtr = blk.ptr, blk.len > 0 {
                    (base + pos).update(from: blkPtr, count: blk.len)
                    pos += blk.len
                }
            }
            (base + pos).update(from: currPtr, count: currLen)
        }
        return total
    }

    static func packREDMulti(
        redPT: UInt8,
        primaryPT: UInt8,
        marker: Bool,
        seq: UInt16,
        ts: UInt32,
        ssrc: UInt32,
        prev: [(ts: UInt32, payload: [UInt8])],
        curr: [UInt8],
        into out: inout [UInt8],
        maxBytes: Int? = nil
    ) -> Int {
        guard !curr.isEmpty else { return 0 }
        var spans: [REDSpan] = []
        spans.reserveCapacity(prev.count)
        func withPinned(_ idx: Int, body: () -> Int) -> Int {
            if idx == prev.count {
                return body()
            }
            return prev[idx].payload.withUnsafeBufferPointer { buf in
                spans.append((ts: prev[idx].ts, ptr: buf.baseAddress, len: buf.count))
                return withPinned(idx + 1, body: body)
            }
        }
        return curr.withUnsafeBufferPointer { currBuf in
            guard let currBase = currBuf.baseAddress else { return 0 }
            return withPinned(0) {
                spans.withUnsafeBufferPointer { spanBuf in
                    packREDMultiSpans(
                        redPT: redPT,
                        primaryPT: primaryPT,
                        marker: marker,
                        seq: seq,
                        ts: ts,
                        ssrc: ssrc,
                        prev: spanBuf,
                        currPtr: currBase,
                        currLen: currBuf.count,
                        into: &out,
                        maxBytes: maxBytes
                    )
                }
            }
        }
    }

    static func parseREDSpans(bytes: UnsafeBufferPointer<UInt8>, pOff: Int, pLen: Int) -> ParsedRED? {
        guard pLen > 0, pOff + pLen <= bytes.count else { return nil }
        let end = pOff + pLen
        var hdrOffsets: (UInt16, UInt16, UInt16) = (0, 0, 0)
        var hdrLens: (Int, Int, Int) = (0, 0, 0)
        var hdrCount = 0
        var hdrPos = pOff
        while true {
            guard hdrPos < end else { return nil }
            let b0 = bytes[hdrPos]
            if (b0 & 0x80) == 0 {
                hdrPos += 1
                break
            }
            guard hdrCount < maxREDRedundantBlocks, hdrPos + 4 <= end else { return nil }
            let b1 = bytes[hdrPos + 1]
            let b2 = bytes[hdrPos + 2]
            let b3 = bytes[hdrPos + 3]
            let tsOffset = (UInt16(b1) << 6) | (UInt16(b2) >> 2)
            let blockLen = ((Int(b2) & 0x03) << 8) | Int(b3)
            guard blockLen > 0 else { return nil }
            switch hdrCount {
            case 0: hdrOffsets.0 = tsOffset; hdrLens.0 = blockLen
            case 1: hdrOffsets.1 = tsOffset; hdrLens.1 = blockLen
            default: hdrOffsets.2 = tsOffset; hdrLens.2 = blockLen
            }
            hdrCount += 1
            hdrPos += 4
        }
        var dataPos = hdrPos
        var parsed = ParsedRED()
        parsed.redundantCount = hdrCount
        for i in 0..<hdrCount {
            let tsOffset: UInt16
            let blockLen: Int
            switch i {
            case 0: tsOffset = hdrOffsets.0; blockLen = hdrLens.0
            case 1: tsOffset = hdrOffsets.1; blockLen = hdrLens.1
            default: tsOffset = hdrOffsets.2; blockLen = hdrLens.2
            }
            guard dataPos + blockLen <= end else { return nil }
            parsed.setRedundant(i, REDSpanBlock(
                back: Int64(hdrCount - i),
                tsOffset: tsOffset,
                offset: dataPos,
                length: blockLen
            ))
            dataPos += blockLen
        }
        guard dataPos < end else { return nil }
        parsed.primaryOffset = dataPos
        parsed.primaryLength = end - dataPos
        return parsed
    }

    static func unpackREDBlocks(_ data: Data) -> (redundant: [(back: Int64, tsOffset: UInt16, payload: [UInt8])], primary: [UInt8])? {
        guard data.count > 12, data.count <= maxREDDatagramBytes else { return nil }
        return data.withUnsafeBytes { raw -> (redundant: [(back: Int64, tsOffset: UInt16, payload: [UInt8])], primary: [UInt8])? in
            let bytes = raw.bindMemory(to: UInt8.self)
            guard let base = bytes.baseAddress else { return nil }
            var pt: UInt8 = 0
            var marker = false
            var seq: UInt16 = 0
            var ts: UInt32 = 0
            var ssrc: UInt32 = 0
            var pOff = 0
            var pLen = 0
            guard qa_signal_parse_rtp(base, bytes.count, &pt, &marker, &seq, &ts, &ssrc, &pOff, &pLen),
                  let parsed = parseREDSpans(bytes: bytes, pOff: pOff, pLen: pLen) else {
                return nil
            }
            var redundant: [(back: Int64, tsOffset: UInt16, payload: [UInt8])] = []
            redundant.reserveCapacity(parsed.redundantCount)
            for i in 0..<parsed.redundantCount {
                let blk = parsed.redundant(at: i)
                redundant.append((
                    back: blk.back,
                    tsOffset: blk.tsOffset,
                    payload: Array(UnsafeBufferPointer(start: base.advanced(by: blk.offset), count: blk.length))
                ))
            }
            let primary = Array(UnsafeBufferPointer(
                start: base.advanced(by: parsed.primaryOffset),
                count: parsed.primaryLength
            ))
            return (redundant: redundant, primary: primary)
        }
    }

    static func monotonicNowMs() -> UInt64 {
        UInt64(DispatchTime.now().uptimeNanoseconds / 1_000_000)
    }

    // MARK: - Adaptive RED Depth Controller

    /// Zero-allocation adaptive RFC 2198 RED depth controller (0, 1, or 2 prior frames).
    struct AdaptiveRed {
    static let maxDepth: UInt8 = 3
    static let burstWindowMs: UInt64 = 1_000
    static let holdMs: UInt64 = 6_000
    static let medLossFrac: UInt8 = 13
    static let highLossFrac: UInt8 = 26

    private var currentDepth: UInt8 = 0
    private var hasLoss: Bool = false
    private var nacksInWindow: UInt8 = 0
    private var windowStartMs: UInt64 = 0
    private var lastLossMs: UInt64 = 0
    private var lastStepDownMs: UInt64 = 0

    mutating func onNack(lostCount: Int, nowMs: UInt64) {
        guard lostCount > 0 else { return }
        if nacksInWindow == 0 || (nowMs >= windowStartMs ? nowMs - windowStartMs : 0) > Self.burstWindowMs {
            windowStartMs = nowMs
            nacksInWindow = 1
        } else {
            nacksInWindow = nacksInWindow &+ (nacksInWindow < 255 ? 1 : 0)
        }
        let target: UInt8 = (lostCount >= 3 || nacksInWindow >= 4) ? Self.maxDepth : ((lostCount >= 2 || nacksInWindow >= 2) ? 2 : 1)
        if target > currentDepth {
            currentDepth = min(target, Self.maxDepth)
        }
        hasLoss = true
        lastLossMs = nowMs
        lastStepDownMs = nowMs
    }

        mutating func onReceiverReport(fractionLost: UInt8, nowMs: UInt64) {
            guard fractionLost > 0 else { return }
            let target: UInt8 = fractionLost >= Self.highLossFrac ? Self.maxDepth : (fractionLost >= Self.medLossFrac ? 2 : 1)
            if target > currentDepth {
                currentDepth = min(target, Self.maxDepth)
            }
            hasLoss = true
            lastLossMs = nowMs
            lastStepDownMs = nowMs
        }

        mutating func onUplinkDrop(nowMs: UInt64) {
            onNack(lostCount: 1, nowMs: nowMs)
        }

        mutating func depth(nowMs: UInt64) -> UInt8 {
            if currentDepth > 0 && hasLoss {
                let sinceLoss = nowMs >= lastLossMs ? nowMs - lastLossMs : 0
                let sinceStep = nowMs >= lastStepDownMs ? nowMs - lastStepDownMs : 0
                if sinceLoss >= Self.holdMs && sinceStep >= Self.holdMs {
                    let steps = min(sinceStep / Self.holdMs, UInt64(currentDepth))
                    currentDepth -= UInt8(steps)
                    lastStepDownMs &+= steps &* Self.holdMs
                }
            }
            return currentDepth
        }

        mutating func reset() {
            self = AdaptiveRed()
        }
    }

    // MARK: - RTCP RR Loss Adaptation, Generic NACK & RFC 4588 RTX

    var currentLossHintPercent: Int32 { lossHintPercent }

    func handleInboundRTCP(_ data: Data, nowMs: UInt64 = AudioEngine.monotonicNowMs()) {
        guard sendSSRC != 0 else { return }
        let isValid = data.withUnsafeBytes { raw -> Bool in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return false }
            return qa_signal_validate_rtcp(base, raw.count)
        }
        guard isValid else { return }

        data.withUnsafeBytes { raw in
            let bytes = raw.bindMemory(to: UInt8.self)
            // Validate RFC 3550 padding across the compound packet before mutating state.
            var checkOff = 0
            while checkOff + 4 <= bytes.count {
                let first = bytes[checkOff]
                guard (first >> 6) == 2 else { return }
                let words = (Int(bytes[checkOff + 2]) << 8) | Int(bytes[checkOff + 3])
                let subLen = (words + 1) * 4
                guard checkOff + subLen <= bytes.count else { return }
                let isPadded = (first & 0x20) != 0
                if isPadded {
                    guard checkOff + subLen == bytes.count, subLen >= 5 else { return }
                    let pad = Int(bytes[checkOff + subLen - 1])
                    guard pad >= 1 && pad <= subLen - 4 else { return }
                }
                checkOff += subLen
            }
            guard checkOff == bytes.count else { return }

            var off = 0
            while off + 4 <= bytes.count {
                let first = bytes[off]
                let isPadded = (first & 0x20) != 0
                let fmt = first & 0x1F
                let pt = bytes[off + 1]
                let words = (Int(bytes[off + 2]) << 8) | Int(bytes[off + 3])
                let subLen = (words + 1) * 4
                let pad = isPadded ? Int(bytes[off + subLen - 1]) : 0
                let effectiveEnd = off + subLen - pad

                // Adapt Opus in-band FEC (LBRR) from RTCP RR/SR fraction_lost even when RTX is off.
                if (pt == 201 || pt == 200), fmt > 0 {
                    let rbStart = off + (pt == 200 ? 28 : 8)
                    let rbCount = Int(fmt)
                    for i in 0..<rbCount {
                        let rb = rbStart + i * 24
                        guard rb + 24 <= effectiveEnd else { break }
                        let ssrc = (UInt32(bytes[rb]) << 24)
                            | (UInt32(bytes[rb + 1]) << 16)
                            | (UInt32(bytes[rb + 2]) << 8)
                            | UInt32(bytes[rb + 3])
                        if ssrc == sendSSRC {
                            let frac = bytes[rb + 4]
                            adaptiveRed.onReceiverReport(fractionLost: frac, nowMs: nowMs)
                            let pct = (Int32(frac) * 100 + 128) / 256
                            let num = lossHintPercent * 3 + pct
                            let smoothed = max(
                                Self.defaultLossHintPercent,
                                min(Self.maxLossHintPercent, pct >= lossHintPercent ? (num + 2) / 4 : num / 4)
                            )
                            if smoothed != lossHintPercent {
                                lossHintPercent = smoothed
                                if let enc = encoder {
                                    _ = qa_opus_encoder_set_packet_loss_perc(enc, smoothed)
                                }
                            }
                        }
                    }
                }

                // RFC 4585 Generic NACK: PT=205 (RTPFB), FMT=1.
                if pt == 205 && fmt == 1 && effectiveEnd >= off + 12 {
                    let mediaSSRC = (UInt32(bytes[off + 8]) << 24)
                        | (UInt32(bytes[off + 9]) << 16)
                        | (UInt32(bytes[off + 10]) << 8)
                        | UInt32(bytes[off + 11])
                    if mediaSSRC == sendSSRC {
                        var nackCount = 0
                        var pos = off + 12
                        while pos + 4 <= effectiveEnd {
                            let pid = (UInt16(bytes[pos]) << 8) | UInt16(bytes[pos + 1])
                            let blp = (UInt16(bytes[pos + 2]) << 8) | UInt16(bytes[pos + 3])
                            nackCount += 1 + blp.nonzeroBitCount
                            if rtxEnabled, rtxSSRC != 0, let cb = onRTP {
                                sendRTX(seq: pid, cb: cb)
                                if blp != 0 {
                                    for i in 0..<16 {
                                        if (blp & (1 << UInt16(i))) != 0 {
                                            sendRTX(seq: pid &+ UInt16(i + 1), cb: cb)
                                        }
                                    }
                                }
                            }
                            pos += 4
                        }
                        if nackCount > 0 {
                            adaptiveRed.onNack(lostCount: nackCount, nowMs: nowMs)
                        }
                    }
                }
                off += subLen
            }
        }
    }

    private func sendRTX(seq: UInt16, cb: @Sendable (Data) -> Void) {
        let slot = Int(seq) & (Self.rtxHistorySize - 1)
        let entry = txRing[slot]
        guard entry.valid, entry.seq == seq, entry.length > 0 else { return }
        let rtxPayloadLen = Self.rtxHeaderBytes + entry.length
        guard 12 + rtxPayloadLen <= rtxOutScratch.count else { return }

        let outSeq = rtxSeq
        rtxSeq &+= 1
        let srcPtr = txSlotPtr(slot)
        let n = rtxOutScratch.withUnsafeMutableBufferPointer { dst -> Int in
            guard let base = dst.baseAddress else { return 0 }
            base[0] = 0x80
            base[1] = rtxPayloadType & 0x7F
            base[2] = UInt8(truncatingIfNeeded: outSeq >> 8)
            base[3] = UInt8(truncatingIfNeeded: outSeq)
            base[4] = UInt8(truncatingIfNeeded: entry.ts >> 24)
            base[5] = UInt8(truncatingIfNeeded: entry.ts >> 16)
            base[6] = UInt8(truncatingIfNeeded: entry.ts >> 8)
            base[7] = UInt8(truncatingIfNeeded: entry.ts)
            base[8] = UInt8(truncatingIfNeeded: rtxSSRC >> 24)
            base[9] = UInt8(truncatingIfNeeded: rtxSSRC >> 16)
            base[10] = UInt8(truncatingIfNeeded: rtxSSRC >> 8)
            base[11] = UInt8(truncatingIfNeeded: rtxSSRC)
            base[12] = UInt8(truncatingIfNeeded: seq >> 8)
            base[13] = UInt8(truncatingIfNeeded: seq)
            (base + 14).update(from: srcPtr, count: entry.length)
            return 12 + rtxPayloadLen
        }
        guard n > 0 else { return }
        cb(Data(rtxOutScratch.prefix(n)))
    }

    static func buildCompoundGenericNACK(
        senderSSRC: UInt32,
        mediaSSRC: UInt32,
        missingSeqs: Set<Int64>
    ) -> Data? {
        guard !missingSeqs.isEmpty else { return nil }
        let sorted = missingSeqs.sorted()
        var fci: [(pid: UInt16, blp: UInt16)] = []
        var idx = 0
        while idx < sorted.count {
            let base = sorted[idx]
            var blp: UInt16 = 0
            idx += 1
            while idx < sorted.count {
                let delta = sorted[idx] - base
                if delta >= 1 && delta <= 16 {
                    blp |= 1 << UInt16(delta - 1)
                    idx += 1
                } else {
                    break
                }
            }
            fci.append((pid: UInt16(truncatingIfNeeded: base), blp: blp))
        }
        guard !fci.isEmpty else { return nil }

        let nackWords = 2 + fci.count
        var out = Data()
        out.reserveCapacity(8 + 4 + nackWords * 4)

        // Empty Receiver Report (V=2, P=0, RC=0, PT=201, length=1 -> 8 bytes).
        out.append(contentsOf: [0x80, 201, 0x00, 0x01])
        out.append(UInt8(truncatingIfNeeded: senderSSRC >> 24))
        out.append(UInt8(truncatingIfNeeded: senderSSRC >> 16))
        out.append(UInt8(truncatingIfNeeded: senderSSRC >> 8))
        out.append(UInt8(truncatingIfNeeded: senderSSRC))

        // Generic NACK (V=2, P=0, FMT=1, PT=205, length=2+fci.count).
        out.append(contentsOf: [
            0x81,
            205,
            UInt8(truncatingIfNeeded: nackWords >> 8),
            UInt8(truncatingIfNeeded: nackWords),
        ])
        out.append(UInt8(truncatingIfNeeded: senderSSRC >> 24))
        out.append(UInt8(truncatingIfNeeded: senderSSRC >> 16))
        out.append(UInt8(truncatingIfNeeded: senderSSRC >> 8))
        out.append(UInt8(truncatingIfNeeded: senderSSRC))
        out.append(UInt8(truncatingIfNeeded: mediaSSRC >> 24))
        out.append(UInt8(truncatingIfNeeded: mediaSSRC >> 16))
        out.append(UInt8(truncatingIfNeeded: mediaSSRC >> 8))
        out.append(UInt8(truncatingIfNeeded: mediaSSRC))
        for entry in fci {
            out.append(UInt8(truncatingIfNeeded: entry.pid >> 8))
            out.append(UInt8(truncatingIfNeeded: entry.pid))
            out.append(UInt8(truncatingIfNeeded: entry.blp >> 8))
            out.append(UInt8(truncatingIfNeeded: entry.blp))
        }
        return out
    }

    // MARK: - Inbound Routing, Per-Receiver Jitter & Mixing

    private func replaceReceiver(
        key: UInt32,
        pkt: InboundRTPPacket,
        ssrc: UInt32,
        pubSID: String
    ) -> ReceiverState? {
        if receivers[key] != nil {
            receiverAlias = receiverAlias.filter { $0.value != key }
        } else if receivers.count >= Self.maxReceivers,
                  let oldestKey = receivers.min(by: { $0.value.lastActiveMs < $1.value.lastActiveMs })?.key {
            receivers.removeValue(forKey: oldestKey)
            receiverAlias = receiverAlias.filter { $0.value != oldestKey }
        }
        guard let replacement = ReceiverState(
            receiverID: key,
            participantID: pkt.participantID,
            ssrc: ssrc,
            trackID: pkt.trackID,
            sourceEpoch: allocSourceEpoch(),
            generation: pkt.generation
        ) else {
            return nil
        }
        replacement.sessionKey = pubSID
        receivers[key] = replacement
        return replacement
    }

    func handleInboundRTP(_ pkt: InboundRTPPacket) {
        guard !interrupted else { return }
        guard pkt.codec == .opus || pkt.codec == .unspecified else { return }
        guard pkt.receiverID != 0 || pkt.trackID != 0 else { return }

        let incomingKey = pkt.receiverID != 0 ? pkt.receiverID : pkt.ssrc
        let nowMs = nowMsProvider()
        let pubSID = pkt.publisherSessionID
        var key = receiverAlias[incomingKey] ?? incomingKey
        let wasAliased = key != incomingKey

        pkt.data.withUnsafeBytes { raw in
            let bytes = raw.bindMemory(to: UInt8.self)
            guard let base = bytes.baseAddress else { return }
            var pt: UInt8 = 0
            var marker = false
            var seq: UInt16 = 0
            var ts: UInt32 = 0
            var ssrc: UInt32 = 0
            var pOff = 0
            var pLen = 0
            guard qa_signal_parse_rtp(base, bytes.count, &pt, &marker, &seq, &ts, &ssrc, &pOff, &pLen),
                  pLen > 0, pOff + pLen <= bytes.count else {
                return
            }

            // RFC 4588 RTX handling is always active (even when listener-only or rtx == false).
            if pkt.isRTX {
                guard pLen >= Self.rtxHeaderBytes else { return }
                if receivers[key] == nil, !pubSID.isEmpty,
                   let match = receivers.first(where: { $0.value.sessionKey == pubSID && $0.value.trackID == pkt.trackID }) {
                    key = match.key
                }
                guard let existing = receivers[key] else { return }
                if !pubSID.isEmpty && !existing.sessionKey.isEmpty && existing.sessionKey != pubSID {
                    return
                }
                if existing.trackID != 0 && pkt.trackID != 0 && existing.trackID != pkt.trackID {
                    return
                }
                let osn = (UInt16(bytes[pOff]) << 8) | UInt16(bytes[pOff + 1])
                let origOffset = pOff + Self.rtxHeaderBytes
                let origLen = pLen - Self.rtxHeaderBytes
                guard origLen > 0 else { return }
                let origExtSeq = existing.extendSeq(osn)
                existing.insert(
                    extSeq: origExtSeq,
                    ts: ts,
                    payload: base.advanced(by: origOffset),
                    length: origLen,
                    isRecovered: true,
                    nowMs: nowMs
                )
                existing.missingSeqs.remove(origExtSeq)
                existing.nackState.removeValue(forKey: origExtSeq)
                return
            }

            // Validate RED blocks BEFORE advancing receiver sequence state or inserting NACK gaps.
            var parsedRED: ParsedRED?
            if pkt.isRED {
                guard bytes.count > 12, bytes.count <= Self.maxREDDatagramBytes,
                      let unpacked = Self.parseREDSpans(bytes: bytes, pOff: pOff, pLen: pLen) else {
                    return
                }
                parsedRED = unpacked
            }

            // Preserve decoder & jitter state across hitless handover when the same
            // logical track (publisherSessionID, trackID) arrives on a new SSRC/receiverID.
            if receivers[key] == nil, !pubSID.isEmpty,
               let match = receivers.first(where: { $0.value.sessionKey == pubSID && $0.value.trackID == pkt.trackID }) {
                key = match.key
                receiverAlias[incomingKey] = key
            }
            let rx: ReceiverState
            if let existing = receivers[key] {
                let sameLogical = !pubSID.isEmpty && existing.sessionKey == pubSID && existing.trackID == pkt.trackID
                if sameLogical {
                    if pkt.generation == 0 || pkt.generation >= existing.lastGeneration {
                        existing.participantID = pkt.participantID
                        existing.ssrc = ssrc
                        existing.lastGeneration = pkt.generation
                    }
                    rx = existing
                } else if wasAliased {
                    // Stale alias collided with a different logical track: drop only the
                    // alias and leave the original speaker's live decoder untouched.
                    receiverAlias.removeValue(forKey: incomingKey)
                    key = incomingKey
                    guard let replacement = replaceReceiver(key: key, pkt: pkt, ssrc: ssrc, pubSID: pubSID) else { return }
                    rx = replacement
                } else if existing.trackID != pkt.trackID
                    || existing.lastGeneration != pkt.generation
                    || existing.participantID != pkt.participantID
                    || existing.ssrc != ssrc
                {
                    // Reassigned receiver: reset decoder & jitter state cleanly and drop stale aliases.
                    guard let replacement = replaceReceiver(key: key, pkt: pkt, ssrc: ssrc, pubSID: pubSID) else { return }
                    rx = replacement
                } else {
                    if existing.sessionKey.isEmpty && !pubSID.isEmpty {
                        existing.sessionKey = pubSID
                    }
                    rx = existing
                }
            } else {
                guard let created = replaceReceiver(key: key, pkt: pkt, ssrc: ssrc, pubSID: pubSID) else { return }
                rx = created
            }

            let extSeq = rx.extendSeq(seq)
            if let prev = rx.maxExtSeq {
                if extSeq > prev {
                    let gap = extSeq - prev
                    if gap > 1 && gap <= Self.nackMaxGapFrames {
                        for missing in (prev + 1)..<extSeq {
                            rx.missingSeqs.insert(missing)
                        }
                    } else if gap > Self.nackMaxGapFrames {
                        rx.missingSeqs.removeAll(keepingCapacity: true)
                        rx.nackState.removeAll(keepingCapacity: true)
                    }
                    rx.maxExtSeq = extSeq
                } else {
                    rx.missingSeqs.remove(extSeq)
                    rx.nackState.removeValue(forKey: extSeq)
                }
            } else {
                rx.maxExtSeq = extSeq
            }

            if let unpacked = parsedRED {
                for i in 0..<unpacked.redundantCount {
                    let blk = unpacked.redundant(at: i)
                    let redExtSeq = extSeq - blk.back
                    let redTS = ts &- UInt32(blk.tsOffset)
                    rx.insert(
                        extSeq: redExtSeq,
                        ts: redTS,
                        payload: base.advanced(by: blk.offset),
                        length: blk.length,
                        isRecovered: true,
                        nowMs: nowMs
                    )
                    rx.missingSeqs.remove(redExtSeq)
                    rx.nackState.removeValue(forKey: redExtSeq)
                }
                rx.insert(
                    extSeq: extSeq,
                    ts: ts,
                    payload: base.advanced(by: unpacked.primaryOffset),
                    length: unpacked.primaryLength,
                    isRecovered: false,
                    nowMs: nowMs
                )
            } else {
                rx.insert(
                    extSeq: extSeq,
                    ts: ts,
                    payload: base.advanced(by: pOff),
                    length: pLen,
                    isRecovered: false,
                    nowMs: nowMs
                )
            }

            if !rx.missingSeqs.isEmpty {
                var minKeep = Int64.min
                if let maxSeq = rx.maxExtSeq {
                    minKeep = max(minKeep, maxSeq - Self.nackMaxGapFrames)
                }
                if let played = rx.lastPlayedExtSeq {
                    minKeep = max(minKeep, played)
                }
                if minKeep != Int64.min {
                    rx.pruneNackScratch.removeAll(keepingCapacity: true)
                    for s in rx.missingSeqs where s <= minKeep {
                        rx.pruneNackScratch.append(s)
                    }
                    for s in rx.pruneNackScratch {
                        rx.missingSeqs.remove(s)
                        rx.nackState.removeValue(forKey: s)
                    }
                }
                if !rx.nackState.isEmpty && rx.nackState.count != rx.missingSeqs.count {
                    rx.pruneNackScratch.removeAll(keepingCapacity: true)
                    for k in rx.nackState.keys where !rx.missingSeqs.contains(k) {
                        rx.pruneNackScratch.append(k)
                    }
                    for k in rx.pruneNackScratch {
                        rx.nackState.removeValue(forKey: k)
                    }
                }
                if !rx.missingSeqs.isEmpty,
                   isQUICTransport(),
                   let emitRTCP = sendRTCP,
                   rx.ssrc != 0,
                   (rx.lastNackMs == 0 || (nowMs &- rx.lastNackMs) >= Self.nackMinIntervalMs)
                {
                    let eligible = rx.missingSeqs.sorted().filter { seq in
                        guard let entry = rx.nackState[seq] else { return true }
                        return entry.attempts < Self.nackMaxRetries
                            && (nowMs &- entry.lastSentMs) >= Self.nackRetryIntervalMs
                    }
                    if !eligible.isEmpty {
                        let batch = Set(eligible.prefix(Self.nackMaxBatch))
                        if let nack = Self.buildCompoundGenericNACK(
                            senderSSRC: sendSSRC,
                            mediaSSRC: rx.ssrc,
                            missingSeqs: batch
                        ) {
                            for seq in batch {
                                var entry = rx.nackState[seq] ?? ReceiverState.NackEntry()
                                entry.attempts &+= 1
                                entry.lastSentMs = nowMs
                                rx.nackState[seq] = entry
                            }
                            rx.lastNackMs = nowMs
                            emitRTCP(nack)
                        }
                    }
                }
            } else if !rx.nackState.isEmpty {
                rx.nackState.removeAll(keepingCapacity: true)
            }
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
        let rxRMS = active > 0 ? mixAccum.withUnsafeBufferPointer { Self.computeRMS($0) } : 0
        updateLevels(rx: rxRMS)
        mixAccum.withUnsafeBufferPointer { ptr in
            _ = playoutRing.write(from: ptr.baseAddress!, count: Self.frameSamples)
        }
        publishStatsSnapshot()
    }

    @inline(__always)
    private static func computeRMS(_ buffer: UnsafeBufferPointer<Float>) -> Float {
        guard let base = buffer.baseAddress, !buffer.isEmpty else { return 0 }
        var sum: Float = 0
        for i in 0..<buffer.count {
            let s = base[i]
            sum += s * s
        }
        return min(1.0, (sum / Float(buffer.count)).squareRoot())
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
        let trackStats = receivers.values.map { rx in
            RxStats(
                trackID: rx.receiverID,
                sourceEpoch: rx.sourceEpoch,
                playedMs: rx.playedMs,
                concealedMs: rx.concealedMs,
                underruns: rx.underruns,
                bufferMs: UInt32(rx.jitter.count * 20),
                packetsLost: rx.packetsLost,
                packetsRecovered: rx.packetsRecovered
            )
        }
        let health = AudioHealth(maxGlitchMs: maxGlitchMs, uplinkDrops: uplinkDrops)
        os_unfair_lock_lock(&statsLock)
        cachedStats = StatsSnapshot(tracks: trackStats, health: health)
        os_unfair_lock_unlock(&statsLock)
    }

    // MARK: - Opus Factories

    static func makeOpusEncoder(bitrateBps: Int32 = defaultBitrateBps) -> OpaquePointer? {
        qa_opus_encoder_create(Int32(sampleRate), 1, bitrateBps)
    }
}
