import AVFoundation
import XCTest
import os
import PiccoloOpusCore
import QuicAudioSignalCore
@testable import PiccoloRTC

private final class PacketSink: @unchecked Sendable {
    private var lock = os_unfair_lock()
    private var packets: [Data] = []

    func append(_ data: Data) {
        os_unfair_lock_lock(&lock)
        packets.append(data)
        os_unfair_lock_unlock(&lock)
    }

    func all() -> [Data] {
        os_unfair_lock_lock(&lock)
        let copy = packets
        os_unfair_lock_unlock(&lock)
        return copy
    }

    func clear() {
        os_unfair_lock_lock(&lock)
        packets.removeAll()
        os_unfair_lock_unlock(&lock)
    }
}

private final class TestClock: @unchecked Sendable {
    private var lock = os_unfair_lock()
    private var value: UInt64

    init(_ initial: UInt64) {
        self.value = initial
    }

    func get() -> UInt64 {
        os_unfair_lock_lock(&lock)
        let v = value
        os_unfair_lock_unlock(&lock)
        return v
    }

    func set(_ next: UInt64) {
        os_unfair_lock_lock(&lock)
        value = next
        os_unfair_lock_unlock(&lock)
    }
}

private final class BoolBox: @unchecked Sendable {
    private var lock = os_unfair_lock()
    private var value: Bool

    init(_ initial: Bool) {
        self.value = initial
    }

    func get() -> Bool {
        os_unfair_lock_lock(&lock)
        let v = value
        os_unfair_lock_unlock(&lock)
        return v
    }

    func set(_ next: Bool) {
        os_unfair_lock_lock(&lock)
        value = next
        os_unfair_lock_unlock(&lock)
    }
}

private final class CodecSpy: @unchecked Sendable {
    static let shared = CodecSpy()

    private var lock = os_unfair_lock()
    private var _bitrateCalls: [Int32] = []
    private var _lossHintCalls: [Int32] = []
    private var _lastBitrate: Int32 = 32_000
    private var _lastLossHint: Int32 = 0

    func reset(initialBitrate: Int32 = 32_000, initialLossHint: Int32 = 0) {
        os_unfair_lock_lock(&lock)
        _bitrateCalls.removeAll()
        _lossHintCalls.removeAll()
        _lastBitrate = initialBitrate
        _lastLossHint = initialLossHint
        os_unfair_lock_unlock(&lock)
    }

    func recordBitrate(_ bps: Int32) {
        os_unfair_lock_lock(&lock)
        _bitrateCalls.append(bps)
        _lastBitrate = bps
        os_unfair_lock_unlock(&lock)
    }

    func recordLossHint(_ pct: Int32) {
        os_unfair_lock_lock(&lock)
        _lossHintCalls.append(pct)
        _lastLossHint = pct
        os_unfair_lock_unlock(&lock)
    }

    var lastBitrate: Int32 {
        os_unfair_lock_lock(&lock)
        let v = _lastBitrate
        os_unfair_lock_unlock(&lock)
        return v
    }

    var lastLossHint: Int32 {
        os_unfair_lock_lock(&lock)
        let v = _lastLossHint
        os_unfair_lock_unlock(&lock)
        return v
    }

    var bitrateCalls: [Int32] {
        os_unfair_lock_lock(&lock)
        let v = _bitrateCalls
        os_unfair_lock_unlock(&lock)
        return v
    }

    var lossHintCalls: [Int32] {
        os_unfair_lock_lock(&lock)
        let v = _lossHintCalls
        os_unfair_lock_unlock(&lock)
        return v
    }

    static let vtable = QAMediaCodecVTable(
        struct_size: UInt32(MemoryLayout<QAMediaCodecVTable>.size),
        _pad: 0,
        encoder_create: { sr, ch, bps in
            qa_opus_encoder_create(sr, ch, bps).map { UnsafeMutableRawPointer($0) }
        },
        encoder_destroy: { ptr in
            if let ptr { qa_opus_encoder_destroy(OpaquePointer(ptr)) }
        },
        encoder_set_bitrate: { ptr, bps in
            CodecSpy.shared.recordBitrate(bps)
            guard let ptr else { return -1 }
            return qa_opus_encoder_set_bitrate(OpaquePointer(ptr), bps)
        },
        encoder_set_dtx: { ptr, en in
            guard let ptr else { return -1 }
            return qa_opus_encoder_set_dtx(OpaquePointer(ptr), en)
        },
        encoder_set_packet_loss_perc: { ptr, pct in
            CodecSpy.shared.recordLossHint(pct)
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
}

private final class RawPacketCollector: @unchecked Sendable {
    var packets: [Data] = []
}

private let collectRawPacketThunk: QAMediaEmitFn = { ctx, data, len in
    guard let ctx, let data, len > 0 else { return false }
    let collector = Unmanaged<RawPacketCollector>.fromOpaque(ctx).takeUnretainedValue()
    collector.packets.append(Data(bytes: data, count: len))
    return true
}

final class AudioEngineTests: XCTestCase {
    private static let frameTS = UInt32(AudioEngine.frameSamples)

    private func rms(_ samples: [Float]) -> Float {
        guard !samples.isEmpty else { return 0 }
        let sumSq = samples.reduce(0.0) { $0 + Double($1) * Double($1) }
        return Float(sqrt(sumSq / Double(samples.count)))
    }

    private func fillSine(_ buf: inout [Float], frameIndex: Int, freqHz: Double = 440.0, amplitude: Float = 0.5) {
        let base = frameIndex * AudioEngine.frameSamples
        for i in 0..<AudioEngine.frameSamples {
            let t = Double(base + i) / AudioEngine.sampleRate
            buf[i] = amplitude * Float(sin(2.0 * .pi * freqHz * t))
        }
    }

    private func encodeSineOpusFrames(
        count: Int,
        freqHz: Double = 440.0,
        amplitude: Float = 0.5,
        bitrateBps: Int32 = 32_000,
        dtx: Bool = false,
        lossPerc: Int32 = 0
    ) throws -> [[UInt8]] {
        let enc = try XCTUnwrap(qa_opus_encoder_create(Int32(AudioEngine.sampleRate), 1, bitrateBps))
        defer { qa_opus_encoder_destroy(enc) }
        XCTAssertEqual(qa_opus_encoder_set_dtx(enc, dtx ? 1 : 0), 0)
        XCTAssertEqual(qa_opus_encoder_set_packet_loss_perc(enc, lossPerc), 0)

        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        var outBuf = [UInt8](repeating: 0, count: AudioEngine.maxOpusFrameBytes)
        var frames: [[UInt8]] = []
        frames.reserveCapacity(count)

        for frameIdx in 0..<count {
            fillSine(&pcm, frameIndex: frameIdx, freqHz: freqHz, amplitude: amplitude)
            let len = Int(pcm.withUnsafeBufferPointer { src in
                outBuf.withUnsafeMutableBufferPointer { dst in
                    qa_opus_encode_float(enc, src.baseAddress, Int32(AudioEngine.frameSamples), dst.baseAddress, Int32(dst.count))
                }
            })
            XCTAssertGreaterThan(len, 0, "Opus encoder must emit non-empty packet for frame \(frameIdx)")
            frames.append(Array(outBuf.prefix(len)))
        }
        return frames
    }

    private func makeRTPBytes(
        pt: UInt8 = AudioEngine.defaultPayloadType,
        marker: Bool = false,
        seq: UInt16,
        ts: UInt32,
        ssrc: UInt32,
        payload: [UInt8]
    ) -> Data {
        var buf = [UInt8](repeating: 0, count: 12 + payload.count)
        let n = payload.withUnsafeBufferPointer { src in
            buf.withUnsafeMutableBufferPointer { dst in
                qa_signal_pack_rtp(pt, marker, seq, ts, ssrc, src.baseAddress, src.count, dst.baseAddress, dst.count)
            }
        }
        return Data(buf.prefix(max(0, n)))
    }

    private func makeRTXBytes(
        pt: UInt8 = AudioEngine.defaultRTXPayloadType,
        rtxSeq: UInt16,
        origSeq: UInt16,
        ts: UInt32,
        rtxSSRC: UInt32,
        payload: [UInt8]
    ) -> Data {
        var rtxPayload: [UInt8] = [
            UInt8(truncatingIfNeeded: origSeq >> 8),
            UInt8(truncatingIfNeeded: origSeq),
        ]
        rtxPayload.append(contentsOf: payload)
        return makeRTPBytes(pt: pt, seq: rtxSeq, ts: ts, ssrc: rtxSSRC, payload: rtxPayload)
    }

    private func makeREDBytes(
        redPT: UInt8 = AudioEngine.defaultREDPayloadType,
        primaryPT: UInt8 = AudioEngine.defaultPayloadType,
        seq: UInt16,
        ts: UInt32,
        ssrc: UInt32,
        prev: [(ts: UInt32, payload: [UInt8])],
        curr: [UInt8]
    ) -> Data {
        var body: [UInt8] = []
        for entry in prev {
            let offset = ts &- entry.ts
            let bLen = entry.payload.count
            body.append(0x80 | (primaryPT & 0x7f))
            body.append(UInt8(truncatingIfNeeded: offset >> 6))
            body.append(UInt8(truncatingIfNeeded: ((offset & 0x3f) << 2) | UInt32((bLen >> 8) & 0x03)))
            body.append(UInt8(truncatingIfNeeded: bLen))
        }
        body.append(primaryPT & 0x7f)
        for entry in prev {
            body.append(contentsOf: entry.payload)
        }
        body.append(contentsOf: curr)
        return makeRTPBytes(pt: redPT, seq: seq, ts: ts, ssrc: ssrc, payload: body)
    }

    private func parseRTP(_ data: Data) -> (pt: UInt8, seq: UInt16, ts: UInt32, ssrc: UInt32, payload: Data)? {
        var pt: UInt8 = 0
        var marker = false
        var seq: UInt16 = 0
        var ts: UInt32 = 0
        var ssrc: UInt32 = 0
        var pOff = 0
        var pLen = 0
        let ok = data.withUnsafeBytes { raw -> Bool in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return false }
            return qa_signal_parse_rtp(base, raw.count, &pt, &marker, &seq, &ts, &ssrc, &pOff, &pLen)
        }
        guard ok else { return nil }
        let start = data.index(data.startIndex, offsetBy: pOff)
        let end = data.index(start, offsetBy: pLen)
        return (pt, seq, ts, ssrc, Data(data[start..<end]))
    }

    private func countREDRedundantBlocks(_ data: Data) -> Int? {
        guard let rtp = parseRTP(data) else { return nil }
        let bytes = [UInt8](rtp.payload)
        var i = 0
        var count = 0
        while i < bytes.count {
            let b = bytes[i]
            if (b & 0x80) == 0 {
                return count
            }
            guard i + 4 <= bytes.count else { return nil }
            count += 1
            i += 4
        }
        return nil
    }

    private func buildCompoundNACK(senderSSRC: UInt32, mediaSSRC: UInt32, seqs: [UInt16]) -> Data {
        var fci: [UInt8] = []
        let sorted = Array(Set(seqs)).sorted()
        var idx = 0
        while idx < sorted.count {
            let pid = sorted[idx]
            var blp: UInt16 = 0
            idx += 1
            while idx < sorted.count {
                let diff = sorted[idx] &- pid
                if diff >= 1 && diff <= 16 {
                    blp |= 1 << (diff - 1)
                    idx += 1
                } else {
                    break
                }
            }
            fci.append(contentsOf: [
                UInt8(truncatingIfNeeded: pid >> 8), UInt8(truncatingIfNeeded: pid),
                UInt8(truncatingIfNeeded: blp >> 8), UInt8(truncatingIfNeeded: blp),
            ])
        }
        let nackWords = 2 + (fci.count / 4)
        var out: [UInt8] = [
            0x80, 201, 0x00, 0x01,
            UInt8(truncatingIfNeeded: senderSSRC >> 24), UInt8(truncatingIfNeeded: senderSSRC >> 16),
            UInt8(truncatingIfNeeded: senderSSRC >> 8), UInt8(truncatingIfNeeded: senderSSRC),
            0x81, 205, UInt8(truncatingIfNeeded: nackWords >> 8), UInt8(truncatingIfNeeded: nackWords),
            UInt8(truncatingIfNeeded: senderSSRC >> 24), UInt8(truncatingIfNeeded: senderSSRC >> 16),
            UInt8(truncatingIfNeeded: senderSSRC >> 8), UInt8(truncatingIfNeeded: senderSSRC),
            UInt8(truncatingIfNeeded: mediaSSRC >> 24), UInt8(truncatingIfNeeded: mediaSSRC >> 16),
            UInt8(truncatingIfNeeded: mediaSSRC >> 8), UInt8(truncatingIfNeeded: mediaSSRC),
        ]
        out.append(contentsOf: fci)
        return Data(out)
    }

    private func ntpMiddle32(monotonicMs: UInt64) -> UInt32 {
        let secs = (monotonicMs / 1_000) & 0xFFFF_FFFF
        let frac = ((monotonicMs % 1_000) << 32) / 1_000
        let ntp = (secs << 32) | frac
        return UInt32(truncatingIfNeeded: ntp >> 16)
    }

    private func buildReceiverReport(
        senderSSRC: UInt32,
        mediaSSRC: UInt32,
        fractionLost: UInt8 = 0,
        lastSR: UInt32,
        dlsr: UInt32
    ) -> Data {
        let bytes: [UInt8] = [
            0x81, 201, 0x00, 0x07,
            UInt8(truncatingIfNeeded: senderSSRC >> 24), UInt8(truncatingIfNeeded: senderSSRC >> 16),
            UInt8(truncatingIfNeeded: senderSSRC >> 8), UInt8(truncatingIfNeeded: senderSSRC),
            UInt8(truncatingIfNeeded: mediaSSRC >> 24), UInt8(truncatingIfNeeded: mediaSSRC >> 16),
            UInt8(truncatingIfNeeded: mediaSSRC >> 8), UInt8(truncatingIfNeeded: mediaSSRC),
            fractionLost, 0, 0, 0,
            0, 0, 0, 10,
            0, 0, 0, 0,
            UInt8(truncatingIfNeeded: lastSR >> 24), UInt8(truncatingIfNeeded: lastSR >> 16),
            UInt8(truncatingIfNeeded: lastSR >> 8), UInt8(truncatingIfNeeded: lastSR),
            UInt8(truncatingIfNeeded: dlsr >> 24), UInt8(truncatingIfNeeded: dlsr >> 16),
            UInt8(truncatingIfNeeded: dlsr >> 8), UInt8(truncatingIfNeeded: dlsr),
        ]
        return Data(bytes)
    }

    private func readU32BE(_ data: Data, offset: Int) -> UInt32 {
        let i = data.index(data.startIndex, offsetBy: offset)
        return (UInt32(data[i]) << 24)
            | (UInt32(data[data.index(i, offsetBy: 1)]) << 16)
            | (UInt32(data[data.index(i, offsetBy: 2)]) << 8)
            | UInt32(data[data.index(i, offsetBy: 3)])
    }

    private func drainPlayoutFrame(_ audio: AudioEngine) -> [Float] {
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        _ = pcm.withUnsafeMutableBufferPointer { dst in
            audio.playoutRing.read(into: dst.baseAddress!, count: AudioEngine.frameSamples)
        }
        return pcm
    }

    private func makeInbound(
        generation: UInt32 = 1,
        ssrc: UInt32,
        pt: UInt8 = AudioEngine.defaultPayloadType,
        participantID: UInt32 = 2,
        trackID: UInt32 = 10,
        receiverID: UInt32 = 1,
        isRTX: Bool = false,
        isRED: Bool = false,
        sessionID: String = "peer-1",
        data: Data
    ) -> InboundRTPPacket {
        InboundRTPPacket(
            generation: generation,
            ssrc: ssrc,
            payloadType: pt,
            participantID: participantID,
            trackID: trackID,
            receiverID: receiverID,
            layerIndex: 0,
            trackType: .audio,
            codec: .opus,
            isRTX: isRTX,
            isRED: isRED,
            publisherSessionID: sessionID,
            data: data
        )
    }

    private func configureTx(
        _ audio: AudioEngine,
        ssrc: UInt32,
        rtxSSRC: UInt32 = 0x5060_7080,
        red: Bool = true,
        rtx: Bool = true,
        dtx: Bool = false,
        bitrateBps: Int32 = 32_000,
        isQUIC: @escaping @Sendable () -> Bool = { true },
        sink: PacketSink
    ) {
        audio.setDTX(dtx)
        audio.setBitrate(bitrateBps)
        audio.workQueue.sync {
            audio.sendSSRC = ssrc
            audio.sendPT = AudioEngine.defaultPayloadType
            audio.rtxSSRC = rtxSSRC
            audio.rtxPayloadType = AudioEngine.defaultRTXPayloadType
            audio.redPayloadType = AudioEngine.defaultREDPayloadType
            audio.redEnabled = red
            audio.rtxEnabled = rtx
            audio.isQUICTransport = isQUIC
            audio.onRTP = { sink.append($0); return true }
            audio.syncTxConfig(preserveClock: false)
        }
    }

    // MARK: - Opus Encode/Decode Roundtrip, PLC, LBRR FEC, and DTX

    func testUnavailableTransportCountsUplinkDrop() throws {
        let client = try PiccoloClient()
        let tx = AudioEngine()
        configureTx(tx, ssrc: 42, red: false, rtx: false, sink: PacketSink())
        tx.workQueue.sync {
            tx.mediaClient = client
            tx.onRTP = { client.sendRTP($0) == .accepted }
            fillSine(&tx.encodeScratch, frameIndex: 0)
            tx.encodeFrame()
        }
        tx.flushStatsSnapshot()
        XCTAssertEqual(tx.qst1Snapshot().1.uplinkDrops, 1)
    }

    func testAwaitingInitialMediaSkipsPreConnectDrops() throws {
        let client = try PiccoloClient()
        let tx = AudioEngine()
        let sink = PacketSink()
        configureTx(tx, ssrc: 42, red: false, rtx: false, sink: sink)
        tx.setAwaitingInitialMedia(true)
        tx.workQueue.sync {
            tx.mediaClient = client
            tx.onRTP = { pkt in
                let ok = client.sendRTP(pkt) == .accepted
                if ok { sink.append(pkt) }
                return ok
            }
            for i in 0..<5 {
                fillSine(&tx.encodeScratch, frameIndex: i)
                tx.encodeFrame()
            }
        }
        tx.flushStatsSnapshot()
        XCTAssertEqual(tx.qst1Snapshot().1.uplinkDrops, 0)
        XCTAssertEqual(sink.all().count, 0)

        // Once awaitingInitialMedia is cleared, unavailable transport counts drops again.
        tx.setAwaitingInitialMedia(false)
        tx.workQueue.sync {
            fillSine(&tx.encodeScratch, frameIndex: 5)
            tx.encodeFrame()
        }
        tx.flushStatsSnapshot()
        XCTAssertEqual(tx.qst1Snapshot().1.uplinkDrops, 1)
    }

    func testCapturePauseAdvancesTimestampWithoutSendingSilence() throws {
        let tx = AudioEngine()
        let sink = PacketSink()
        let clock = TestClock(1000)
        configureTx(tx, ssrc: 42, red: false, rtx: false, sink: sink)
        tx.workQueue.sync {
            tx.nowMsProvider = { clock.get() }
            for (index, time) in [1000, 1200, 1220].enumerated() {
                clock.set(UInt64(time))
                fillSine(&tx.encodeScratch, frameIndex: index)
                tx.encodeFrame()
            }
        }
        let packets = sink.all().compactMap(parseRTP)
        XCTAssertEqual(packets.count, 3)
        guard packets.count == 3 else { return }
        XCTAssertEqual(packets[1].ts &- packets[0].ts, 9600)
        XCTAssertEqual(packets[1].seq &- packets[0].seq, 1)
        XCTAssertEqual(packets[2].ts &- packets[1].ts, 960)
    }

    func testOpusEncodeDecodeRoundtrip() throws {
        let tx = AudioEngine()
        let rx = AudioEngine()
        defer { tx.stop(); rx.stop() }
        let sink = PacketSink()
        let clock = TestClock(1_000)

        configureTx(tx, ssrc: 0x1122_3344, red: false, rtx: false, dtx: false, sink: sink)
        tx.workQueue.sync {
            tx.nowMsProvider = { clock.get() }
            for f in 0..<10 {
                clock.set(1_000 + UInt64(f * 20))
                fillSine(&tx.encodeScratch, frameIndex: f)
                tx.encodeFrame()
            }
        }
        let sent = sink.all()
        XCTAssertEqual(sent.count, 10)

        var maxRMS: Float = 0
        rx.workQueue.sync {
            rx.isQUICTransport = { true }
            rx.nowMsProvider = { clock.get() }
            // Interleave arrival and playout so WSOLA does not treat a 200 ms burst as excess backlog.
            for (i, pkt) in sent.enumerated() {
                clock.set(1_000 + UInt64(i * 20))
                rx.handleInboundRTP(makeInbound(ssrc: 0x1122_3344, data: pkt))
                if i >= 2 {
                    rx.mixAndQueuePlayoutFrame()
                    let pcm = drainPlayoutFrame(rx)
                    XCTAssertTrue(pcm.allSatisfy { $0.isFinite && abs($0) <= 2.0 })
                    maxRMS = max(maxRMS, rms(pcm))
                }
            }
            for i in 0..<2 {
                clock.set(1_200 + UInt64(i * 20))
                rx.mixAndQueuePlayoutFrame()
                let pcm = drainPlayoutFrame(rx)
                XCTAssertTrue(pcm.allSatisfy { $0.isFinite && abs($0) <= 2.0 })
                maxRMS = max(maxRMS, rms(pcm))
            }
        }
        rx.flushStatsSnapshot()
        let (tracks, _) = rx.qst1Snapshot()
        XCTAssertEqual(tracks.count, 1)
        XCTAssertGreaterThan(maxRMS, 0.1, "Decoded 440 Hz sine must retain audible RMS energy")
        XCTAssertEqual(tracks[0].playedMs, 200)
        XCTAssertEqual(tracks[0].concealedMs, 0)
        XCTAssertEqual(tracks[0].packetsLost, 0)
        XCTAssertEqual(tracks[0].underruns, 0)
    }

    func testOpusPLCRecoversNonZeroAudioAndCapsAtEightFrames() throws {
        let frames = try encodeSineOpusFrames(count: 6, freqHz: 440.0, amplitude: 0.5, dtx: false)
        let rx = AudioEngine()
        defer { rx.stop() }
        let clock = TestClock(1_000)

        var firstPLCRMS: Float = 0
        var postCapZero = true
        rx.workQueue.sync {
            rx.isQUICTransport = { true }
            rx.nowMsProvider = { clock.get() }
            for i in 0..<6 {
                clock.set(1_000 + UInt64(i * 20))
                rx.handleInboundRTP(makeInbound(
                    ssrc: 0x2233_4455,
                    data: makeRTPBytes(seq: UInt16(i), ts: UInt32(i) * Self.frameTS, ssrc: 0x2233_4455, payload: frames[i])
                ))
            }
            for i in 0..<6 {
                clock.set(1_040 + UInt64(i * 20))
                rx.mixAndQueuePlayoutFrame()
                _ = drainPlayoutFrame(rx)
            }
            // Run dry for 10 ticks: first 8 invoke native Opus PLC, ticks 9..10 output silence.
            for miss in 1...10 {
                clock.set(1_160 + UInt64(miss * 20))
                rx.mixAndQueuePlayoutFrame()
                let pcm = drainPlayoutFrame(rx)
                XCTAssertTrue(pcm.allSatisfy { $0.isFinite && abs($0) <= 2.0 })
                if miss == 1 {
                    firstPLCRMS = rms(pcm)
                } else if miss > 8 {
                    if !pcm.allSatisfy({ $0 == 0 }) {
                        postCapZero = false
                    }
                }
            }
        }
        rx.flushStatsSnapshot()
        let (tracks, _) = rx.qst1Snapshot()
        XCTAssertEqual(tracks.count, 1)
        XCTAssertGreaterThan(firstPLCRMS, 0.02, "Native Opus PLC must synthesize non-zero audio after tone")
        XCTAssertTrue(postCapZero, "Non-DTX PLC must stop after 8 frames and output silence")
        XCTAssertEqual(tracks[0].concealedMs, 160)
        XCTAssertEqual(tracks[0].packetsLost, 8)
        XCTAssertEqual(tracks[0].underruns, 8)
    }

    func testOpusInBandLBRRFECRecoversSingleFrameLoss() throws {
        let frames = try encodeSineOpusFrames(count: 14, freqHz: 440.0, amplitude: 0.6, bitrateBps: 32_000, dtx: false, lossPerc: 10)
        let rx = AudioEngine()
        defer { rx.stop() }
        let clock = TestClock(1_000)
        var recoveredRMS: Float = 0

        rx.workQueue.sync {
            rx.nowMsProvider = { clock.get() }
            for i in 0..<14 {
                let now = 1_000 + UInt64(i * 20)
                clock.set(now)
                if i != 10 {
                    rx.handleInboundRTP(makeInbound(
                        ssrc: 0x3344_5566,
                        data: makeRTPBytes(seq: UInt16(i), ts: UInt32(i) * Self.frameTS, ssrc: 0x3344_5566, payload: frames[i])
                    ))
                }
                if i >= 2 {
                    rx.mixAndQueuePlayoutFrame()
                    let pcm = drainPlayoutFrame(rx)
                    if i - 2 == 10 {
                        recoveredRMS = rms(pcm)
                    }
                }
            }
        }
        rx.flushStatsSnapshot()
        let (tracks, _) = rx.qst1Snapshot()
        XCTAssertEqual(tracks.count, 1)
        XCTAssertGreaterThan(recoveredRMS, 0.05, "LBRR FEC must recover audible audio for lost frame 10")
        XCTAssertEqual(tracks[0].packetsRecovered, 1)
        XCTAssertEqual(tracks[0].concealedMs, 0)
        XCTAssertEqual(tracks[0].packetsLost, 1)
    }

    func testFECDisabledNegativeControlDoesNotCountRecovery() throws {
        let frames = try encodeSineOpusFrames(count: 10, freqHz: 440.0, amplitude: 0.6, bitrateBps: 32_000, dtx: false, lossPerc: 0)
        let rx = AudioEngine()
        defer { rx.stop() }
        let clock = TestClock(1_000)

        rx.workQueue.sync {
            rx.nowMsProvider = { clock.get() }
            for i in 0..<10 {
                let now = 1_000 + UInt64(i * 20)
                clock.set(now)
                if i != 4 {
                    rx.handleInboundRTP(makeInbound(
                        ssrc: 0x3344_5567,
                        data: makeRTPBytes(seq: UInt16(i), ts: UInt32(i) * Self.frameTS, ssrc: 0x3344_5567, payload: frames[i])
                    ))
                }
                if i >= 2 {
                    rx.mixAndQueuePlayoutFrame()
                    _ = drainPlayoutFrame(rx)
                }
            }
        }
        rx.flushStatsSnapshot()
        let (tracks, _) = rx.qst1Snapshot()
        XCTAssertEqual(tracks.count, 1)
        XCTAssertEqual(tracks[0].packetsRecovered, 0, "Packet without LBRR must not be counted as recovered")
        XCTAssertEqual(tracks[0].concealedMs, 20)
        XCTAssertEqual(tracks[0].underruns, 1)
    }

    func testOpusDTXToggleAndSilenceStats() throws {
        // 1. TX DTX toggle via AudioEngine.
        let tx = AudioEngine()
        defer { tx.stop() }
        let sink = PacketSink()
        let clock = TestClock(1_000)

        configureTx(tx, ssrc: 0x4455_6677, red: false, rtx: false, dtx: false, bitrateBps: 24_000, sink: sink)
        tx.workQueue.sync {
            tx.nowMsProvider = { clock.get() }
            tx.encodeScratch = [Float](repeating: 0, count: AudioEngine.frameSamples)
            for f in 0..<60 {
                clock.set(1_000 + UInt64(f * 20))
                tx.encodeFrame()
            }
        }
        let dtxOffPackets = sink.all()
        XCTAssertEqual(dtxOffPackets.count, 60)
        let dtxOffSmall = dtxOffPackets.compactMap { parseRTP($0)?.payload.count }.filter { $0 <= 2 }.count
        XCTAssertEqual(dtxOffSmall, 0, "DTX off must not emit <= 2-byte comfort frames")

        sink.clear()
        tx.setDTX(true)
        tx.workQueue.sync {
            tx.encodeScratch = [Float](repeating: 0, count: AudioEngine.frameSamples)
            for f in 60..<120 {
                clock.set(1_000 + UInt64(f * 20))
                tx.encodeFrame()
            }
        }
        let dtxOnPackets = sink.all()
        XCTAssertLessThan(dtxOnPackets.count, 60, "DTX on must suppress redundant silence frames")
        let dtxOnSmall = dtxOnPackets.compactMap { parseRTP($0)?.payload.count }.filter { $0 <= 2 }.count
        XCTAssertGreaterThan(dtxOnSmall, 0, "DTX on must emit <= 2-byte DTX frame")

        // 2. RX treats 3-byte Opus silence [0xf8, 0xff, 0xfe] cleanly with zero fake loss/underruns.
        let toneFrames = try encodeSineOpusFrames(count: 2, dtx: false)
        let rx = AudioEngine()
        defer { rx.stop() }
        let silence3: [UInt8] = [0xf8, 0xff, 0xfe]
        rx.workQueue.sync {
            rx.nowMsProvider = { clock.get() }
            clock.set(2_000)
            rx.handleInboundRTP(makeInbound(
                ssrc: 0x4455_6678,
                data: makeRTPBytes(seq: 0, ts: 0, ssrc: 0x4455_6678, payload: toneFrames[0])
            ))
            clock.set(2_020)
            rx.handleInboundRTP(makeInbound(
                ssrc: 0x4455_6678,
                data: makeRTPBytes(seq: 1, ts: Self.frameTS, ssrc: 0x4455_6678, payload: silence3)
            ))
            for i in 0..<12 {
                clock.set(2_040 + UInt64(i * 20))
                rx.mixAndQueuePlayoutFrame()
                _ = drainPlayoutFrame(rx)
            }
        }
        rx.flushStatsSnapshot()
        let (tracks, _) = rx.qst1Snapshot()
        XCTAssertEqual(tracks.count, 1)
        XCTAssertEqual(tracks[0].underruns, 0)
        XCTAssertEqual(tracks[0].packetsLost, 0)
        XCTAssertEqual(tracks[0].concealedMs, 0)
    }

    // MARK: - RED 0..3, Bitrate Coupling, LBRR Suppression, and Unique NACK Dedup

    func testREDDepths0To3BitrateCouplingAndLBRRSuppression() throws {
        CodecSpy.shared.reset(initialBitrate: 32_000, initialLossHint: 0)
        var vt = CodecSpy.vtable
        let media = try XCTUnwrap(qa_signal_media_new(&vt, 32_000))
        defer { qa_signal_media_free(media) }

        let primarySSRC: UInt32 = 0x1020_3040
        let rtxSSRC: UInt32 = 0x5060_7080
        var cfg = QAMediaTxConfig(
            struct_size: UInt32(MemoryLayout<QAMediaTxConfig>.size),
            ssrc: primarySSRC,
            rtx_ssrc: rtxSSRC,
            payload_type: AudioEngine.defaultPayloadType,
            rtx_pt: AudioEngine.defaultRTXPayloadType,
            red_pt: AudioEngine.defaultREDPayloadType,
            red: true,
            rtx: true,
            publish: true,
            dtx: false,
            preserve_clock: false,
            bitrate_bps: 32_000,
            initial_seq: 0,
            initial_rtx_seq: 0,
            initial_ts: 0
        )
        XCTAssertTrue(qa_signal_media_configure_tx(media, &cfg))
        qa_signal_media_set_loss_hint(media, 30)

        let collector = RawPacketCollector()
        let ctx = Unmanaged.passUnretained(collector).toOpaque()
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)

        func encodeOne(frameIdx: Int, isQUIC: Bool, maxDG: Int = 0, nowMs: UInt64) -> Data {
            collector.packets.removeAll()
            fillSine(&pcm, frameIndex: frameIdx, amplitude: 0.5)
            _ = pcm.withUnsafeBufferPointer { src in
                qa_signal_media_encode_frame(media, src.baseAddress, src.count, isQUIC, maxDG, nowMs, ctx, collectRawPacketThunk)
            }
            return collector.packets[0]
        }

        func sendNack(_ seqs: [UInt16], nowMs: UInt64) {
            let nack = buildCompoundNACK(senderSSRC: 0xDEAD_BEEF, mediaSSRC: primarySSRC, seqs: seqs)
            collector.packets.removeAll()
            nack.withUnsafeBytes { raw in
                guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return }
                qa_signal_media_ingest_rtcp(media, base, raw.count, true, 40, nowMs, ctx, collectRawPacketThunk)
            }
        }

        // Depth 0 (clean QUIC link): plain PT 111, 32 kbps, LBRR active (30%).
        var pkt = encodeOne(frameIdx: 0, isQUIC: true, nowMs: 1_000)
        for f in 1..<4 {
            pkt = encodeOne(frameIdx: f, isQUIC: true, nowMs: 1_000 + UInt64(f * 20))
        }
        XCTAssertEqual(parseRTP(pkt)?.pt, AudioEngine.defaultPayloadType)
        XCTAssertEqual(CodecSpy.shared.lastBitrate, 32_000)
        XCTAssertEqual(CodecSpy.shared.lastLossHint, 30)

        // Depth 1 (1 unique NACK): PT 63 with 1 redundant block, 24 kbps, LBRR suppressed (0%).
        sendNack([0], nowMs: 1_070)
        pkt = encodeOne(frameIdx: 4, isQUIC: true, nowMs: 1_080)
        XCTAssertEqual(parseRTP(pkt)?.pt, AudioEngine.defaultREDPayloadType)
        XCTAssertEqual(countREDRedundantBlocks(pkt), 1)
        XCTAssertEqual(CodecSpy.shared.lastBitrate, 24_000)
        XCTAssertEqual(CodecSpy.shared.lastLossHint, 0)

        // Depth 2 (2 unique NACKs): PT 63 with 2 redundant blocks, 20 kbps, LBRR suppressed (0%).
        sendNack([1, 2], nowMs: 1_090)
        pkt = encodeOne(frameIdx: 5, isQUIC: true, nowMs: 1_100)
        XCTAssertEqual(parseRTP(pkt)?.pt, AudioEngine.defaultREDPayloadType)
        XCTAssertEqual(countREDRedundantBlocks(pkt), 2)
        XCTAssertEqual(CodecSpy.shared.lastBitrate, 20_000)
        XCTAssertEqual(CodecSpy.shared.lastLossHint, 0)

        // Depth 3 (3 unique NACKs): PT 63 with 3 redundant blocks, 16 kbps, LBRR suppressed (0%).
        sendNack([3, 4, 5], nowMs: 1_110)
        pkt = encodeOne(frameIdx: 6, isQUIC: true, nowMs: 1_120)
        XCTAssertEqual(parseRTP(pkt)?.pt, AudioEngine.defaultREDPayloadType)
        XCTAssertEqual(countREDRedundantBlocks(pkt), 3)
        XCTAssertEqual(CodecSpy.shared.lastBitrate, 16_000)
        XCTAssertEqual(CodecSpy.shared.lastLossHint, 0)

        // Tight MTU cap sheds redundant blocks or falls back to plain Opus while staying within cap.
        let mtuPkt = encodeOne(frameIdx: 7, isQUIC: true, maxDG: 100, nowMs: 1_140)
        XCTAssertLessThan(mtuPkt.count, 100)
        if parseRTP(mtuPkt)?.pt == AudioEngine.defaultREDPayloadType {
            XCTAssertLessThan(countREDRedundantBlocks(mtuPkt) ?? 3, 3)
        }

        // TCP/WSS fallback skips RED, restores 32 kbps and LBRR (30%).
        let tcpPkt = encodeOne(frameIdx: 8, isQUIC: false, nowMs: 1_160)
        XCTAssertEqual(parseRTP(tcpPkt)?.pt, AudioEngine.defaultPayloadType)
        XCTAssertEqual(CodecSpy.shared.lastBitrate, 32_000)
        XCTAssertEqual(CodecSpy.shared.lastLossHint, 30)
    }

    func testUniqueNACKDedupAndRTXRetransmitAndEviction() throws {
        let tx = AudioEngine()
        defer { tx.stop() }
        let sink = PacketSink()
        let clock = TestClock(1_000)
        let primarySSRC: UInt32 = 0x1020_3040
        let rtxSSRC: UInt32 = 0x5060_7080

        configureTx(tx, ssrc: primarySSRC, rtxSSRC: rtxSSRC, red: true, rtx: true, dtx: false, sink: sink)
        tx.workQueue.sync {
            tx.nowMsProvider = { clock.get() }
            for f in 0..<4 {
                clock.set(1_000 + UInt64(f * 20))
                fillSine(&tx.encodeScratch, frameIndex: f)
                tx.encodeFrame()
            }
        }
        let initial = sink.all()
        XCTAssertEqual(initial.count, 4)
        let expectedSeq1 = try XCTUnwrap(parseRTP(initial[1]))
        sink.clear()

        // Wrong-SSRC NACK is ignored completely.
        let wrongNack = buildCompoundNACK(senderSSRC: 0xDEAD_BEEF, mediaSSRC: 0xCAFE_BABE, seqs: [1])
        tx.workQueue.sync { tx.handleInboundRTCP(wrongNack, nowMs: 1_080) }
        XCTAssertTrue(sink.all().isEmpty)

        // First NACK for seq 1 emits 1 plain RTX packet and escalates RED to depth 1.
        let nack1 = buildCompoundNACK(senderSSRC: 0xDEAD_BEEF, mediaSSRC: primarySSRC, seqs: [expectedSeq1.seq])
        tx.workQueue.sync { tx.handleInboundRTCP(nack1, nowMs: 1_090) }
        let rtx1 = sink.all()
        XCTAssertEqual(rtx1.count, 1)
        let parsedRTX = try XCTUnwrap(parseRTP(rtx1[0]))
        XCTAssertEqual(parsedRTX.pt, AudioEngine.defaultRTXPayloadType)
        XCTAssertEqual(parsedRTX.ssrc, rtxSSRC)
        XCTAssertEqual(parsedRTX.ts, expectedSeq1.ts)
        let osn = (UInt16(parsedRTX.payload[0]) << 8) | UInt16(parsedRTX.payload[1])
        XCTAssertEqual(osn, expectedSeq1.seq)
        XCTAssertEqual(Data(parsedRTX.payload.dropFirst(2)), expectedSeq1.payload)

        // Duplicate NACK for the same seq inside the 40ms cooldown is suppressed,
        // and once the cooldown elapses it retransmits without bumping RED to depth 2.
        sink.clear()
        tx.workQueue.sync { tx.handleInboundRTCP(nack1, nowMs: 1_100) }
        XCTAssertEqual(sink.all().count, 0)
        tx.workQueue.sync { tx.handleInboundRTCP(nack1, nowMs: 1_130) }
        XCTAssertEqual(sink.all().count, 1)
        sink.clear()
        tx.workQueue.sync {
            clock.set(1_120)
            fillSine(&tx.encodeScratch, frameIndex: 4)
            tx.encodeFrame()
        }
        let afterDup = try XCTUnwrap(sink.all().first)
        XCTAssertEqual(countREDRedundantBlocks(afterDup), 1, "Duplicate NACK must not escalate RED depth")

        // Distinct NACK for seq 2 inside the burst window escalates RED to depth 2.
        let seq2 = try XCTUnwrap(parseRTP(initial[2])).seq
        let nack2 = buildCompoundNACK(senderSSRC: 0xDEAD_BEEF, mediaSSRC: primarySSRC, seqs: [seq2])
        sink.clear()
        tx.workQueue.sync {
            tx.handleInboundRTCP(nack2, nowMs: 1_130)
            sink.clear()
            clock.set(1_140)
            fillSine(&tx.encodeScratch, frameIndex: 5)
            tx.encodeFrame()
        }
        let afterDistinct = try XCTUnwrap(sink.all().first)
        XCTAssertEqual(countREDRedundantBlocks(afterDistinct), 2)

        // Sending 64 more frames evicts seq 0 from the RTX history ring.
        let seq0 = try XCTUnwrap(parseRTP(initial[0])).seq
        tx.workQueue.sync {
            for f in 6..<70 {
                clock.set(1_140 + UInt64(f * 20))
                fillSine(&tx.encodeScratch, frameIndex: f)
                tx.encodeFrame()
            }
        }
        sink.clear()
        let evictedNack = buildCompoundNACK(senderSSRC: 0xDEAD_BEEF, mediaSSRC: primarySSRC, seqs: [seq0])
        tx.workQueue.sync { tx.handleInboundRTCP(evictedNack, nowMs: 3_000) }
        XCTAssertTrue(sink.all().isEmpty, "Evicted seq must not be retransmitted")
    }

    func testReceiverEmitsCompoundNACKAndEnforcesBatchAndRetryCap() throws {
        func countNACKSeqs(_ compound: Data) -> Int {
            var count = 0
            var pos = 20
            while pos + 4 <= compound.count {
                let blp = (UInt16(compound[pos + 2]) << 8) | UInt16(compound[pos + 3])
                count += 1 + blp.nonzeroBitCount
                pos += 4
            }
            return count
        }

        let frames = try encodeSineOpusFrames(count: 3, dtx: false)
        let ssrc: UInt32 = 0x2233_4455

        // 1. Single gap waits reorder_wait_ms (15 ms), then emits valid compound RR + Generic NACK.
        let singleRx = AudioEngine()
        defer { singleRx.stop() }
        let singleSink = PacketSink()
        let singleClock = TestClock(1_000)

        singleRx.workQueue.sync {
            singleRx.nowMsProvider = { singleClock.get() }
            singleRx.isQUICTransport = { true }
            singleRx.sendRTCP = { singleSink.append($0); return true }

            singleRx.handleInboundRTP(makeInbound(ssrc: ssrc, data: makeRTPBytes(seq: 0, ts: 0, ssrc: ssrc, payload: frames[0])))
            singleClock.set(1_020)
            singleRx.handleInboundRTP(makeInbound(ssrc: ssrc, data: makeRTPBytes(seq: 2, ts: 2 * Self.frameTS, ssrc: ssrc, payload: frames[2])))
            XCTAssertTrue(singleSink.all().isEmpty, "Single gap waits reorder window before emitting NACK")

            singleClock.set(1_040)
            singleRx.handleInboundRTP(makeInbound(ssrc: ssrc, data: makeRTPBytes(seq: 3, ts: 3 * Self.frameTS, ssrc: ssrc, payload: frames[1])))
        }
        let singleNacks = singleSink.all()
        XCTAssertEqual(singleNacks.count, 1)
        let compound = singleNacks[0]
        let valid = compound.withUnsafeBytes { raw -> Bool in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return false }
            return qa_signal_validate_rtcp(base, raw.count)
        }
        XCTAssertTrue(valid)
        XCTAssertEqual(compound.count, 24)
        XCTAssertEqual(compound[1], 201)
        XCTAssertEqual(compound[9], 205)
        XCTAssertEqual(readU32BE(compound, offset: 16), ssrc)
        let pid = (UInt16(compound[20]) << 8) | UInt16(compound[21])
        XCTAssertEqual(pid, 1)

        // 2. Burst gap (25 missing seqs) enforces batch cap 16, retry interval 40 ms, max retries 3.
        let burstRx = AudioEngine()
        defer { burstRx.stop() }
        let burstSink = PacketSink()
        let burstClock = TestClock(1_000)

        burstRx.workQueue.sync {
            burstRx.nowMsProvider = { burstClock.get() }
            burstRx.isQUICTransport = { true }
            burstRx.sendRTCP = { burstSink.append($0); return true }

            burstRx.handleInboundRTP(makeInbound(ssrc: ssrc, data: makeRTPBytes(seq: 0, ts: 0, ssrc: ssrc, payload: frames[0])))
            burstRx.handleInboundRTP(makeInbound(ssrc: ssrc, data: makeRTPBytes(seq: 26, ts: 26 * Self.frameTS, ssrc: ssrc, payload: frames[1])))
            XCTAssertEqual(burstSink.all().count, 1)
            XCTAssertEqual(countNACKSeqs(burstSink.all()[0]), 16)

            // Inside per-seq 40 ms retry window, the remaining 9 un-NACKed seqs (17..25) are
            // emitted after the 20 ms global pacing interval instead of waiting for 1..16.
            burstClock.set(1_020)
            burstRx.handleInboundRTP(makeInbound(ssrc: ssrc, data: makeRTPBytes(seq: 26, ts: 26 * Self.frameTS, ssrc: ssrc, payload: frames[1])))
            XCTAssertEqual(burstSink.all().count, 2)

            // Remaining retries until all 25 seqs exhaust max 3 attempts each.
            // seq 16 is held up to probe_wait_ms (300 ms) for its 2nd attempt while
            // repair_rtt_ms is unknown, so step through t = 1400 ms (75 total NACKs).
            for round in 1...10 {
                burstClock.set(1_000 + UInt64(round * 40))
                burstRx.handleInboundRTP(makeInbound(ssrc: ssrc, data: makeRTPBytes(seq: 26, ts: 26 * Self.frameTS, ssrc: ssrc, payload: frames[1])))
            }
        }
        XCTAssertEqual(burstSink.all().map(countNACKSeqs), [16, 9, 15, 16, 9, 8, 1, 1])

        // 3. Malformed RED packet does not advance seq or trigger NACKs.
        let badREDRx = AudioEngine()
        defer { badREDRx.stop() }
        let badREDSink = PacketSink()
        badREDRx.workQueue.sync {
            badREDRx.isQUICTransport = { true }
            badREDRx.sendRTCP = { badREDSink.append($0); return true }
            badREDRx.handleInboundRTP(makeInbound(ssrc: ssrc, data: makeRTPBytes(seq: 0, ts: 0, ssrc: ssrc, payload: frames[0])))
            let badPayload: [UInt8] = [0x80 | 111, 0x0F, 0x01, 0xF4, 111, 0xAA]
            badREDRx.handleInboundRTP(makeInbound(
                ssrc: ssrc,
                pt: AudioEngine.defaultREDPayloadType,
                isRED: true,
                data: makeRTPBytes(pt: AudioEngine.defaultREDPayloadType, seq: 5, ts: 5 * Self.frameTS, ssrc: ssrc, payload: badPayload)
            ))
        }
        XCTAssertTrue(badREDSink.all().isEmpty)
    }

    // MARK: - RTCP SR/RR End-to-End RTT and onPathChanged

    func testRTCPSenderReceiverReportEndToEndRTTAndOnPathChanged() throws {
        // 1. Verify AudioEngine TX SR -> RX RR field propagation (LSR and DLSR).
        let tx = AudioEngine()
        let rx = AudioEngine()
        defer { tx.stop(); rx.stop() }
        let txRTPSink = PacketSink()
        let rxRTCPSink = PacketSink()
        let txRTCPSink = PacketSink()
        let txClock = TestClock(1_000)
        let rxClock = TestClock(1_520)
        let ssrc: UInt32 = 0x6677_8899

        configureTx(tx, ssrc: ssrc, red: false, rtx: false, dtx: false, sink: txRTPSink)
        tx.workQueue.sync {
            tx.nowMsProvider = { txClock.get() }
            tx.sendRTCP = { txRTCPSink.append($0); return true }
            for f in 0..<3 {
                txClock.set(1_000 + UInt64(f * 20))
                fillSine(&tx.encodeScratch, frameIndex: f)
                tx.encodeFrame()
            }
            txClock.set(1_500)
            tx.mixAndQueuePlayoutFrame()
        }
        let sr = try XCTUnwrap(txRTCPSink.all().first)
        XCTAssertEqual(sr[1], 200, "Sender must emit SR (PT 200)")
        let srNTPMiddle = readU32BE(sr, offset: 10)

        rx.workQueue.sync {
            rx.nowMsProvider = { rxClock.get() }
            rx.sendRTCP = { rxRTCPSink.append($0); return true }
            for pkt in txRTPSink.all() {
                rx.handleInboundRTP(makeInbound(ssrc: ssrc, data: pkt))
            }
            rx.handleInboundRTCP(sr, nowMs: 1_520)
            rxClock.set(1_560) // 40 ms hold before emitting RR
            rx.mixAndQueuePlayoutFrame()
        }
        let rr = try XCTUnwrap(rxRTCPSink.all().first)
        let rrValid = rr.withUnsafeBytes { raw -> Bool in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return false }
            return qa_signal_validate_rtcp(base, raw.count)
        }
        XCTAssertTrue(rrValid)
        XCTAssertEqual(rr[1], 201, "Receiver must emit RR (PT 201)")
        XCTAssertEqual(readU32BE(rr, offset: 24), srNTPMiddle, "RR LSR must match SR NTP middle 32 bits")
        let dlsr = readU32BE(rr, offset: 28)
        let expectedDLSR = UInt32((40 * 65_536) / 1_000)
        XCTAssertEqual(Int(dlsr), Int(expectedDLSR), accuracy: 128, "RR DLSR must reflect 40 ms hold time")

        // Verify AudioEngine.onPathChanged() runs safely during active playout.
        rx.onPathChanged()
        rx.workQueue.sync {}
        rx.flushStatsSnapshot()
        XCTAssertEqual(rx.qst1Snapshot().0.count, 1)

        // 2. Verify on_path_changed clears RTT baseline so higher path RTT does not throttle bitrate.
        func runRTTScenario(pathChanged: Bool) -> Int32 {
            CodecSpy.shared.reset(initialBitrate: 32_000, initialLossHint: 0)
            var vt = CodecSpy.vtable
            let media = qa_signal_media_new(&vt, 32_000)!
            defer { qa_signal_media_free(media) }
            var cfg = QAMediaTxConfig(
                struct_size: UInt32(MemoryLayout<QAMediaTxConfig>.size),
                ssrc: ssrc,
                rtx_ssrc: ssrc ^ 0xFF,
                payload_type: AudioEngine.defaultPayloadType,
                rtx_pt: AudioEngine.defaultRTXPayloadType,
                red_pt: AudioEngine.defaultREDPayloadType,
                red: true,
                rtx: true,
                publish: true,
                dtx: false,
                preserve_clock: false,
                bitrate_bps: 32_000,
                initial_seq: 0,
                initial_rtx_seq: 0,
                initial_ts: 0
            )
            XCTAssertTrue(qa_signal_media_configure_tx(media, &cfg))
            let collector = RawPacketCollector()
            let ctx = Unmanaged.passUnretained(collector).toOpaque()
            let pcm = [Float](repeating: 0.2, count: AudioEngine.frameSamples)

            // Baseline 20 ms RTT.
            let rr20 = buildReceiverReport(senderSSRC: 0x1, mediaSSRC: ssrc, lastSR: ntpMiddle32(monotonicMs: 1_000), dlsr: 0)
            rr20.withUnsafeBytes { raw in
                qa_signal_media_ingest_rtcp(media, raw.bindMemory(to: UInt8.self).baseAddress, raw.count, true, 0, 1_020, ctx, collectRawPacketThunk)
            }
            if pathChanged {
                qa_signal_media_on_path_changed(media)
            }
            // Jump to 100 ms RTT over 4 spaced samples (1 s apart > 400 ms cooldown).
            for step in 0..<4 {
                let srMs = UInt64(2_000 + step * 1_000)
                let rr100 = buildReceiverReport(senderSSRC: 0x1, mediaSSRC: ssrc, lastSR: ntpMiddle32(monotonicMs: srMs), dlsr: 0)
                rr100.withUnsafeBytes { raw in
                    qa_signal_media_ingest_rtcp(media, raw.bindMemory(to: UInt8.self).baseAddress, raw.count, true, 0, srMs + 100, ctx, collectRawPacketThunk)
                }
            }
            // Encode past the 1 s settle + 4 s spare-RED probe window [3_100, 7_100) while
            // the control path remains inside its [5_100, 8_600) congestion hold.
            _ = pcm.withUnsafeBufferPointer { src in
                qa_signal_media_encode_frame(media, src.baseAddress, src.count, true, 0, 7_120, ctx, collectRawPacketThunk)
            }
            return CodecSpy.shared.lastBitrate
        }

        let controlBitrate = runRTTScenario(pathChanged: false)
        let migratedBitrate = runRTTScenario(pathChanged: true)
        XCTAssertLessThan(controlBitrate, 32_000, "Without onPathChanged, 80 ms RTT jump must trigger congestion backoff")
        XCTAssertEqual(migratedBitrate, 32_000, "After onPathChanged, new 100 ms baseline RTT must keep full bitrate")
    }

    // MARK: - RTX Recovery and Non-Zero Data.startIndex Slices

    func testRTXRecoveryAndNonZeroStartIndexSlices() throws {
        let frames = try encodeSineOpusFrames(count: 5, dtx: false)
        let audio = AudioEngine()
        defer { audio.stop() }
        let primarySSRC: UInt32 = 0x1122_3344
        let rtxSSRC: UInt32 = 0x9988_7766
        let clock = TestClock(1_000)

        // Packet 0 in non-zero startIndex slice.
        let rtp0 = makeRTPBytes(seq: 0, ts: 0, ssrc: primarySSRC, payload: frames[0])
        let rtp0Outer = Data(repeating: 0xEE, count: 17) + rtp0 + Data(repeating: 0xDD, count: 9)
        let rtp0Slice = rtp0Outer[17..<(17 + rtp0.count)]
        XCTAssertEqual(rtp0Slice.startIndex, 17)

        // Packet 2 arrives (leaving gap at seq 1).
        let rtp2 = makeRTPBytes(seq: 2, ts: 2 * Self.frameTS, ssrc: primarySSRC, payload: frames[2])

        // Truncated RTX (< 2B OSN) and OSN-only RTX (2B, empty payload) must be rejected.
        let truncatedRTX = makeRTPBytes(pt: AudioEngine.defaultRTXPayloadType, seq: 10, ts: Self.frameTS, ssrc: rtxSSRC, payload: [0x00])
        let osnOnlyRTX = makeRTPBytes(pt: AudioEngine.defaultRTXPayloadType, seq: 11, ts: Self.frameTS, ssrc: rtxSSRC, payload: [0x00, 0x01])

        // Valid RTX slice for seq 1 at non-zero startIndex.
        let rtx1 = makeRTXBytes(rtxSeq: 500, origSeq: 1, ts: Self.frameTS, rtxSSRC: rtxSSRC, payload: frames[1])
        let rtx1Outer = Data(repeating: 0xCC, count: 9) + rtx1 + Data(repeating: 0xAA, count: 4)
        let rtx1Slice = rtx1Outer[9..<(9 + rtx1.count)]
        XCTAssertEqual(rtx1Slice.startIndex, 9)

        // 2-block RED slice at non-zero startIndex carrying prev seq=3 and primary seq=4.
        let red4 = makeREDBytes(
            seq: 4,
            ts: 4 * Self.frameTS,
            ssrc: primarySSRC,
            prev: [(ts: 3 * Self.frameTS, payload: frames[3])],
            curr: frames[4]
        )
        let red4Outer = Data(repeating: 0xBB, count: 23) + red4 + Data(repeating: 0x11, count: 5)
        let red4Slice = red4Outer[23..<(23 + red4.count)]
        XCTAssertEqual(red4Slice.startIndex, 23)

        audio.workQueue.sync {
            audio.nowMsProvider = { clock.get() }
            audio.handleInboundRTP(makeInbound(ssrc: primarySSRC, receiverID: 5, data: rtp0Slice))
            audio.handleInboundRTP(makeInbound(ssrc: primarySSRC, receiverID: 5, data: rtp2))
            // Unknown RTX without matching primary receiver is ignored.
            audio.handleInboundRTP(makeInbound(ssrc: rtxSSRC, pt: AudioEngine.defaultRTXPayloadType, participantID: 9, trackID: 99, receiverID: 0, isRTX: true, sessionID: "unknown", data: rtx1Slice))
            audio.handleInboundRTP(makeInbound(ssrc: rtxSSRC, pt: AudioEngine.defaultRTXPayloadType, receiverID: 5, isRTX: true, data: truncatedRTX))
            audio.handleInboundRTP(makeInbound(ssrc: rtxSSRC, pt: AudioEngine.defaultRTXPayloadType, receiverID: 5, isRTX: true, data: osnOnlyRTX))
            // Valid RTX recovers frame 1.
            audio.handleInboundRTP(makeInbound(ssrc: rtxSSRC, pt: AudioEngine.defaultRTXPayloadType, receiverID: 5, isRTX: true, data: rtx1Slice))
            // Valid RED slice recovers frame 3 and delivers primary frame 4.
            audio.handleInboundRTP(makeInbound(ssrc: primarySSRC, pt: AudioEngine.defaultREDPayloadType, receiverID: 5, isRED: true, data: red4Slice))

            for i in 0..<5 {
                clock.set(1_040 + UInt64(i * 20))
                audio.mixAndQueuePlayoutFrame()
                let pcm = drainPlayoutFrame(audio)
                XCTAssertGreaterThan(rms(pcm), 0.05)
            }
        }
        audio.flushStatsSnapshot()
        let (tracks, _) = audio.qst1Snapshot()
        XCTAssertEqual(tracks.count, 1)
        XCTAssertEqual(tracks[0].trackID, 5)
        XCTAssertEqual(tracks[0].playedMs, 100)
        XCTAssertEqual(tracks[0].concealedMs, 0)
        XCTAssertEqual(tracks[0].packetsLost, 0)
        XCTAssertEqual(tracks[0].packetsRecovered, 2, "Expected 1 RTX recovery + 1 RED recovery")
    }

    // MARK: - Multi-Publisher QST1 and Hitless Handover Continuity

    func testMultiPublisherSameTrackIDUsesUniqueReceiverIDsInQST1() throws {
        let frames = try encodeSineOpusFrames(count: 3, dtx: false)
        let audio = AudioEngine()
        defer { audio.stop() }
        let clock = TestClock(1_000)

        audio.workQueue.sync {
            audio.nowMsProvider = { clock.get() }
            for i in 0..<3 {
                clock.set(1_000 + UInt64(i * 20))
                audio.handleInboundRTP(makeInbound(
                    ssrc: 100, participantID: 1, trackID: 1, receiverID: 10, sessionID: "pub-a",
                    data: makeRTPBytes(seq: UInt16(i), ts: UInt32(i) * Self.frameTS, ssrc: 100, payload: frames[i])
                ))
                audio.handleInboundRTP(makeInbound(
                    ssrc: 200, participantID: 2, trackID: 1, receiverID: 20, sessionID: "pub-b",
                    data: makeRTPBytes(seq: UInt16(i), ts: UInt32(i) * Self.frameTS, ssrc: 200, payload: frames[i])
                ))
            }
            clock.set(1_060)
            audio.mixAndQueuePlayoutFrame()
        }
        audio.flushStatsSnapshot()
        let (tracks, _) = audio.qst1Snapshot()
        XCTAssertEqual(tracks.map(\.trackID).sorted(), [10, 20])
    }

    func testHitlessHandoverPreservesContinuityAndPreventsGenerationRewind() throws {
        let frames = try encodeSineOpusFrames(count: 6, dtx: false)
        let audio = AudioEngine()
        let clock = TestClock(1_000)

        audio.workQueue.sync {
            audio.nowMsProvider = { clock.get() }
            // Frames 0..2 on gen=1, ssrc=0x1111, pid=2, receiverID=1.
            for i in 0..<3 {
                clock.set(1_000 + UInt64(i * 20))
                audio.handleInboundRTP(makeInbound(
                    generation: 1, ssrc: 0x1111, participantID: 2, trackID: 7, receiverID: 1,
                    sessionID: "bob-sess-1",
                    data: makeRTPBytes(seq: UInt16(i), ts: UInt32(i) * Self.frameTS, ssrc: 0x1111, payload: frames[i])
                ))
            }
        }
        audio.flushStatsSnapshot()
        let initialEpoch = try XCTUnwrap(audio.qst1Snapshot().0.first?.sourceEpoch)

        audio.workQueue.sync {
            // Overlap duplicate frame 2 + new frames 3..5 on gen=2, ssrc=0x2222, pid=9, receiverID=42.
            for i in 2..<6 {
                clock.set(1_040 + UInt64((i - 2) * 20))
                audio.handleInboundRTP(makeInbound(
                    generation: 2, ssrc: 0x2222, participantID: 9, trackID: 7, receiverID: 42,
                    sessionID: "bob-sess-1",
                    data: makeRTPBytes(seq: UInt16(i), ts: UInt32(i) * Self.frameTS, ssrc: 0x2222, payload: frames[i])
                ))
            }
            // Late draining gen=1 packet arriving AFTER gen=2 must NOT rewind receiverID back to 1.
            audio.handleInboundRTP(makeInbound(
                generation: 1, ssrc: 0x1111, participantID: 2, trackID: 7, receiverID: 1,
                sessionID: "bob-sess-1",
                data: makeRTPBytes(seq: 1, ts: Self.frameTS, ssrc: 0x1111, payload: frames[1])
            ))
            // Play 5 ticks (all 6 frames drain cleanly when WSOLA trims the 120 ms burst toward target).
            for i in 0..<5 {
                clock.set(1_100 + UInt64(i * 20))
                audio.mixAndQueuePlayoutFrame()
            }
        }
        audio.flushStatsSnapshot()
        let (tracks, _) = audio.qst1Snapshot()
        XCTAssertEqual(tracks.count, 1, "Handover must reuse a single logical receiver")
        XCTAssertEqual(tracks[0].trackID, 42, "Late gen=1 packet must not rewind receiverID from 42 to 1")
        XCTAssertEqual(tracks[0].sourceEpoch, initialEpoch, "sourceEpoch must remain immutable across handover")
        XCTAssertEqual(tracks[0].playedMs, 100)
        XCTAssertEqual(tracks[0].concealedMs, 0)
        XCTAssertEqual(tracks[0].underruns, 0)
        XCTAssertEqual(tracks[0].packetsLost, 0)

        // Second speaker Carol assigned receiverID=42 while Bob stays alive gets her own track.
        audio.workQueue.sync {
            audio.handleInboundRTP(makeInbound(
                generation: 2, ssrc: 0x9999, participantID: 3, trackID: 7, receiverID: 42,
                sessionID: "carol-sess-1",
                data: makeRTPBytes(seq: 0, ts: 0, ssrc: 0x9999, payload: frames[2])
            ))
        }
        audio.flushStatsSnapshot()
        XCTAssertEqual(audio.qst1Snapshot().0.count, 1, "Deduplicated QST1 shares receiverID=42 until distinct ID")

        audio.workQueue.sync {
            audio.handleInboundRTP(makeInbound(
                generation: 2, ssrc: 0x8888, participantID: 4, trackID: 7, receiverID: 43,
                sessionID: "dave-sess-1",
                data: makeRTPBytes(seq: 0, ts: 0, ssrc: 0x8888, payload: frames[3])
            ))
        }
        audio.flushStatsSnapshot()
        XCTAssertEqual(audio.qst1Snapshot().0.count, 2)

        audio.stop()
        XCTAssertTrue(audio.qst1Snapshot().0.isEmpty, "stop() must clear all receivers")
    }

    // MARK: - Interruption, Config-Change Deferral, and Rebuffer

    func testDeferredConfigChangeDuringInterruptionAppliesOnEnded() throws {
        #if os(iOS)
        let audio = AudioEngine()
        audio.managesAudioSession = false
        audio.workQueue.sync {
            audio.started = true
            audio.interrupted = true
            audio.sessionGen = 2
            audio.handleConfigurationChange(expectedGen: 2)
            XCTAssertTrue(audio.started, "Config change during interruption must defer instead of tearing down")
            XCTAssertTrue(audio.pendingConfigChange)
        }
        #else
        throw XCTSkip("iOS-only interruption/config-change test")
        #endif
    }

    func testInterruptionBeganSuspendsPlayoutAndRebuffersOnEnded() throws {
        #if os(iOS)
        let frames = try encodeSineOpusFrames(count: 5, dtx: false)
        let audio = AudioEngine()
        audio.managesAudioSession = false
        let clock = TestClock(1_000)

        audio.workQueue.sync {
            audio.isQUICTransport = { true }
            audio.nowMsProvider = { clock.get() }
            audio.started = true
            audio.sessionGen = 3
            audio.startEngine = { _ in }

            for i in 0..<2 {
                clock.set(1_000 + UInt64(i * 20))
                audio.handleInboundRTP(makeInbound(
                    ssrc: 0x1122_3344,
                    data: makeRTPBytes(seq: UInt16(i), ts: UInt32(i) * Self.frameTS, ssrc: 0x1122_3344, payload: frames[i])
                ))
            }
            clock.set(1_040)
            audio.mixAndQueuePlayoutFrame()
            XCTAssertGreaterThan(audio.playoutRing.available(), 0)

            audio.handleInterruption(began: true, expectedGen: 3)
            XCTAssertTrue(audio.interrupted)
            XCTAssertEqual(audio.playoutRing.available(), 0)

            // Playout tick and inbound RTP during interruption must be ignored.
            clock.set(1_060)
            audio.handleInboundRTP(makeInbound(
                ssrc: 0x1122_3344,
                data: makeRTPBytes(seq: 2, ts: 2 * Self.frameTS, ssrc: 0x1122_3344, payload: frames[2])
            ))
            audio.mixAndQueuePlayoutFrame()
            XCTAssertEqual(audio.playoutRing.available(), 0)

            audio.handleInterruption(began: false, expectedGen: 3)
            XCTAssertFalse(audio.interrupted)

            // Rebuffer fresh packets after .ended (40 ms start delay = 2 frames).
            clock.set(1_100)
            audio.handleInboundRTP(makeInbound(
                ssrc: 0x1122_3344,
                data: makeRTPBytes(seq: 2, ts: 2 * Self.frameTS, ssrc: 0x1122_3344, payload: frames[2])
            ))
            audio.mixAndQueuePlayoutFrame()
            let afterOne = drainPlayoutFrame(audio)
            XCTAssertEqual(rms(afterOne), 0.0, "Rebuffer waits for start delay before playing")

            clock.set(1_120)
            audio.handleInboundRTP(makeInbound(
                ssrc: 0x1122_3344,
                data: makeRTPBytes(seq: 3, ts: 3 * Self.frameTS, ssrc: 0x1122_3344, payload: frames[3])
            ))
            audio.mixAndQueuePlayoutFrame()
            _ = drainPlayoutFrame(audio)

            clock.set(1_140)
            audio.handleInboundRTP(makeInbound(
                ssrc: 0x1122_3344,
                data: makeRTPBytes(seq: 4, ts: 4 * Self.frameTS, ssrc: 0x1122_3344, payload: frames[4])
            ))
            audio.mixAndQueuePlayoutFrame()
            let afterThree = drainPlayoutFrame(audio)
            XCTAssertGreaterThan(rms(afterThree), 0.02, "Rebuffered audio must resume cleanly after start delay")
        }
        #else
        throw XCTSkip("AVAudioSession interruption handling is iOS-only")
        #endif
    }

    func testFailedInterruptionRestartRollsBackStarted() throws {
        #if os(iOS)
        final class IntBox: @unchecked Sendable {
            private var lock = os_unfair_lock()
            private var value = 0
            func increment() {
                os_unfair_lock_lock(&lock)
                value += 1
                os_unfair_lock_unlock(&lock)
            }
            func get() -> Int {
                os_unfair_lock_lock(&lock)
                defer { os_unfair_lock_unlock(&lock) }
                return value
            }
        }
        let audioA = AudioEngine()
        audioA.managesAudioSession = true
        let expA = expectation(description: "audioA failed after retries")
        let failCountA = IntBox()
        let activateAttempts = IntBox()
        audioA.onEngineFailure = { _ in
            failCountA.increment()
            expA.fulfill()
        }
        audioA.workQueue.sync {
            audioA.started = true
            audioA.interrupted = true
            audioA.sessionGen = 5
            audioA.restartRetryDelaysMs = [5, 5, 5]
            audioA.activateSession = {
                activateAttempts.increment()
                throw PiccoloError.audioStartFailed("session denied")
            }
            audioA.startEngine = { _ in }
            audioA.handleInterruption(began: false, expectedGen: 5)
            XCTAssertTrue(audioA.started, "Should stay alive while retrying transient interruption failure")
        }
        wait(for: [expA], timeout: 2.0)
        audioA.workQueue.sync {
            XCTAssertFalse(audioA.started)
            XCTAssertFalse(audioA.interrupted)
            XCTAssertEqual(audioA.sessionGen, 6)
        }
        XCTAssertEqual(activateAttempts.get(), 4, "Expected 1 initial attempt + 3 retries")
        XCTAssertEqual(failCountA.get(), 1)

        // Transient failure that succeeds on retry 2 must NOT fire onEngineFailure.
        let audioB = AudioEngine()
        audioB.managesAudioSession = false
        let startAttempts = IntBox()
        let failCountB = IntBox()
        let recoveredB = expectation(description: "audioB recovered on retry")
        audioB.onEngineFailure = { _ in failCountB.increment() }
        audioB.workQueue.sync {
            audioB.started = true
            audioB.interrupted = true
            audioB.sessionGen = 7
            audioB.restartRetryDelaysMs = [5, 5, 5]
            audioB.startEngine = { _ in
                startAttempts.increment()
                if startAttempts.get() < 3 {
                    throw PiccoloError.audioStartFailed("transient error")
                }
                recoveredB.fulfill()
            }
            audioB.handleInterruption(began: false, expectedGen: 7)
        }
        wait(for: [recoveredB], timeout: 2.0)
        audioB.workQueue.sync {
            XCTAssertTrue(audioB.started)
            XCTAssertFalse(audioB.interrupted)
        }
        XCTAssertEqual(startAttempts.get(), 3)
        XCTAssertEqual(failCountB.get(), 0)
        #else
        throw XCTSkip("AVAudioSession interruption handling is iOS-only")
        #endif
    }

    func testBenignConfigurationChangeSkipsRestartWhenStoppedFalseAndRouteFormatMatch() throws {
        #if os(iOS)
        let audio = AudioEngine()
        audio.managesAudioSession = false
        let failed = expectation(description: "restart invoked")
        audio.onEngineFailure = { _ in failed.fulfill() }
        audio.workQueue.sync {
            audio.started = true
            audio.captureEnabled = false
            audio.configChangeDebounceMs = 0
            audio.restartRetryDelaysMs = []
            audio.sessionGen = 2
            audio.onRTP = { _ in true }
            audio.startEngine = { _ in throw PiccoloError.audioStartFailed("forced") }
            audio.lastRouteSnapshot = audio.currentRoute
            XCTAssertFalse(audio.isBenignConfigurationChange(), "Stopped engine is never benign")
            audio.handleConfigurationChange(expectedGen: 2)
        }
        wait(for: [failed], timeout: 2.0)
        #else
        throw XCTSkip("AVAudioSession configuration change handling is iOS-only")
        #endif
    }

    func testStaleSessionGenerationIgnoredByObservers() throws {
        #if os(iOS)
        let audio = AudioEngine()
        let engineStartCalls = BoolBox(false)

        audio.workQueue.sync {
            audio.started = true
            audio.sessionGen = 4
            audio.startEngine = { _ in engineStartCalls.set(true) }
            let samples = [Float](repeating: 0.25, count: 160)
            _ = samples.withUnsafeBufferPointer { audio.playoutRing.write(from: $0.baseAddress!, count: $0.count) }

            audio.handleConfigurationChange(expectedGen: 3)
            audio.handleInterruption(began: true, expectedGen: 3)
            audio.handleInterruption(began: false, expectedGen: 3)

            XCTAssertTrue(audio.started)
            XCTAssertEqual(audio.sessionGen, 4)
            XCTAssertFalse(audio.interrupted)
            XCTAssertEqual(audio.playoutRing.available(), 160)
            XCTAssertFalse(engineStartCalls.get())
        }
        #else
        throw XCTSkip("iOS-only observer test")
        #endif
    }

    func testPlayoutToFullDuplexUpgradePreservesReceivers() throws {
        let frames = try encodeSineOpusFrames(count: 2, dtx: false)
        let audio = AudioEngine()
        audio.managesAudioSession = false
        defer { audio.stop() }

        audio.workQueue.sync {
            #if os(iOS)
            audio.startEngine = { _ in }
            #endif
            audio.handleInboundRTP(makeInbound(
                ssrc: 0x1122_3344, receiverID: 7,
                data: makeRTPBytes(seq: 0, ts: 0, ssrc: 0x1122_3344, payload: frames[0])
            ))
            try? audio.startLocked(
                ssrc: 0x1122_3344,
                payloadType: AudioEngine.defaultPayloadType,
                preserveClock: false,
                preserveReceivers: true,
                reconfigureSession: false,
                captureEnabled: false,
                onRTP: { _ in true }
            )
        }
        audio.flushStatsSnapshot()
        XCTAssertEqual(audio.qst1Snapshot().0.map(\.trackID), [7])
    }

    func testPreserveReceiversRestartRetainsReceiverGenForQueuedPackets() throws {
        let audio = AudioEngine()
        audio.managesAudioSession = false
        defer { audio.stop() }

        var genBefore: UInt64 = 0
        var genAfter: UInt64 = 0
        audio.workQueue.sync {
            #if os(iOS)
            audio.startEngine = { _ in }
            #endif
            try? audio.startLocked(
                ssrc: 0x1122_3344,
                payloadType: AudioEngine.defaultPayloadType,
                preserveClock: false,
                preserveReceivers: false,
                reconfigureSession: false,
                captureEnabled: false,
                onRTP: { _ in true }
            )
            genBefore = audio.receiverGen
            #if os(iOS)
            audio.restartLocked(reconfigureSession: false)
            #else
            audio.stopLocked(deactivateSession: false, preserveReceivers: true)
            try? audio.startLocked(
                ssrc: 0x1122_3344,
                payloadType: AudioEngine.defaultPayloadType,
                preserveClock: true,
                preserveReceivers: true,
                reconfigureSession: false,
                captureEnabled: false,
                onRTP: { _ in true }
            )
            #endif
            genAfter = audio.receiverGen
        }
        XCTAssertEqual(genAfter, genBefore, "preserveReceivers restart must not invalidate queued RTP/RTCP packets")
    }

    func testOnRTPClosureNotBypassedWhenMediaClientIsSet() throws {
        let client = try PiccoloClient()
        let tx = AudioEngine()
        let sink = PacketSink()
        configureTx(tx, ssrc: 99, red: false, rtx: false, sink: sink)
        tx.workQueue.sync {
            tx.mediaClient = client
            fillSine(&tx.encodeScratch, frameIndex: 0)
            tx.encodeFrame()
        }
        XCTAssertEqual(sink.all().count, 1, "onRTP closure must still receive packets when mediaClient is set")
    }

    func testMixAndQueuePlayoutFrameDoesNotRenderWhenRingFull() throws {
        let rx = AudioEngine()
        defer { rx.stop() }
        rx.workQueue.sync {
            let cap = rx.playoutRing.capacity
            let zeros = [Float](repeating: 0, count: cap)
            zeros.withUnsafeBufferPointer { ptr in
                XCTAssertEqual(rx.playoutRing.write(from: ptr.baseAddress!, count: cap), cap)
            }
            XCTAssertEqual(rx.playoutRing.freeSpace(), 0)
            rx.mixAndQueuePlayoutFrame()
            XCTAssertEqual(rx.playoutRing.available(), cap)
            XCTAssertEqual(rx.playoutRing.takeOverflowCount(), 0)
        }
    }

    func testTargetPlayoutSamplesTracksMaxObservedRenderFrames() {
        let rx = AudioEngine()
        var out = [Float](repeating: 0, count: 4096)
        XCTAssertEqual(rx.playoutRing.maxRead(), 0)
        XCTAssertEqual(rx.computeTargetPlayoutSamples(hwBufferFrames: 960, observedMaxFrames: 0), 1920)
        _ = rx.playoutRing.read(into: &out, count: 4096)
        XCTAssertEqual(rx.playoutRing.maxRead(), 4096)
        XCTAssertEqual(
            rx.computeTargetPlayoutSamples(hwBufferFrames: 960, observedMaxFrames: rx.playoutRing.maxRead()),
            5056
        )
        rx.playoutRing.reset()
        XCTAssertEqual(rx.playoutRing.maxRead(), 0)
    }

    func testResamplerHandlesBurstRatesWithoutDroppingSamples() throws {
        let rates: [Double] = [8_000, 16_000, 24_000, 44_100]
        for rate in rates {
            let audio = AudioEngine()
            let fmt = try XCTUnwrap(AVAudioFormat(
                commonFormat: .pcmFormatFloat32,
                sampleRate: rate,
                channels: 1,
                interleaved: false
            ))
            let burst = (0..<4_800).map { i in
                Float(sin(2.0 * .pi * 440.0 * Double(i) / rate))
            }
            var got = 0
            try audio.workQueue.sync {
                try audio.installResampler(for: fmt)
                for _ in 0..<10 {
                    audio.feedCaptureSamplesForTesting(burst)
                }
                got = audio.bufferedCaptureSampleCountForTesting()
            }
            let expected = Int((48_000.0 * (48_000.0 / rate)).rounded())
            XCTAssertGreaterThan(got, expected - 200, "rate \(rate) dropped samples: got \(got) vs expected \(expected)")
            XCTAssertLessThan(got, expected + 200, "rate \(rate) produced unexpected extra samples: got \(got) vs expected \(expected)")
        }
    }

    func testUnmuteDiscardsBufferedCaptureSamples() throws {
        let tx = AudioEngine()
        defer { tx.stop() }
        let sink = PacketSink()
        configureTx(tx, ssrc: 0x5555, red: false, rtx: false, sink: sink)
        tx.setMuted(true)
        tx.workQueue.sync {
            let mutedSamples = [Float](repeating: 0.4, count: 1_200)
            tx.feedCaptureSamplesForTesting(mutedSamples)
            XCTAssertEqual(tx.bufferedCaptureSampleCountForTesting(), 1_200)
        }
        tx.setMuted(false)
        tx.workQueue.sync {
            XCTAssertEqual(tx.bufferedCaptureSampleCountForTesting(), 0)
        }
    }

    func testDropReceiverPurgesQueuedPacketsPastSingleDrainBatch() throws {
        let frames = try encodeSineOpusFrames(count: 2, dtx: false)
        let rx = AudioEngine()
        defer { rx.stop() }
        rx.workQueue.sync {
            rx.started = true
        }
        // Enqueue 120 packets (> maxInboundDrainBatch 64) for muted session, plus 1 for kept session.
        for i in 0..<120 {
            rx.enqueueInboundRTP(makeInbound(
                ssrc: 0x1111,
                participantID: 1,
                trackID: 1,
                receiverID: 1,
                sessionID: "sess-muted",
                data: makeRTPBytes(seq: UInt16(i), ts: UInt32(i) * Self.frameTS, ssrc: 0x1111, payload: frames[i % 2])
            ))
        }
        rx.enqueueInboundRTP(makeInbound(
            ssrc: 0x2222,
            participantID: 2,
            trackID: 2,
            receiverID: 2,
            sessionID: "sess-keep",
            data: makeRTPBytes(seq: 0, ts: 0, ssrc: 0x2222, payload: frames[0])
        ))
        rx.dropReceiver(sessionID: "sess-muted")
        let drained = expectation(description: "inbound queue drained")
        rx.workQueue.async { drained.fulfill() }
        wait(for: [drained], timeout: 2.0)
        // Wait for any rescheduled drain batches too.
        let flushed = expectation(description: "stats flushed")
        rx.workQueue.asyncAfter(deadline: .now() + .milliseconds(30)) { flushed.fulfill() }
        wait(for: [flushed], timeout: 2.0)
        rx.flushStatsSnapshot()
        let ids = rx.qst1Snapshot().0.map(\.trackID)
        XCTAssertEqual(ids, [2], "Muted session packets past batch size must not recreate receiver")
    }

    func testInterruptionBeganZeroesLevelsAndAppWasSuspendedDoesNotFreeze() throws {
        #if os(iOS)
        let audio = AudioEngine()
        audio.managesAudioSession = false
        let sink = PacketSink()
        configureTx(audio, ssrc: 0x7777, red: false, rtx: false, sink: sink)
        audio.workQueue.sync {
            audio.started = true
            audio.captureEnabled = false
            audio.sessionGen = 9
            audio.startEngine = { _ in }
            fillSine(&audio.encodeScratch, frameIndex: 0, amplitude: 0.5)
            audio.encodeFrame()
            XCTAssertGreaterThan(audio.levels.tx, 0.05)

            // appWasSuspended must NOT freeze interrupted = true and recovers the engine.
            audio.handleInterruption(began: true, wasSuspended: true, expectedGen: 9)
            XCTAssertFalse(audio.interrupted)
            XCTAssertTrue(audio.started)

            // Real interruption zeroes levels and sets interrupted = true.
            let activeGen = audio.sessionGen
            fillSine(&audio.encodeScratch, frameIndex: 1, amplitude: 0.5)
            audio.encodeFrame()
            XCTAssertGreaterThan(audio.levels.tx, 0.05)
            audio.handleInterruption(began: true, wasSuspended: false, expectedGen: activeGen)
            XCTAssertTrue(audio.interrupted)
            XCTAssertEqual(audio.levels, .zero)
        }
        #else
        throw XCTSkip("iOS-only interruption test")
        #endif
    }

    func testRestartPreservesCaptureClockAcrossPause() throws {
        #if os(iOS)
        let tx = AudioEngine()
        defer { tx.stop() }
        let sink = PacketSink()
        let clock = TestClock(1_000)
        configureTx(tx, ssrc: 0x8888, red: false, rtx: false, sink: sink)
        tx.workQueue.sync {
            tx.nowMsProvider = { clock.get() }
            tx.startEngine = { _ in }
            fillSine(&tx.encodeScratch, frameIndex: 0)
            tx.encodeFrame()

            // Simulate temporary restart across a 200 ms pause.
            tx.stopLocked(deactivateSession: false, preserveReceivers: true, cancelRetries: true)
            clock.set(1_200)
            try? tx.startLocked(
                ssrc: 0x8888,
                payloadType: AudioEngine.defaultPayloadType,
                preserveClock: true,
                preserveReceivers: true,
                reconfigureSession: false,
                captureEnabled: true,
                onRTP: { sink.append($0); return true }
            )
            fillSine(&tx.encodeScratch, frameIndex: 1)
            tx.encodeFrame()
        }
        let packets = sink.all().compactMap(parseRTP)
        XCTAssertEqual(packets.count, 2)
        guard packets.count == 2 else { return }
        XCTAssertEqual(packets[1].ts &- packets[0].ts, 9600, "RTP timestamp must advance across temporary restart pause")
        #else
        throw XCTSkip("iOS-only restart test")
        #endif
    }

    func testMediaServicesWereResetWhileInterruptedDefersRestartUntilEnded() throws {
        #if os(iOS)
        // Case 1: Interruption still active (immediate restart throws); defers cleanly until .ended without failing.
        let audio = AudioEngine()
        defer { audio.stop() }
        audio.managesAudioSession = false
        let startCount = TestClock(0)
        let failureCalled = BoolBox(false)
        let stillInterrupted = BoolBox(true)
        audio.onEngineFailure = { _ in failureCalled.set(true) }
        audio.workQueue.sync {
            audio.started = true
            audio.captureEnabled = false
            audio.interrupted = true
            audio.sessionGen = 4
            audio.restartRetryDelaysMs = []
            audio.onRTP = { _ in true }
            audio.startEngine = { _ in
                startCount.set(startCount.get() + 1)
                if stillInterrupted.get() {
                    throw NSError(domain: "AudioTest", code: -1)
                }
            }

            audio.handleMediaServicesWereReset(expectedGen: 4)
            XCTAssertTrue(audio.started, "Reset while interrupted must keep started for .ended recovery")
            XCTAssertTrue(audio.interrupted)
            XCTAssertTrue(audio.pendingConfigChange)
            XCTAssertEqual(startCount.get(), 1, "Reset tries a single immediate restart")
            XCTAssertFalse(failureCalled.get(), "Failed probe while interrupted must not report engine failure")
            let genAfterReset = audio.sessionGen
            XCTAssertNotEqual(genAfterReset, 4)

            stillInterrupted.set(false)
            audio.handleInterruption(began: false, expectedGen: genAfterReset)
            XCTAssertTrue(audio.started)
            XCTAssertFalse(audio.interrupted)
            XCTAssertFalse(audio.pendingConfigChange)
            XCTAssertEqual(startCount.get(), 2, "Interruption ended must restart reset engine")
        }

        // Case 2: Reset cleared interruption without sending .ended; immediate restart succeeds.
        let recovered = AudioEngine()
        defer { recovered.stop() }
        recovered.managesAudioSession = false
        let recoveredStarts = TestClock(0)
        recovered.workQueue.sync {
            recovered.started = true
            recovered.captureEnabled = false
            recovered.interrupted = true
            recovered.sessionGen = 9
            recovered.restartRetryDelaysMs = []
            recovered.onRTP = { _ in true }
            recovered.startEngine = { _ in recoveredStarts.set(recoveredStarts.get() + 1) }

            recovered.handleMediaServicesWereReset(expectedGen: 9)
            XCTAssertTrue(recovered.started)
            XCTAssertFalse(recovered.interrupted)
            XCTAssertFalse(recovered.pendingConfigChange)
            XCTAssertEqual(recoveredStarts.get(), 1)
        }

        // Deferred reset while interrupted fails to start, then recovers on pre-reset .ended.
        let deferred = AudioEngine()
        deferred.managesAudioSession = false
        let shouldFail = TestClock(1)
        let deferredStarts = TestClock(0)
        deferred.workQueue.sync {
            deferred.started = true
            deferred.interrupted = true
            deferred.sessionGen = 12
            deferred.captureEnabled = false
            deferred.onRTP = { _ in true }
            deferred.startEngine = { _ in
                if shouldFail.get() != 0 {
                    throw PiccoloError.audioStartFailed("transient reset failure")
                }
                deferredStarts.set(deferredStarts.get() + 1)
            }

            deferred.handleMediaServicesWereReset(expectedGen: 12)
            XCTAssertTrue(deferred.started)
            XCTAssertTrue(deferred.interrupted)
            XCTAssertTrue(deferred.pendingConfigChange)

            shouldFail.set(0)
            deferred.handleInterruption(began: false, expectedGen: 12)
            XCTAssertTrue(deferred.started)
            XCTAssertFalse(deferred.interrupted)
            XCTAssertFalse(deferred.pendingConfigChange)
            XCTAssertEqual(deferredStarts.get(), 1)
        }
        #else
        throw XCTSkip("iOS-only media services reset test")
        #endif
    }

    func testInterruptionEndedIgnoredWhenNotInterrupted() throws {
        #if os(iOS)
        let audio = AudioEngine()
        audio.managesAudioSession = false
        let startCount = TestClock(0)
        audio.workQueue.sync {
            audio.started = true
            audio.interrupted = false
            audio.sessionGen = 5
            audio.startEngine = { _ in startCount.set(startCount.get() + 1) }
            let samples = [Float](repeating: 0.25, count: 160)
            _ = samples.withUnsafeBufferPointer { audio.playoutRing.write(from: $0.baseAddress!, count: $0.count) }

            audio.handleInterruption(began: false, expectedGen: 5)
            XCTAssertEqual(audio.playoutRing.available(), 160, "Spurious interruption ended must not reset playout ring")
            XCTAssertEqual(startCount.get(), 0)
        }
        #else
        throw XCTSkip("iOS-only interruption test")
        #endif
    }

    func testHasAudioHardwareChangedDetectsPortUIDSwapAndBufferDurationChange() throws {
        #if os(iOS)
        let audio = AudioEngine()
        audio.managesAudioSession = false
        let session = AVAudioSession.sharedInstance()
        audio.workQueue.sync {
            audio.captureEnabled = false
            audio.lastRouteSnapshot = audio.currentRoute
            audio.lastIOBufferDuration = session.ioBufferDuration
            audio.lastInputPortUID = session.currentRoute.inputs.first?.uid
            audio.lastOutputPortUID = session.currentRoute.outputs.first?.uid
            audio.lastOutputSampleRate = 48_000
            audio.lastOutputChannels = 2

            audio.lastOutputPortUID = "different-headset-uid"
            XCTAssertTrue(audio.hasAudioHardwareChanged(), "Same route type with different output port UID must trigger reconfigure")
            audio.lastOutputPortUID = session.currentRoute.outputs.first?.uid

            audio.lastIOBufferDuration = session.ioBufferDuration + 0.01
            XCTAssertTrue(audio.hasAudioHardwareChanged(), "IO buffer duration change must trigger reconfigure")
        }
        #else
        throw XCTSkip("iOS-only hardware change test")
        #endif
    }

    func testRouteChangeNewDeviceAvailableClearsPinnedEarpiece() throws {
        #if os(iOS)
        let audio = AudioEngine()
        audio.managesAudioSession = true
        audio.workQueue.sync {
            audio.preferredRoute = .earpiece
            audio.handleRouteChange(reason: .categoryChange)
            XCTAssertEqual(audio.preferredRoute, .earpiece)

            audio.handleRouteChange(reason: .newDeviceAvailable)
            XCTAssertNil(audio.preferredRoute, "New device available must clear pinned earpiece route")

            audio.preferredRoute = .speaker
            audio.handleRouteChange(reason: .newDeviceAvailable)
            XCTAssertEqual(audio.preferredRoute, .speaker)
        }
        #else
        throw XCTSkip("iOS-only route change test")
        #endif
    }

    func testFloatRingUnderflowCountTracksShortReadsAndResets() {
        let ring = AudioEngine.FloatRing(capacity: 1024)
        let samples: [Float] = [1, 2, 3, 4]
        samples.withUnsafeBufferPointer { src in
            XCTAssertEqual(ring.write(from: src.baseAddress!, count: src.count), 4)
        }
        var out = [Float](repeating: 0, count: 8)
        out.withUnsafeMutableBufferPointer { dst in
            XCTAssertEqual(ring.read(into: dst.baseAddress!, count: 8), 4)
            XCTAssertEqual(ring.read(into: dst.baseAddress!, count: 4), 0)
        }
        XCTAssertEqual(ring.takeUnderflowCount(), 2)
        XCTAssertEqual(ring.takeUnderflowCount(), 0)
        samples.withUnsafeBufferPointer { src in
            XCTAssertEqual(ring.write(from: src.baseAddress!, count: src.count), 4)
        }
        out.withUnsafeMutableBufferPointer { dst in
            XCTAssertEqual(ring.read(into: dst.baseAddress!, count: 4), 4)
        }
        XCTAssertEqual(ring.takeUnderflowCount(), 0)
    }

    func testPreserveReceiversRestartRetainsPlayoutRingSamples() throws {
        let audio = AudioEngine()
        audio.workQueue.sync {
            let pcm = [Float](repeating: 0.25, count: AudioEngine.frameSamples)
            pcm.withUnsafeBufferPointer { src in
                XCTAssertEqual(audio.playoutRing.write(from: src.baseAddress!, count: pcm.count), pcm.count)
            }
            audio.stopLocked(deactivateSession: false, preserveReceivers: true, cancelRetries: true)
            XCTAssertEqual(audio.playoutRing.available(), AudioEngine.frameSamples)
            audio.stopLocked(deactivateSession: false, preserveReceivers: false, cancelRetries: true)
            XCTAssertEqual(audio.playoutRing.available(), 0)
        }
    }

    func testAudioLevelHandlerReportsLocalAndRemoteAndDisablesOnNil() throws {
        let audio = AudioEngine()
        let clock = TestClock(100)
        audio.nowMsProvider = { clock.get() }
        let exp = expectation(description: "received local audio level")
        let expMute = expectation(description: "received trailing zero on mute")
        final class LevelBox: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var batches: [[ParticipantAudioLevel]] = []
            func append(_ b: [ParticipantAudioLevel]) {
                os_unfair_lock_lock(&lock)
                batches.append(b)
                os_unfair_lock_unlock(&lock)
            }
            func all() -> [[ParticipantAudioLevel]] {
                os_unfair_lock_lock(&lock)
                defer { os_unfair_lock_unlock(&lock) }
                return batches
            }
        }
        let box = LevelBox()
        let fulfilledActive = BoolBox(false)
        let fulfilledZero = BoolBox(false)
        audio.setAudioLevelHandler(intervalMs: 100) { levels in
            box.append(levels)
            if !fulfilledActive.get(), levels.contains(where: { $0.isLocal && $0.level > 0 }) {
                fulfilledActive.set(true)
                exp.fulfill()
            } else if fulfilledActive.get(), !fulfilledZero.get(),
                      levels.contains(where: { $0.isLocal && $0.level == 0 && !$0.isSpeaking }) {
                fulfilledZero.set(true)
                expMute.fulfill()
            }
        }
        audio.workQueue.sync {
            audio.sendSSRC = 0x1234
            audio.sendPT = 111
            audio.captureEnabled = true
            audio.onRTP = { _ in true }
            XCTAssertTrue(audio.syncTxConfig(preserveClock: false))
            for i in 0..<AudioEngine.frameSamples {
                audio.encodeScratch[i] = 0.5
            }
            audio.encodeFrame()
            audio.pollAudioLevelsLocked(nowMs: 100)
        }
        wait(for: [exp], timeout: 2.0)

        audio.setMuted(true)
        audio.workQueue.sync {
            audio.pollAudioLevelsLocked(nowMs: 200)
        }
        wait(for: [expMute], timeout: 2.0)

        let countBeforeClear = box.all().count
        audio.setAudioLevelHandler(nil)
        audio.workQueue.sync {
            for i in 0..<AudioEngine.frameSamples {
                audio.encodeScratch[i] = 0.5
            }
            audio.encodeFrame()
            audio.pollAudioLevelsLocked(nowMs: 400)
        }
        Thread.sleep(forTimeInterval: 0.05)
        XCTAssertEqual(box.all().count, countBeforeClear)
    }

    func testAudioLevelCoalescingPreservesTrailingZeroWhileBusy() throws {
        let audio = AudioEngine()
        let entered = expectation(description: "first callback entered")
        let release = DispatchSemaphore(value: 0)
        let gotSecond = expectation(description: "second coalesced callback received")
        final class State: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var callCount = 0
            var secondBatch: [ParticipantAudioLevel] = []
            func record(_ b: [ParticipantAudioLevel]) -> Int {
                os_unfair_lock_lock(&lock)
                defer { os_unfair_lock_unlock(&lock) }
                callCount += 1
                if callCount == 2 { secondBatch = b }
                return callCount
            }
            var captured: [ParticipantAudioLevel] {
                os_unfair_lock_lock(&lock)
                defer { os_unfair_lock_unlock(&lock) }
                return secondBatch
            }
        }
        let state = State()
        audio.setAudioLevelHandler(intervalMs: 100) { batch in
            let n = state.record(batch)
            if n == 1 {
                entered.fulfill()
                release.wait()
            } else if n == 2 {
                gotSecond.fulfill()
            }
        }
        audio.workQueue.sync {
            audio.sendSSRC = 0x1234
            audio.sendPT = 111
            audio.captureEnabled = true
            audio.onRTP = { _ in true }
            XCTAssertTrue(audio.syncTxConfig(preserveClock: false))
            for i in 0..<AudioEngine.frameSamples {
                audio.encodeScratch[i] = 0.5
            }
            audio.encodeFrame()
            audio.pollAudioLevelsLocked(nowMs: 100, force: true)
        }
        wait(for: [entered], timeout: 5.0)

        // While the handler is blocked, enqueue local trailing zero and a later remote update.
        audio.workQueue.sync {
            audio.setMuted(true)
            audio.pollAudioLevelsLocked(nowMs: 200, force: true)
        }
        audio.workQueue.sync {
            var pkt = [UInt8](repeating: 0, count: 24)
            pkt[0] = 0x90; pkt[1] = 111; pkt[3] = 1
            pkt[11] = 0x55
            pkt[12] = 0xBE; pkt[13] = 0xDE; pkt[15] = 1
            pkt[16] = 0x10; pkt[17] = 0x80 | 8
            pkt[20] = 0x68; pkt[21] = 1
            let inbound = InboundRTPPacket(
                generation: 1, ssrc: 0x55, payloadType: 111, participantID: 7, trackID: 2,
                receiverID: 7, layerIndex: 0, trackType: .audio, codec: .opus,
                isRTX: false, isRED: false, publisherSessionID: "peer-coal", data: Data(pkt)
            )
            audio.handleInboundRTP(inbound)
            audio.pollAudioLevelsLocked(nowMs: 300, force: true)
        }
        release.signal()
        wait(for: [gotSecond], timeout: 5.0)
        let merged = state.captured
        XCTAssertTrue(merged.contains(where: { $0.isLocal && $0.level == 0 && !$0.isSpeaking }))
        XCTAssertTrue(merged.contains(where: { !$0.isLocal && $0.participantID == 7 && $0.level > 0 }))
        audio.setAudioLevelHandler(nil)
    }

    func testAudioLevelConcurrentToggleEndsDisabledThenReenables() async throws {
        let audio = AudioEngine()
        final class Counter: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var count = 0
            func inc() {
                os_unfair_lock_lock(&lock)
                count += 1
                os_unfair_lock_unlock(&lock)
            }
            var value: Int {
                os_unfair_lock_lock(&lock)
                defer { os_unfair_lock_unlock(&lock) }
                return count
            }
        }
        let staleCounter = Counter()
        await withTaskGroup(of: Void.self) { group in
            for i in 0..<8 {
                group.addTask {
                    for j in 0..<25 {
                        if (i + j) % 2 == 0 {
                            audio.setAudioLevelHandler(intervalMs: 50) { _ in
                                staleCounter.inc()
                            }
                        } else {
                            audio.setAudioLevelHandler(intervalMs: 0, nil)
                        }
                    }
                }
            }
        }
        audio.setAudioLevelHandler(intervalMs: 0, nil)
        audio.workQueue.sync {
            audio.sendSSRC = 0x5678
            audio.sendPT = 111
            audio.captureEnabled = true
            audio.onRTP = { _ in true }
            XCTAssertTrue(audio.syncTxConfig(preserveClock: false))
            for i in 0..<AudioEngine.frameSamples {
                audio.encodeScratch[i] = 0.5
            }
            audio.encodeFrame()
            audio.pollAudioLevelsLocked(nowMs: 100, force: true)
        }
        let before = staleCounter.value
        let gotLevel = expectation(description: "re-enabled handler receives level")
        audio.setAudioLevelHandler(intervalMs: 20) { levels in
            if levels.contains(where: { $0.isLocal && $0.level > 0 }) {
                gotLevel.fulfill()
            }
        }
        audio.workQueue.sync {
            for i in 0..<AudioEngine.frameSamples {
                audio.encodeScratch[i] = 0.5
            }
            audio.encodeFrame()
            audio.pollAudioLevelsLocked(nowMs: 200, force: true)
        }
        await fulfillment(of: [gotLevel], timeout: 2.0)
        XCTAssertEqual(staleCounter.value, before)
        audio.setAudioLevelHandler(intervalMs: 0, nil)
    }

    func testAudioLevelInterruptionEmitsTrailingZeros() throws {
        let audio = AudioEngine()
        final class ZeroBox: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var sawLocalZero = false
            var sawRemoteZero = false
            func record(_ batch: [ParticipantAudioLevel]) {
                os_unfair_lock_lock(&lock)
                for lv in batch {
                    if lv.isLocal && lv.level == 0 && !lv.isSpeaking { sawLocalZero = true }
                    if !lv.isLocal && lv.participantID == 12 && lv.level == 0 && !lv.isSpeaking { sawRemoteZero = true }
                }
                os_unfair_lock_unlock(&lock)
            }
            var both: Bool {
                os_unfair_lock_lock(&lock)
                defer { os_unfair_lock_unlock(&lock) }
                return sawLocalZero && sawRemoteZero
            }
        }
        let gotZeros = expectation(description: "interruption emits trailing zeros")
        let box = ZeroBox()
        audio.setAudioLevelHandler(intervalMs: 100) { batch in
            box.record(batch)
            if box.both { gotZeros.fulfill() }
        }
        audio.workQueue.sync {
            audio.started = true
            audio.sendSSRC = 0x4321
            audio.sendPT = 111
            audio.captureEnabled = true
            audio.onRTP = { _ in true }
            XCTAssertTrue(audio.syncTxConfig(preserveClock: false))
            for i in 0..<AudioEngine.frameSamples {
                audio.encodeScratch[i] = 0.5
            }
            audio.encodeFrame()
            var pkt = [UInt8](repeating: 0, count: 24)
            pkt[0] = 0x90; pkt[1] = 111; pkt[3] = 1
            pkt[11] = 0x77
            pkt[12] = 0xBE; pkt[13] = 0xDE; pkt[15] = 1
            pkt[16] = 0x10; pkt[17] = 0x80 | 5
            pkt[20] = 0x68; pkt[21] = 1
            let inbound = InboundRTPPacket(
                generation: 1, ssrc: 0x77, payloadType: 111, participantID: 12, trackID: 4,
                receiverID: 12, layerIndex: 0, trackType: .audio, codec: .opus,
                isRTX: false, isRED: false, publisherSessionID: "peer-int", data: Data(pkt)
            )
            audio.handleInboundRTP(inbound)
            audio.pollAudioLevelsLocked(nowMs: 100, force: true)
            audio.handleInterruption(began: true, expectedGen: audio.sessionGen)
        }
        wait(for: [gotZeros], timeout: 2.0)
        audio.setAudioLevelHandler(intervalMs: 0, nil)
    }

    func testUnfairLockConcurrentContentionAndRethrows() {
        final class Counter: @unchecked Sendable {
            let lock = UnfairLock()
            var value = 0
        }
        let counter = Counter()
        let group = DispatchGroup()
        let q = DispatchQueue(label: "test.unfairlock", attributes: .concurrent)
        for _ in 0..<8 {
            group.enter()
            q.async {
                for _ in 0..<2_000 {
                    counter.lock.withLock { counter.value += 1 }
                }
                group.leave()
            }
        }
        XCTAssertEqual(group.wait(timeout: .now() + 5.0), .success)
        XCTAssertEqual(counter.lock.withLock { counter.value }, 16_000)

        enum Boom: Error { case fail }
        XCTAssertThrowsError(try counter.lock.withLock { throw Boom.fail })
        // Must unlock after throw so subsequent lock acquisition succeeds without deadlock.
        XCTAssertEqual(counter.lock.withLock { counter.value }, 16_000)
    }

    func testAttemptResumeFromInterruptionChecksPendingConfigChangeOnRetry() throws {
        #if os(iOS)
        let audio = AudioEngine()
        audio.managesAudioSession = true
        let attempts = IntBoxForTest()
        let restarted = expectation(description: "retry honored pendingConfigChange via restartLocked")
        audio.workQueue.sync {
            let session = AVAudioSession.sharedInstance()
            audio.started = true
            audio.interrupted = true
            audio.pendingConfigChange = false
            audio.captureEnabled = false
            audio.sessionGen = 5
            audio.sendSSRC = 0x5555
            audio.sendPT = 111
            audio.onRTP = { _ in true }
            // Match current hardware snapshot so attempt 0 enters attemptResumeFromInterruption
            // instead of restarting immediately.
            audio.lastRouteSnapshot = audio.currentRoute
            audio.lastIOBufferDuration = session.ioBufferDuration
            audio.lastInputPortUID = session.currentRoute.inputs.first?.uid
            audio.lastOutputPortUID = session.currentRoute.outputs.first?.uid
            let tempEngine = AVAudioEngine()
            let outFmt = tempEngine.outputNode.outputFormat(forBus: 0)
            audio.lastOutputSampleRate = outFmt.sampleRate
            audio.lastOutputChannels = outFmt.channelCount
            audio.restartRetryDelaysMs = [5]
            audio.activateSession = {
                let n = attempts.incrementAndGet()
                if n == 1 {
                    audio.pendingConfigChange = true
                    throw PiccoloError.audioStartFailed("session busy")
                }
            }
            audio.startEngine = { _ in
                restarted.fulfill()
            }
            audio.handleInterruption(began: false, expectedGen: 5)
            XCTAssertTrue(audio.started)
            XCTAssertTrue(audio.interrupted)
            XCTAssertTrue(audio.pendingConfigChange)
            XCTAssertEqual(audio.sessionGen, 5)
        }
        wait(for: [restarted], timeout: 2.0)
        audio.workQueue.sync {
            // restartLocked cleared pendingConfigChange, bumped sessionGen past 5, and resumed cleanly.
            XCTAssertTrue(audio.started)
            XCTAssertFalse(audio.interrupted)
            XCTAssertFalse(audio.pendingConfigChange)
            XCTAssertGreaterThan(audio.sessionGen, 5)
        }
        // Only attempt 0 ran activateSession; retry took restartLocked directly.
        XCTAssertEqual(attempts.get(), 1)
        audio.stop()
        #else
        throw XCTSkip("AVAudioSession interruption handling is iOS-only")
        #endif
    }

    func testInterruptionDuringRestartRetrySuspendsAndResumesCleanly() throws {
        #if os(iOS)
        let audio = AudioEngine()
        audio.managesAudioSession = true
        let shouldFail = BoolBoxForTest(true)
        let failCount = IntBoxForTest()
        let startSucceeded = expectation(description: "resumed after interruption ended")
        audio.onEngineFailure = { _ in failCount.increment() }
        audio.workQueue.sync {
            audio.started = true
            audio.sessionGen = 10
            audio.sendSSRC = 0x1234
            audio.sendPT = 111
            audio.captureEnabled = false
            audio.onRTP = { _ in true }
            audio.restartRetryDelaysMs = [200, 200, 200]
            audio.activateSession = {
                if shouldFail.get() {
                    throw PiccoloError.audioStartFailed("interrupted before notification")
                }
            }
            audio.startEngine = { _ in
                if shouldFail.get() {
                    throw PiccoloError.audioStartFailed("interrupted before notification")
                }
                startSucceeded.fulfill()
            }
            audio.restartLocked(reconfigureSession: true)
            XCTAssertTrue(audio.restarting)
            XCTAssertFalse(audio.started)
        }

        // Real AVAudioSession interruption .began must be received by live observers during retry window.
        NotificationCenter.default.post(
            name: AVAudioSession.interruptionNotification,
            object: nil,
            userInfo: [AVAudioSessionInterruptionTypeKey: AVAudioSession.InterruptionType.began.rawValue]
        )
        let enteredInterrupted = expectation(description: "entered interrupted state during restart retry")
        DispatchQueue.global().async {
            let deadline = Date().addingTimeInterval(3.0)
            while Date() < deadline {
                let ok = audio.workQueue.sync { audio.started && audio.interrupted && !audio.restarting && audio.pendingConfigChange }
                if ok {
                    enteredInterrupted.fulfill()
                    return
                }
                Thread.sleep(forTimeInterval: 0.005)
            }
        }
        wait(for: [enteredInterrupted], timeout: 5.0)

        // Wait past the original retry budget (3 * 200ms = 600ms) to prove retries were cancelled.
        let stayAlive = expectation(description: "did not exhaust retries while interrupted")
        DispatchQueue.global().asyncAfter(deadline: .now() + 0.7) {
            stayAlive.fulfill()
        }
        wait(for: [stayAlive], timeout: 2.0)
        XCTAssertEqual(failCount.get(), 0)

        // Now interruption ends and session activates cleanly.
        shouldFail.set(false)
        NotificationCenter.default.post(
            name: AVAudioSession.interruptionNotification,
            object: nil,
            userInfo: [AVAudioSessionInterruptionTypeKey: AVAudioSession.InterruptionType.ended.rawValue]
        )
        wait(for: [startSucceeded], timeout: 5.0)
        audio.workQueue.sync {
            XCTAssertTrue(audio.started)
            XCTAssertFalse(audio.interrupted)
            XCTAssertFalse(audio.restarting)
            XCTAssertFalse(audio.pendingConfigChange)
        }
        XCTAssertEqual(failCount.get(), 0)
        audio.stop()
        #else
        throw XCTSkip("AVAudioSession interruption handling is iOS-only")
        #endif
    }

    func testSetEchoCancellationAndUpgradeWhileInterruptedDeferToEnded() throws {
        #if os(iOS)
        // setEchoCancellation during interruption must defer instead of calling restartLocked.
        let audioA = AudioEngine()
        let failA = IntBoxForTest()
        audioA.onEngineFailure = { _ in failA.increment() }
        audioA.workQueue.sync {
            audioA.started = true
            audioA.captureEnabled = true
            audioA.interrupted = true
            audioA.pendingConfigChange = false
            audioA.sessionGen = 21
            audioA.onRTP = { _ in true }
        }
        audioA.setEchoCancellation(false)
        audioA.workQueue.sync {
            XCTAssertTrue(audioA.started)
            XCTAssertTrue(audioA.interrupted)
            XCTAssertTrue(audioA.pendingConfigChange)
            XCTAssertEqual(audioA.sessionGen, 21)
        }
        XCTAssertEqual(failA.get(), 0)

        // Playout-to-capture start() upgrade during interruption must preserve interrupted state.
        let audioB = AudioEngine()
        audioB.workQueue.sync {
            audioB.started = true
            audioB.captureEnabled = false
            audioB.interrupted = true
            audioB.pendingConfigChange = false
            audioB.sendSSRC = 1
            audioB.sendPT = 111
            audioB.sessionGen = 31
        }
        try audioB.start(ssrc: 0xBEEF, payloadType: 111, captureEnabled: true, onRTP: { _ in true })
        audioB.workQueue.sync {
            XCTAssertTrue(audioB.started)
            XCTAssertTrue(audioB.interrupted)
            XCTAssertTrue(audioB.captureEnabled)
            XCTAssertEqual(audioB.sendSSRC, 0xBEEF)
            XCTAssertEqual(audioB.sendPT, 111)
            XCTAssertTrue(audioB.pendingConfigChange)
            XCTAssertEqual(audioB.sessionGen, 31)
            XCTAssertNotNil(audioB.onRTP)
        }
        audioA.stop()
        audioB.stop()
        #else
        throw XCTSkip("AVAudioSession interruption handling is iOS-only")
        #endif
    }
}

private final class IntBoxForTest: @unchecked Sendable {
    private let lock = UnfairLock()
    private var value = 0
    func increment() { lock.withLock { value += 1 } }
    func incrementAndGet() -> Int {
        lock.withLock {
            value += 1
            return value
        }
    }
    func get() -> Int { lock.withLock { value } }
}

private final class BoolBoxForTest: @unchecked Sendable {
    private let lock = UnfairLock()
    private var value: Bool
    init(_ value: Bool) { self.value = value }
    func get() -> Bool { lock.withLock { value } }
    func set(_ newValue: Bool) { lock.withLock { value = newValue } }
}
