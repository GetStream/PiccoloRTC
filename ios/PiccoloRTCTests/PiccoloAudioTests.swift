import XCTest
import PiccoloOpusCore
import QuicAudioSignalCore
@testable import PiccoloRTC

final class AudioEngineTests: XCTestCase {
    private func encodeSineOpusFrames(
        count: Int,
        freqHz: Double = 440.0,
        amplitude: Float = 0.5,
        bitrateBps: Int32 = 24_000,
        dtx: Bool = true
    ) throws -> [[UInt8]] {
        guard let enc = AudioEngine.makeOpusEncoder(bitrateBps: bitrateBps) else {
            XCTFail("qa_opus_encoder_create returned nil")
            return []
        }
        defer { qa_opus_encoder_destroy(enc) }
        XCTAssertEqual(qa_opus_encoder_set_dtx(enc, dtx ? 1 : 0), 0)

        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        var outBuf = [UInt8](repeating: 0, count: AudioEngine.maxOpusFrameBytes)
        var frames: [[UInt8]] = []
        frames.reserveCapacity(count)

        for frameIdx in 0..<count {
            let base = frameIdx * AudioEngine.frameSamples
            for i in 0..<AudioEngine.frameSamples {
                let t = Double(base + i) / AudioEngine.sampleRate
                pcm[i] = amplitude * Float(sin(2.0 * .pi * freqHz * t))
            }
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

    private func rms(_ samples: [Float]) -> Float {
        guard !samples.isEmpty else { return 0 }
        let sumSq = samples.reduce(0.0) { $0 + Double($1) * Double($1) }
        return Float(sqrt(sumSq / Double(samples.count)))
    }

    private func makeReceiver() throws -> AudioEngine.ReceiverState {
        guard let rx = AudioEngine.ReceiverState(
            receiverID: 1, participantID: 2, ssrc: 0x11223344, trackID: 10, sourceEpoch: 1
        ) else {
            XCTFail("ReceiverState creation with bundled libopus failed")
            throw PiccoloError.audioStartFailed("decoder unavailable")
        }
        return rx
    }

    // MARK: - Bundled libopus encode -> decode roundtrip, PLC, LBRR FEC, and DTX

    func testOpusEncodeDecodeRoundtrip() throws {
        let opusFrames = try encodeSineOpusFrames(count: 10)
        let rx = try makeReceiver()
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        var maxRMS: Float = 0

        for (i, payload) in opusFrames.enumerated() {
            rx.insert(extSeq: Int64(i), ts: UInt32(i * AudioEngine.frameSamples), payload: payload, isRecovered: false, nowMs: UInt64(i * 20))
        }
        for i in 0..<opusFrames.count {
            let ok = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
            XCTAssertTrue(ok, "frame \(i) should decode cleanly")
            XCTAssertTrue(pcm.allSatisfy { $0.isFinite && abs($0) <= 2.0 })
            maxRMS = max(maxRMS, rms(pcm))
        }
        XCTAssertGreaterThan(maxRMS, 0.1, "Decoded 440 Hz sine must retain audible RMS energy")
        XCTAssertEqual(rx.playedMs, 200)
        XCTAssertEqual(rx.concealedMs, 0)
        XCTAssertEqual(rx.packetsLost, 0)
        XCTAssertEqual(rx.underruns, 0)
    }

    // MARK: - I4: Jitter-buffer overflow advances nextPlayTS without artificial 300 ms loss

    func testJitterBufferOverflowAdvancesNextPlayTSWithoutArtificialLoss() throws {
        let opusFrames = try encodeSineOpusFrames(count: 12)
        let rx = try makeReceiver()

        // Insert 12 frames before any popNextFrame (maxJitterFrames = 10 -> evicts ts=0 and ts=960).
        for (i, payload) in opusFrames.enumerated() {
            rx.insert(
                extSeq: Int64(i),
                ts: UInt32(i * AudioEngine.frameSamples),
                payload: payload,
                isRecovered: false,
                nowMs: UInt64(i * 20)
            )
        }

        XCTAssertEqual(rx.jitter.count, 10)
        XCTAssertEqual(rx.nextPlayTS, UInt32(2 * AudioEngine.frameSamples), "nextPlayTS must advance past evicted frames to earliest retained timestamp")
        XCTAssertEqual(rx.packetsLost, 2, "Only the 2 evicted frames should be counted as lost")
        XCTAssertEqual(rx.underruns, 0)
        XCTAssertEqual(rx.concealedMs, 0)

        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        for i in 0..<10 {
            let ok = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
            XCTAssertTrue(ok, "Retained frame \(i) must decode immediately with zero artificial loss")
        }
        XCTAssertEqual(rx.playedMs, 200)
        XCTAssertEqual(rx.concealedMs, 0)
        XCTAssertEqual(rx.underruns, 0)
        XCTAssertEqual(rx.packetsLost, 2)
    }

    func testJitterBufferOverflowWithExistingGapAccountsSkippedIntervalsOnce() throws {
        let opusFrames = try encodeSineOpusFrames(count: 12)
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)

        // Start playback at ts=0 by inserting ts=0 and ts=960, then immediately pop ts=0
        // so nextPlayTS=960. Insert 10 future frames [1920..10560] (gap at 960), then trigger
        // overflow with 11520 -> evicts 1920, skipping both 960 and 1920 -> nextPlayTS=2880.
        rx.insert(extSeq: 0, ts: 0, payload: opusFrames[0], isRecovered: false, nowMs: 0)
        rx.insert(extSeq: 1, ts: frameTS, payload: opusFrames[1], isRecovered: false, nowMs: 20)
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        // Remove 960? Instead just advance past 960 via overflow after filling without 960.
        rx.removeJitterEntry(forKey: frameTS)

        for k in 2..<12 {
            rx.insert(extSeq: Int64(k), ts: UInt32(k) * frameTS, payload: opusFrames[k], isRecovered: false, nowMs: UInt64(k * 20))
        }
        // Now jitter has 10 frames [2..11] (nextPlayTS=960). Insert frame 12 -> evicts frame 2 (1920).
        rx.insert(extSeq: 12, ts: 12 * frameTS, payload: opusFrames[0], isRecovered: false, nowMs: 240)

        XCTAssertEqual(rx.nextPlayTS, 3 * frameTS)
        XCTAssertEqual(rx.packetsLost, 2, "Skipped gap (960) + evicted frame (1920) accounted once")
        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        XCTAssertEqual(rx.packetsLost, 2)
    }

    // MARK: - I11: Concealed intervals advance playedMs (concealed_ms <= played_ms)

    func testConcealedIntervalsAdvancePlayedMs() throws {
        let opusFrames = try encodeSineOpusFrames(count: 3)
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)

        // Frame 0 valid, frame 1 missing (no frame 2? Here frame 2 is valid so disable FEC by checking without adjacent packet).
        // Put frame 0 at ts=0, frame 2 at ts=2*frameTS (gap at 1*frameTS -> LBRR FEC or PLC), frame 3 corrupt.
        // Force a gap without an adjacent LBRR packet by using frames separated by 2 steps (ts=0, ts=3*frameTS).
        rx.insert(extSeq: 0, ts: 0, payload: opusFrames[0], isRecovered: false, nowMs: 0)
        rx.insert(extSeq: 3, ts: 3 * frameTS, payload: opusFrames[1], isRecovered: false, nowMs: 20)
        rx.insert(extSeq: 4, ts: 4 * frameTS, payload: [0xFF, 0xFF], isRecovered: false, nowMs: 40)

        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.playedMs, 20)
        XCTAssertEqual(rx.concealedMs, 0)

        // Missing frame 1 (frame 2 also missing, so PLC runs) -> advances BOTH playedMs and concealedMs.
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.playedMs, 40)
        XCTAssertEqual(rx.concealedMs, 20)
        XCTAssertLessThanOrEqual(rx.concealedMs, rx.playedMs)
        XCTAssertEqual(rx.packetsLost, 1)
        XCTAssertEqual(rx.underruns, 1)

        // Missing frame 2 (adjacent frame 3 is buffered; may recover via LBRR FEC or PLC).
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.playedMs, 60)
        XCTAssertLessThanOrEqual(rx.concealedMs, rx.playedMs)

        // Valid frame 3.
        let concealedBeforeValid = rx.concealedMs
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.playedMs, 80)
        XCTAssertEqual(rx.concealedMs, concealedBeforeValid)

        // Corrupt frame 4.
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.playedMs, 100)
        XCTAssertEqual(rx.concealedMs, concealedBeforeValid + 20)
        XCTAssertLessThanOrEqual(rx.concealedMs, rx.playedMs)

        // Starvation through 15 consecutive misses -> rebuffer, playedMs advances every tick.
        for _ in 0..<15 {
            _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
            XCTAssertLessThanOrEqual(rx.concealedMs, rx.playedMs)
        }
        XCTAssertNil(rx.nextPlayTS, "300 ms starvation must reset nextPlayTS for rebuffering")
        XCTAssertEqual(rx.concealedMs, concealedBeforeValid + 20, "Starvation may still turn out to be DTX or mute")

        // The next packet's sequence number shows all 15 frames were sent and lost.
        rx.insert(extSeq: 20, ts: 20 * frameTS, payload: opusFrames[2], isRecovered: false, nowMs: 420)
        XCTAssertEqual(rx.playedMs, 100 + 15 * 20)
        XCTAssertEqual(rx.concealedMs, concealedBeforeValid + 20 + 15 * 20)
    }

    func testOpusPLCRecoversNonZeroAudioAfterTone() throws {
        let opusFrames = try encodeSineOpusFrames(count: 8, freqHz: 440.0, amplitude: 0.5, dtx: false)
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)

        for i in 0..<6 {
            rx.insert(extSeq: Int64(i), ts: UInt32(i) * frameTS, payload: opusFrames[i], isRecovered: false, nowMs: UInt64(i * 20))
        }
        for _ in 0..<6 {
            XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        }
        // Frame 6 is missing with no frame 7 buffered -> native Opus PLC.
        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        XCTAssertTrue(pcm.allSatisfy { $0.isFinite && abs($0) <= 2.0 })
        XCTAssertGreaterThan(rms(pcm), 0.02, "Native Opus PLC must synthesize non-zero audio after tone")
        // Frame 7 arriving after the sequence gap confirms frame 6 was lost.
        rx.insert(extSeq: 7, ts: 7 * frameTS, payload: opusFrames[7], isRecovered: false, nowMs: 140)
        XCTAssertEqual(rx.concealedMs, 20)
        XCTAssertEqual(rx.playedMs, 140)
    }

    /// Plays frames 0 and 1, then runs dry for `misses` ticks.
    private func makeStarvedReceiver(misses: Int, frames: [[UInt8]]) throws -> AudioEngine.ReceiverState {
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        for i in 0..<2 {
            rx.insert(extSeq: Int64(i), ts: UInt32(i) * frameTS, payload: frames[i], isRecovered: false, nowMs: UInt64(i * 20))
        }
        for _ in 0..<(2 + misses) {
            _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        }
        return rx
    }

    func testUntransmittedSilenceIsNotCountedAsUnderruns() throws {
        let opusFrames = try encodeSineOpusFrames(count: 4, dtx: false)
        let frameTS = UInt32(AudioEngine.frameSamples)

        // Chrome sends nothing during DTX: seq stays contiguous while ts jumps. 12 ticks stays on
        // the timeline; 40 ticks also crosses the 300 ms rebuffer.
        for gap in [12, 40] {
            let rx = try makeStarvedReceiver(misses: gap, frames: opusFrames)
            // A RED copy of an already-played frame says nothing about the gap.
            rx.insert(extSeq: 1, ts: frameTS, payload: opusFrames[1], isRecovered: true, nowMs: 900)
            XCTAssertGreaterThan(rx.unsettledMisses, 0)
            rx.insert(extSeq: 2, ts: UInt32(2 + gap) * frameTS, payload: opusFrames[2], isRecovered: false, nowMs: 900)
            XCTAssertEqual(rx.unsettledMisses, 0)
            XCTAssertEqual(rx.underruns, 0, "gap \(gap)")
            XCTAssertEqual(rx.packetsLost, 0, "gap \(gap)")
            XCTAssertEqual(rx.concealedMs, 0, "gap \(gap)")
            XCTAssertEqual(rx.playedMs, 40, "gap \(gap)")
            XCTAssertEqual(rx.settledGlitchMs, 0, "gap \(gap)")
        }
    }

    func testStarvationIsCountedOnceNextPacketRevealsLossOrLateness() throws {
        let opusFrames = try encodeSineOpusFrames(count: 4, dtx: false)
        let frameTS = UInt32(AudioEngine.frameSamples)

        // Frames 2...5 were sent and lost.
        let lost = try makeStarvedReceiver(misses: 4, frames: opusFrames)
        lost.insert(extSeq: 6, ts: 6 * frameTS, payload: opusFrames[2], isRecovered: false, nowMs: 120)
        XCTAssertEqual(lost.underruns, 4)
        XCTAssertEqual(lost.packetsLost, 4)
        XCTAssertEqual(lost.concealedMs, 80)
        XCTAssertEqual(lost.settledGlitchMs, 80)

        // Frame 2 shows up after its slot and the two behind it already played out.
        let late = try makeStarvedReceiver(misses: 3, frames: opusFrames)
        late.insert(extSeq: 2, ts: 2 * frameTS, payload: opusFrames[2], isRecovered: false, nowMs: 120)
        XCTAssertEqual(late.underruns, 3)

        // Six empty slots, but only one sequence number is missing: one loss, the rest silence.
        let mixed = try makeStarvedReceiver(misses: 6, frames: opusFrames)
        mixed.insert(extSeq: 3, ts: 8 * frameTS, payload: opusFrames[2], isRecovered: false, nowMs: 160)
        XCTAssertEqual(mixed.underruns, 1)
        XCTAssertEqual(mixed.packetsLost, 1)
    }

    func testOpusInBandLBRRFECRecoversSingleFrameLoss() throws {
        // Default encoder has in-band FEC on and expected_loss_pct = 10 -> LBRR emitted automatically.
        let opusFrames = try encodeSineOpusFrames(count: 20, freqHz: 440.0, amplitude: 0.6, bitrateBps: 32_000, dtx: false)
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)

        // Stream frames 0..13 in real time (max 2 buffered), dropping frame 10 so frame 11 is
        // already buffered when frame 10 is popped.
        var recoveredRMS: Float = 0
        for i in 0..<14 {
            if i != 10 {
                rx.insert(extSeq: Int64(i), ts: UInt32(i) * frameTS, payload: opusFrames[i], isRecovered: false, nowMs: UInt64(i * 20))
            }
            if i >= 2 {
                let popIdx = i - 2
                let ok = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
                XCTAssertTrue(ok, "frame \(popIdx) should decode or recover")
                if popIdx == 10 {
                    recoveredRMS = rms(pcm)
                }
            }
        }
        XCTAssertGreaterThan(recoveredRMS, 0.05, "LBRR FEC must recover audible audio for lost frame 10")
        XCTAssertEqual(rx.packetsRecovered, 1, "Frame 10 should be recovered via LBRR FEC")
        XCTAssertEqual(rx.concealedMs, 0, "LBRR FEC recovery must not count as concealment")
        XCTAssertEqual(rx.packetsLost, 1)
    }

    func testOpusDTXToggleControlsSilencePackets() throws {
        guard let enc = AudioEngine.makeOpusEncoder(bitrateBps: 24_000) else {
            XCTFail("qa_opus_encoder_create returned nil")
            return
        }
        defer { qa_opus_encoder_destroy(enc) }

        let silence = [Float](repeating: 0, count: AudioEngine.frameSamples)
        var out = [UInt8](repeating: 0, count: AudioEngine.maxOpusFrameBytes)

        XCTAssertEqual(qa_opus_encoder_set_dtx(enc, 0), 0)
        var dtxOffSmall = 0
        for _ in 0..<60 {
            let n = silence.withUnsafeBufferPointer { s in
                out.withUnsafeMutableBufferPointer { o in
                    qa_opus_encode_float(enc, s.baseAddress, Int32(AudioEngine.frameSamples), o.baseAddress, Int32(o.count))
                }
            }
            XCTAssertGreaterThan(n, 0)
            if n <= 2 { dtxOffSmall += 1 }
        }

        XCTAssertEqual(qa_opus_encoder_set_dtx(enc, 1), 0)
        var dtxOnSmall = 0
        for _ in 0..<60 {
            let n = silence.withUnsafeBufferPointer { s in
                out.withUnsafeMutableBufferPointer { o in
                    qa_opus_encode_float(enc, s.baseAddress, Int32(AudioEngine.frameSamples), o.baseAddress, Int32(o.count))
                }
            }
            XCTAssertGreaterThan(n, 0)
            if n <= 2 { dtxOnSmall += 1 }
        }
        XCTAssertEqual(dtxOffSmall, 0, "DTX off must not emit <=2-byte DTX frames")
        XCTAssertGreaterThan(dtxOnSmall, 10, "DTX on must emit <=2-byte DTX comfort frames on silence")
    }

    func testFECDisabledNegativeControlDoesNotCountRecovery() throws {
        guard let enc = AudioEngine.makeOpusEncoder(bitrateBps: 32_000) else {
            XCTFail("qa_opus_encoder_create returned nil")
            return
        }
        defer { qa_opus_encoder_destroy(enc) }
        XCTAssertEqual(qa_opus_encoder_set_packet_loss_perc(enc, 0), 0)
        XCTAssertEqual(qa_opus_encoder_set_dtx(enc, 0), 0)

        var pcmIn = [Float](repeating: 0, count: AudioEngine.frameSamples)
        var outBuf = [UInt8](repeating: 0, count: AudioEngine.maxOpusFrameBytes)
        var frames: [[UInt8]] = []
        for f in 0..<8 {
            for i in 0..<AudioEngine.frameSamples {
                let t = Double(f * AudioEngine.frameSamples + i) / AudioEngine.sampleRate
                pcmIn[i] = 0.6 * Float(sin(2.0 * .pi * 440.0 * t))
            }
            let len = Int(pcmIn.withUnsafeBufferPointer { s in
                outBuf.withUnsafeMutableBufferPointer { o in
                    qa_opus_encode_float(enc, s.baseAddress, Int32(AudioEngine.frameSamples), o.baseAddress, Int32(o.count))
                }
            })
            XCTAssertGreaterThan(len, 0)
            frames.append(Array(outBuf.prefix(len)))
        }

        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)
        var pcmOut = [Float](repeating: 0, count: AudioEngine.frameSamples)
        for i in 0..<8 where i != 4 {
            rx.insert(extSeq: Int64(i), ts: UInt32(i) * frameTS, payload: frames[i], isRecovered: false, nowMs: UInt64(i * 20))
            if i >= 2 {
                _ = pcmOut.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
            }
        }
        _ = pcmOut.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.packetsRecovered, 0, "Packet without LBRR must NEVER be counted as recovered")
        XCTAssertEqual(rx.concealedMs, 20, "Missing frame without LBRR must run PLC and count concealment")
        XCTAssertEqual(rx.underruns, 1)
    }

    func testDecoderResetOnRebufferSilencesSubsequentDTXPacket() throws {
        let opusFrames = try encodeSineOpusFrames(count: 6, freqHz: 440.0, amplitude: 0.6, dtx: false)
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)

        for i in 0..<4 {
            rx.insert(extSeq: Int64(i), ts: UInt32(i) * frameTS, payload: opusFrames[i], isRecovered: false, nowMs: UInt64(i * 20))
        }
        for _ in 0..<4 {
            XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        }
        rx.resetForRebuffer()
        // 1-byte Opus DTX comfort/silence frame (TOC 0xB8 = SILK-only 20ms mono NB/WB).
        let dtxFrame: [UInt8] = [0xF8]
        rx.insert(extSeq: 10, ts: 20 * frameTS, payload: dtxFrame, isRecovered: false, nowMs: 2_000)
        rx.insert(extSeq: 11, ts: 21 * frameTS, payload: dtxFrame, isRecovered: false, nowMs: 2_020)
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertLessThan(rms(pcm), 0.01, "Reset decoder must not replay stale speech history on DTX packet")
    }

    func testIntentionalMuteGapDoesNotTriggerLossOrFEC() throws {
        let opusFrames = try encodeSineOpusFrames(count: 6, freqHz: 440.0, amplitude: 0.6, bitrateBps: 32_000, dtx: false)
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)

        // Seq 0 at ts=0, seq 1 at ts=2*960 (sender muted 1 frame: ts advanced, seq contiguous).
        rx.insert(extSeq: 0, ts: 0, payload: opusFrames[0], isRecovered: false, nowMs: 0)
        rx.insert(extSeq: 1, ts: 2 * frameTS, payload: opusFrames[1], isRecovered: false, nowMs: 40)

        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        // Intentional mute frame at ts=960 -> silence, zero loss/underrun/concealment/recovery.
        XCTAssertFalse(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        XCTAssertEqual(rms(pcm), 0.0)
        XCTAssertEqual(rx.packetsLost, 0)
        XCTAssertEqual(rx.underruns, 0)
        XCTAssertEqual(rx.concealedMs, 0)
        XCTAssertEqual(rx.packetsRecovered, 0)
        // Next frame at ts=2*960 plays cleanly.
        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
    }

    func testOriginalPacketReplacesBufferedREDCopyWithoutFalseRecovery() throws {
        let opusFrames = try encodeSineOpusFrames(count: 4, freqHz: 440.0, amplitude: 0.5, dtx: false)
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)
        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)

        // RED copy for ts=0 arrives before original ts=0.
        rx.insert(extSeq: 0, ts: 0, payload: opusFrames[0], isRecovered: true, nowMs: 0)
        rx.insert(extSeq: 0, ts: 0, payload: opusFrames[0], isRecovered: false, nowMs: 2)
        rx.insert(extSeq: 1, ts: frameTS, payload: opusFrames[1], isRecovered: false, nowMs: 4)

        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        XCTAssertEqual(rx.packetsRecovered, 0, "Original packet replacing RED copy must not count as recovery")
        XCTAssertEqual(rx.concealedMs, 0)
    }

    func testMultiPublisherSameTrackIDUsesUniqueReceiverIDsInQST1() throws {
        let audio = AudioEngine()
        let rx1 = try XCTUnwrap(AudioEngine.ReceiverState(receiverID: 10, participantID: 1, ssrc: 100, trackID: 1, sourceEpoch: 1))
        let rx2 = try XCTUnwrap(AudioEngine.ReceiverState(receiverID: 20, participantID: 2, ssrc: 200, trackID: 1, sourceEpoch: 1))
        rx1.playedMs = 100
        rx2.playedMs = 120

        audio.workQueue.sync {
            audio.receivers[10] = rx1
            audio.receivers[20] = rx2
            audio.mixAndQueuePlayoutFrame()
        }
        let (tracks, _) = audio.qst1Snapshot()
        XCTAssertEqual(tracks.map(\.trackID).sorted(), [10, 20], "one entry per receiver, or the QST1 report is rejected")
    }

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

    // MARK: - Non-zero Data.startIndex slice handling in RTP and RED

    func testNonZeroStartIndexDataSliceInRTPAndRED() throws {
        let opusFrames = try encodeSineOpusFrames(count: 3)
        let audio = AudioEngine()

        var rtpBuf = [UInt8](repeating: 0, count: 1500)
        let rtpLen = rtpBuf.withUnsafeMutableBufferPointer { dst in
            opusFrames[0].withUnsafeBufferPointer { src in
                qa_signal_pack_rtp(96, false, 1, 0, 0xAABBCCDD, src.baseAddress, src.count, dst.baseAddress, dst.count)
            }
        }
        XCTAssertGreaterThan(rtpLen, 12)

        // Put RTP bytes at a non-zero offset inside a larger Data backing store.
        let rtpOuter = Data(repeating: 0xEE, count: 17) + Data(rtpBuf.prefix(rtpLen)) + Data(repeating: 0xDD, count: 9)
        let rtpSlice = rtpOuter[17..<(17 + rtpLen)]
        XCTAssertEqual(rtpSlice.startIndex, 17)

        // Build 2-block RED packet (primary = frame 2 at ts=1920, prev = frame 1 at ts=960).
        var redBuf = [UInt8](repeating: 0, count: 1500)
        let redLen = AudioEngine.packREDMulti(
            redPT: 111, primaryPT: 96, marker: false,
            seq: 3, ts: UInt32(2 * AudioEngine.frameSamples), ssrc: 0xAABBCCDD,
            prev: [(ts: UInt32(AudioEngine.frameSamples), payload: opusFrames[1])],
            curr: opusFrames[2], into: &redBuf
        )
        XCTAssertGreaterThan(redLen, 12)
        let redOuter = Data(repeating: 0xAA, count: 23) + Data(redBuf.prefix(redLen)) + Data(repeating: 0xBB, count: 5)
        let redSlice = redOuter[23..<(23 + redLen)]
        XCTAssertEqual(redSlice.startIndex, 23)

        let pkt1 = InboundRTPPacket(
            generation: 1, ssrc: 0xAABBCCDD, payloadType: 96,
            participantID: 2, trackID: 10, receiverID: 5, layerIndex: 0,
            trackType: .audio, codec: .opus, isRTX: false, isRED: false, data: rtpSlice
        )
        let pkt2 = InboundRTPPacket(
            generation: 1, ssrc: 0xAABBCCDD, payloadType: 111,
            participantID: 2, trackID: 10, receiverID: 5, layerIndex: 0,
            trackType: .audio, codec: .opus, isRTX: false, isRED: true, data: redSlice
        )

        audio.workQueue.sync {
            audio.handleInboundRTP(pkt1)
            audio.handleInboundRTP(pkt2)
            guard let rx = audio.receivers[5] else {
                XCTFail("receiver 5 should have been created")
                return
            }
            var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
            for _ in 0..<3 {
                let ok = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
                XCTAssertTrue(ok, "All 3 frames (RTP + RED prev + RED primary) must decode cleanly from non-zero startIndex slices")
            }
            XCTAssertEqual(rx.packetsRecovered, 1)
            XCTAssertEqual(rx.playedMs, 60)
            XCTAssertEqual(rx.concealedMs, 0)
        }
    }

    // MARK: - I5: Interruption .began suspends playout, clears output ring, rebuffers on .ended

    func testInterruptionBeganSuspendsPlayoutAndRebuffersOnEnded() throws {
        let opusFrames = try encodeSineOpusFrames(count: 4)
        let audio = AudioEngine()
        audio.managesAudioSession = false
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)

        audio.workQueue.sync {
            audio.started = true
            audio.sessionGen = 3
            audio.receivers[1] = rx
            #if os(iOS)
            audio.startEngine = { _ in }
            #endif

            // Populate jitter + output ring.
            for i in 0..<2 {
                rx.insert(extSeq: Int64(i), ts: UInt32(i) * frameTS, payload: opusFrames[i], isRecovered: false, nowMs: UInt64(i * 20))
            }
            audio.mixAndQueuePlayoutFrame()
            XCTAssertGreaterThan(audio.playoutRing.available(), 0)

            // .began must suspend playout, flush output ring, and reset receiver for rebuffering.
            #if os(iOS)
            audio.handleInterruption(began: true, expectedGen: 3)
            #endif
            XCTAssertTrue(audio.interrupted)
            XCTAssertEqual(audio.playoutRing.available(), 0)
            XCTAssertNil(rx.nextPlayTS)
            XCTAssertTrue(rx.jitter.isEmpty)

            let playedBefore = rx.playedMs
            let lostBefore = rx.packetsLost

            // Playout tick & inbound RTP during interruption must be ignored.
            audio.mixAndQueuePlayoutFrame()
            XCTAssertEqual(audio.playoutRing.available(), 0)
            XCTAssertEqual(rx.playedMs, playedBefore)
            XCTAssertEqual(rx.packetsLost, lostBefore)

            // .ended resumes and allows rebuffering fresh packets.
            #if os(iOS)
            audio.handleInterruption(began: false, expectedGen: 3)
            #endif
            XCTAssertFalse(audio.interrupted)
            rx.insert(extSeq: 2, ts: 2 * frameTS, payload: opusFrames[2], isRecovered: false, nowMs: 100)
            XCTAssertNil(rx.nextPlayTS, "Should wait for initialJitterFrames before resuming")
            rx.insert(extSeq: 3, ts: 3 * frameTS, payload: opusFrames[3], isRecovered: false, nowMs: 120)
            XCTAssertEqual(rx.nextPlayTS, 2 * frameTS)
            audio.mixAndQueuePlayoutFrame()
            XCTAssertEqual(audio.playoutRing.available(), AudioEngine.frameSamples)
        }
    }

    // MARK: - I3: Failed restart on interruption .ended rolls back via stopLocked

    func testFailedInterruptionRestartRollsBackStarted() throws {
        #if os(iOS)
        // Case A: AVAudioSession.setActive(true) throws.
        let audioA = AudioEngine()
        audioA.managesAudioSession = true
        audioA.workQueue.sync {
            audioA.started = true
            audioA.interrupted = true
            audioA.sessionGen = 5
            audioA.activateSession = { throw PiccoloError.audioStartFailed("session denied") }
            audioA.startEngine = { _ in }
            audioA.handleInterruption(began: false, expectedGen: 5)
            XCTAssertFalse(audioA.started, "Failed setActive(true) must roll back started to false")
            XCTAssertFalse(audioA.interrupted)
            XCTAssertEqual(audioA.sessionGen, 6)
        }

        // Case B: engine.start() throws.
        let audioB = AudioEngine()
        audioB.managesAudioSession = false
        audioB.workQueue.sync {
            audioB.started = true
            audioB.interrupted = true
            audioB.sessionGen = 7
            audioB.startEngine = { _ in throw PiccoloError.audioStartFailed("engine failed") }
            audioB.handleInterruption(began: false, expectedGen: 7)
            XCTAssertFalse(audioB.started, "Failed engine.start() must roll back started to false")
            XCTAssertFalse(audioB.interrupted)
            XCTAssertEqual(audioB.sessionGen, 8)
        }
        #else
        throw XCTSkip("AVAudioSession interruption handling is iOS-only")
        #endif
    }

    // MARK: - I6: Stale sessionGen ignores queued config-change and interruption callbacks

    func testStaleSessionGenerationIgnoredByObservers() throws {
        #if os(iOS)
        let audio = AudioEngine()
        let rx = try makeReceiver()
        var engineStartCalls = 0

        audio.workQueue.sync {
            audio.started = true
            audio.sessionGen = 4
            audio.receivers[1] = rx
            audio.startEngine = { _ in engineStartCalls += 1 }
            let samples = [Float](repeating: 0.25, count: 160)
            _ = samples.withUnsafeBufferPointer { audio.playoutRing.write(from: $0.baseAddress!, count: $0.count) }

            // Deliver stale generation 3 callbacks.
            audio.handleConfigurationChange(expectedGen: 3)
            audio.handleInterruption(began: true, expectedGen: 3)
            audio.handleInterruption(began: false, expectedGen: 3)

            XCTAssertTrue(audio.started)
            XCTAssertEqual(audio.sessionGen, 4)
            XCTAssertFalse(audio.interrupted)
            XCTAssertEqual(audio.playoutRing.available(), 160)
            XCTAssertEqual(audio.receivers.count, 1)
            XCTAssertEqual(engineStartCalls, 0)
        }
        #else
        throw XCTSkip("iOS-only observer test")
        #endif
    }

    func testHitlessHandoverPreservesDecoderAndZeroPLC() throws {
        let frames = try encodeSineOpusFrames(count: 6)
        let audio = AudioEngine()
        var outPCM = [Float](repeating: 0, count: AudioEngine.frameSamples)

        func makeRTP(seq: UInt16, ts: UInt32, ssrc: UInt32, payload: [UInt8]) -> Data {
            var buf = [UInt8](repeating: 0, count: 12 + payload.count)
            let n = payload.withUnsafeBufferPointer { src in
                buf.withUnsafeMutableBufferPointer { dst in
                    qa_signal_pack_rtp(111, false, seq, ts, ssrc, src.baseAddress, src.count, dst.baseAddress, dst.count)
                }
            }
            return Data(buf.prefix(max(0, n)))
        }

        // First 3 frames arrive on gen=1, ssrc=0x1111, pid=2, receiverID=1.
        for i in 0..<3 {
            let pkt = InboundRTPPacket(
                generation: 1, ssrc: 0x1111, payloadType: 111,
                participantID: 2, trackID: 7, receiverID: 1, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "bob-sess-1",
                data: makeRTP(seq: UInt16(i), ts: UInt32(i * AudioEngine.frameSamples), ssrc: 0x1111, payload: frames[i])
            )
            audio.handleInboundRTP(pkt)
        }
        XCTAssertEqual(audio.receivers.count, 1)
        let origDecoder = audio.receivers[1]?.decoder

        // Overlap: duplicate frame 2 + new frames 3..5 arrive on gen=2, ssrc=0x2222, pid=9, receiverID=42.
        for i in 2..<6 {
            let pkt = InboundRTPPacket(
                generation: 2, ssrc: 0x2222, payloadType: 111,
                participantID: 9, trackID: 7, receiverID: 42, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "bob-sess-1",
                data: makeRTP(seq: UInt16(i), ts: UInt32(i * AudioEngine.frameSamples), ssrc: 0x2222, payload: frames[i])
            )
            audio.handleInboundRTP(pkt)
        }
        XCTAssertEqual(audio.receivers.count, 1, "must reuse single receiver across handover")
        let rx = try XCTUnwrap(audio.receivers[1])
        XCTAssertEqual(rx.decoder, origDecoder, "Opus decoder instance must never be reset across handover")
        XCTAssertEqual(rx.lastGeneration, 2)

        // Late draining gen=1 packet arriving AFTER gen=2 must NOT rewind lastGeneration or reset decoder.
        let latePkt = InboundRTPPacket(
            generation: 1, ssrc: 0x1111, payloadType: 111,
            participantID: 2, trackID: 7, receiverID: 1, layerIndex: 0,
            trackType: .audio, codec: .opus, isRTX: false, isRED: false,
            publisherSessionID: "bob-sess-1",
            data: makeRTP(seq: 1, ts: UInt32(AudioEngine.frameSamples), ssrc: 0x1111, payload: frames[1])
        )
        audio.handleInboundRTP(latePkt)
        XCTAssertEqual(audio.receivers.count, 1)
        XCTAssertEqual(rx.decoder, origDecoder)
        XCTAssertEqual(rx.lastGeneration, 2, "late draining packet must not rewind lastGeneration")
        XCTAssertEqual(rx.participantID, 9, "late draining packet must not rewind participantID")

        for _ in 0..<6 {
            let played = outPCM.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
            XCTAssertTrue(played)
        }
        XCTAssertEqual(rx.concealedMs, 0)
        XCTAssertEqual(rx.underruns, 0)
        XCTAssertEqual(rx.packetsLost, 0)
        XCTAssertEqual(rx.playedMs, 120)

        // stop() clears receivers and receiverAlias cleanly.
        audio.stop()
        XCTAssertTrue(audio.receivers.isEmpty)
    }

    func testStaleReceiverAliasDoesNotClobberOriginalSpeakerDecoder() throws {
        let frames = try encodeSineOpusFrames(count: 4)
        let audio = AudioEngine()
        func makeRTP(seq: UInt16, ts: UInt32, ssrc: UInt32, payload: [UInt8]) -> Data {
            var buf = [UInt8](repeating: 0, count: 12 + payload.count)
            let n = payload.withUnsafeBufferPointer { src in
                buf.withUnsafeMutableBufferPointer { dst in
                    qa_signal_pack_rtp(111, false, seq, ts, ssrc, src.baseAddress, src.count, dst.baseAddress, dst.count)
                }
            }
            return Data(buf.prefix(max(0, n)))
        }

        // Bob starts on receiverID=1, migrates to receiverID=42 (creates alias 42 -> 1).
        audio.handleInboundRTP(InboundRTPPacket(
            generation: 1, ssrc: 0x1111, payloadType: 111,
            participantID: 2, trackID: 7, receiverID: 1, layerIndex: 0,
            trackType: .audio, codec: .opus, isRTX: false, isRED: false,
            publisherSessionID: "bob-sess-1",
            data: makeRTP(seq: 0, ts: 0, ssrc: 0x1111, payload: frames[0])
        ))
        audio.handleInboundRTP(InboundRTPPacket(
            generation: 2, ssrc: 0x2222, payloadType: 111,
            participantID: 9, trackID: 7, receiverID: 42, layerIndex: 0,
            trackType: .audio, codec: .opus, isRTX: false, isRED: false,
            publisherSessionID: "bob-sess-1",
            data: makeRTP(seq: 1, ts: UInt32(AudioEngine.frameSamples), ssrc: 0x2222, payload: frames[1])
        ))
        let bobDecoder = audio.receivers[1]?.decoder
        XCTAssertNotNil(bobDecoder)

        // Carol is later assigned receiverID=42 while Bob stays alive at key=1.
        // Carol's packet must drop the stale alias and open its own slot at 42 without touching Bob.
        audio.handleInboundRTP(InboundRTPPacket(
            generation: 2, ssrc: 0x9999, payloadType: 111,
            participantID: 3, trackID: 7, receiverID: 42, layerIndex: 0,
            trackType: .audio, codec: .opus, isRTX: false, isRED: false,
            publisherSessionID: "carol-sess-1",
            data: makeRTP(seq: 0, ts: 0, ssrc: 0x9999, payload: frames[2])
        ))
        XCTAssertEqual(audio.receivers.count, 2)
        XCTAssertEqual(audio.receivers[1]?.sessionKey, "bob-sess-1")
        XCTAssertEqual(audio.receivers[1]?.decoder, bobDecoder, "Bob's live Opus decoder must remain untouched")
        XCTAssertEqual(audio.receivers[42]?.sessionKey, "carol-sess-1")
        audio.stop()
    }

    // MARK: - RFC 2198 RED & RFC 4588 RTX / Generic NACK

    private func makeRTPBytes(pt: UInt8 = 96, seq: UInt16, ts: UInt32, ssrc: UInt32, payload: [UInt8]) -> Data {
        var buf = [UInt8](repeating: 0, count: 12 + payload.count)
        let n = payload.withUnsafeBufferPointer { src in
            buf.withUnsafeMutableBufferPointer { dst in
                qa_signal_pack_rtp(pt, false, seq, ts, ssrc, src.baseAddress, src.count, dst.baseAddress, dst.count)
            }
        }
        return Data(buf.prefix(max(0, n)))
    }

    private func makeRTXBytes(pt: UInt8 = 97, rtxSeq: UInt16, origSeq: UInt16, ts: UInt32, rtxSSRC: UInt32, payload: [UInt8]) -> Data {
        var rtxPayload: [UInt8] = [
            UInt8(truncatingIfNeeded: origSeq >> 8),
            UInt8(truncatingIfNeeded: origSeq),
        ]
        rtxPayload.append(contentsOf: payload)
        return makeRTPBytes(pt: pt, seq: rtxSeq, ts: ts, ssrc: rtxSSRC, payload: rtxPayload)
    }

    func testRTXRecoveryPreservesPrimaryReceiverStateAndRejectsTruncated() throws {
        let frames = try encodeSineOpusFrames(count: 4, dtx: false)
        let audio = AudioEngine()
        // Inbound RTX must work out-of-the-box even when local rtx is disabled.
        audio.workQueue.sync {
            audio.rtxEnabled = false
            audio.redEnabled = false
        }
        let primarySSRC: UInt32 = 0x1122_3344
        let rtxSSRC: UInt32 = 0x9988_7766
        let frameTS = UInt32(AudioEngine.frameSamples)

        // Packet 0 and Packet 2 arrive (Packet 1 is missing).
        audio.workQueue.sync {
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: 96,
                participantID: 2, trackID: 10, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "peer-1",
                data: makeRTPBytes(seq: 0, ts: 0, ssrc: primarySSRC, payload: frames[0])
            ))
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: 96,
                participantID: 2, trackID: 10, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "peer-1",
                data: makeRTPBytes(seq: 2, ts: 2 * frameTS, ssrc: primarySSRC, payload: frames[2])
            ))
        }

        let (origRx, origDecoder) = try audio.workQueue.sync {
            let rx = try XCTUnwrap(audio.receivers[5])
            return (rx, rx.decoder)
        }

        // RTX arriving with no matching primary receiver must be ignored without creating a bogus receiver.
        audio.workQueue.sync {
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: rtxSSRC, payloadType: 97,
                participantID: 9, trackID: 99, receiverID: 0, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: true, isRED: false,
                publisherSessionID: "unknown-peer",
                data: makeRTXBytes(rtxSeq: 1, origSeq: 0, ts: 0, rtxSSRC: rtxSSRC, payload: frames[0])
            ))
        }
        XCTAssertEqual(audio.receivers.count, 1)

        // Truncated RTX payload (< 2B OSN) and OSN-only (2B, empty payload) must be rejected cleanly.
        let truncated = makeRTPBytes(pt: 97, seq: 10, ts: frameTS, ssrc: rtxSSRC, payload: [0x00])
        let osnOnly = makeRTPBytes(pt: 97, seq: 11, ts: frameTS, ssrc: rtxSSRC, payload: [0x00, 0x01])
        audio.workQueue.sync {
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: rtxSSRC, payloadType: 97,
                participantID: 2, trackID: 10, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: true, isRED: false,
                publisherSessionID: "peer-1",
                data: truncated
            ))
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: rtxSSRC, payloadType: 97,
                participantID: 2, trackID: 10, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: true, isRED: false,
                publisherSessionID: "peer-1",
                data: osnOnly
            ))
        }
        XCTAssertNil(origRx.jitter[frameTS])

        // Valid RTX packet carrying OSN=1 inside a non-zero startIndex Data slice recovers frame 1.
        let rawRTX = makeRTXBytes(rtxSeq: 500, origSeq: 1, ts: frameTS, rtxSSRC: rtxSSRC, payload: frames[1])
        let outer = Data(repeating: 0xEE, count: 9) + rawRTX + Data(repeating: 0xDD, count: 4)
        let rtxSlice = outer[9..<(9 + rawRTX.count)]
        audio.workQueue.sync {
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: rtxSSRC, payloadType: 97,
                participantID: 2, trackID: 10, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: true, isRED: false,
                publisherSessionID: "peer-1",
                data: rtxSlice
            ))
        }

        // Primary ReceiverState identity, decoder, and SSRC must remain completely intact.
        audio.workQueue.sync {
            let rx = audio.receivers[5]
            XCTAssertTrue(rx === origRx)
            XCTAssertEqual(rx?.decoder, origDecoder)
            XCTAssertEqual(rx?.ssrc, primarySSRC, "RTX packet must NEVER overwrite primary rx.ssrc")
            XCTAssertEqual(rx?.jitter.count, 3)

            var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
            for _ in 0..<3 {
                XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { origRx.popNextFrame(into: $0.baseAddress!) })
            }
            XCTAssertEqual(origRx.playedMs, 60)
            XCTAssertEqual(origRx.concealedMs, 0)
            XCTAssertEqual(origRx.packetsLost, 0)
            XCTAssertEqual(origRx.packetsRecovered, 1)
        }
        audio.stop()
    }

    func testGenericNACKTriggersRTXRetransmitFromPrimaryRingAndIgnoresUnknown() throws {
        final class PacketSink: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var packets: [Data] = []
            func append(_ d: Data) {
                os_unfair_lock_lock(&lock)
                packets.append(d)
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

        let audio = AudioEngine()
        defer { audio.stop() }
        let enc = try XCTUnwrap(AudioEngine.makeOpusEncoder())
        let sink = PacketSink()
        let primarySSRC: UInt32 = 0x1020_3040
        let rtxSSRC: UInt32 = 0x5060_7080

        audio.workQueue.sync {
            audio.encoder = enc
            audio.sendSSRC = primarySSRC
            audio.sendPT = AudioEngine.defaultPayloadType
            audio.sendSeq = 0
            audio.sendTS = 0
            audio.redEnabled = true
            audio.rtxEnabled = true
            audio.redPayloadType = AudioEngine.defaultREDPayloadType
            audio.rtxPayloadType = AudioEngine.defaultRTXPayloadType
            audio.rtxSSRC = rtxSSRC
            audio.isQUICTransport = { true }
            audio.onRTP = { sink.append($0) }

            // Clean QUIC link starts at adaptive RED depth 0 (plain primary PT 111).
            for f in 0..<2 {
                for i in 0..<AudioEngine.frameSamples {
                    let t = Double(f * AudioEngine.frameSamples + i) / AudioEngine.sampleRate
                    audio.encodeScratch[i] = 0.4 * Float(sin(2.0 * .pi * 440.0 * t))
                }
                audio.encodeFrame()
            }
            // Burst loss NACK (3 seqs) escalates adaptive RED to depth 2 (n-2, n-1, n).
            audio.adaptiveRed.onNack(lostCount: 3, nowMs: AudioEngine.monotonicNowMs())
            for f in 2..<4 {
                for i in 0..<AudioEngine.frameSamples {
                    let t = Double(f * AudioEngine.frameSamples + i) / AudioEngine.sampleRate
                    audio.encodeScratch[i] = 0.4 * Float(sin(2.0 * .pi * 440.0 * t))
                }
                audio.encodeFrame()
            }
        }

        let sent = sink.all()
        XCTAssertEqual(sent.count, 4)

        // Verify seq=2 carries 2 redundant blocks (n-2, n-1) + primary (n) matching WebRTC.
        let unpacked2 = try XCTUnwrap(AudioEngine.unpackREDBlocks(sent[2]))
        XCTAssertEqual(unpacked2.redundant.count, 2)
        XCTAssertEqual(unpacked2.redundant[0].back, 2)
        XCTAssertEqual(unpacked2.redundant[0].tsOffset, UInt16(2 * AudioEngine.frameSamples))
        XCTAssertEqual(unpacked2.redundant[1].back, 1)
        XCTAssertEqual(unpacked2.redundant[1].tsOffset, UInt16(AudioEngine.frameSamples))
        let expectedPrimary2 = Data(unpacked2.primary)

        sink.clear()

        // 1. NACK for an unrelated SSRC must be ignored.
        let wrongSSRCNack = try XCTUnwrap(AudioEngine.buildCompoundGenericNACK(
            senderSSRC: 0xDEAD_BEEF,
            mediaSSRC: 0xCAFE_BABE,
            missingSeqs: [1, 2]
        ))
        audio.workQueue.sync { audio.handleInboundRTCP(wrongSSRCNack) }
        XCTAssertTrue(sink.all().isEmpty)

        // 2. NACK for seq 2 and unknown seq 55 sends RTX ONLY for seq 2 (plain primary, NOT RED-wrapped).
        let nack = try XCTUnwrap(AudioEngine.buildCompoundGenericNACK(
            senderSSRC: 0xDEAD_BEEF,
            mediaSSRC: primarySSRC,
            missingSeqs: [2, 55]
        ))
        audio.workQueue.sync { audio.handleInboundRTCP(nack) }

        let rtxPackets = sink.all()
        XCTAssertEqual(rtxPackets.count, 1)
        var pt: UInt8 = 0
        var marker = false
        var seq: UInt16 = 0
        var ts: UInt32 = 0
        var ssrc: UInt32 = 0
        var pOff = 0
        var pLen = 0
        let parsed = rtxPackets[0].withUnsafeBytes { raw -> Bool in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return false }
            return qa_signal_parse_rtp(base, raw.count, &pt, &marker, &seq, &ts, &ssrc, &pOff, &pLen)
        }
        XCTAssertTrue(parsed)
        XCTAssertEqual(pt, AudioEngine.defaultRTXPayloadType)
        XCTAssertEqual(ssrc, rtxSSRC)
        XCTAssertEqual(seq, 0, "RTX must use its own independent incrementing sequence number")
        XCTAssertEqual(ts, UInt32(2 * AudioEngine.frameSamples))
        XCTAssertEqual(pLen, 2 + expectedPrimary2.count)
        let osn = (UInt16(rtxPackets[0][pOff]) << 8) | UInt16(rtxPackets[0][pOff + 1])
        XCTAssertEqual(osn, 2)
        XCTAssertEqual(Data(rtxPackets[0][(pOff + 2)..<(pOff + pLen)]), expectedPrimary2)

        // 3. Roundtrip the generated RTX packet into a second AudioEngine receiver.
        let rxEngine = AudioEngine()
        defer { rxEngine.stop() }
        rxEngine.workQueue.sync {
            rxEngine.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: 63,
                participantID: 1, trackID: 1, receiverID: 1, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "tx",
                data: sent[0]
            ))
            rxEngine.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: rtxSSRC, payloadType: AudioEngine.defaultRTXPayloadType,
                participantID: 1, trackID: 1, receiverID: 1, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: true, isRED: false,
                publisherSessionID: "tx",
                data: rtxPackets[0]
            ))
            XCTAssertEqual(rxEngine.receivers[1]?.ssrc, primarySSRC)
            XCTAssertNotNil(rxEngine.receivers[1]?.jitter[UInt32(2 * AudioEngine.frameSamples)])
        }

        // 4. Sending past the 64-slot ring evicts seq=0 so a NACK for seq=0 is ignored.
        sink.clear()
        audio.workQueue.sync {
            for _ in 0..<64 {
                audio.encodeFrame()
            }
        }
        sink.clear()
        let evictedNack = try XCTUnwrap(AudioEngine.buildCompoundGenericNACK(
            senderSSRC: 0xDEAD_BEEF,
            mediaSSRC: primarySSRC,
            missingSeqs: [0]
        ))
        audio.workQueue.sync { audio.handleInboundRTCP(evictedNack) }
        XCTAssertTrue(sink.all().isEmpty, "Evicted seq=0 must not be retransmitted from overwritten ring slot")
    }

    func testREDEnabledOnQUICAndSkippedOnTCPWSSFallback() throws {
        final class PacketSink: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var packets: [Data] = []
            func append(_ d: Data) {
                os_unfair_lock_lock(&lock)
                packets.append(d)
                os_unfair_lock_unlock(&lock)
            }
            func all() -> [Data] {
                os_unfair_lock_lock(&lock)
                let copy = packets
                os_unfair_lock_unlock(&lock)
                return copy
            }
        }

        final class BoolBox: @unchecked Sendable {
            private let lock = NSLock()
            private var _value: Bool
            init(_ value: Bool) { self._value = value }
            func get() -> Bool {
                lock.lock()
                defer { lock.unlock() }
                return _value
            }
            func set(_ v: Bool) {
                lock.lock()
                _value = v
                lock.unlock()
            }
        }

        let audio = AudioEngine()
        defer { audio.stop() }
        let enc = try XCTUnwrap(AudioEngine.makeOpusEncoder())
        let sink = PacketSink()
        let isQUICBox = BoolBox(true)

        audio.workQueue.sync {
            audio.encoder = enc
            audio.sendSSRC = 0xAABB_CCDD
            audio.sendPT = 96
            audio.sendSeq = 0
            audio.sendTS = 0
            audio.redEnabled = true
            audio.redPayloadType = 63
            audio.isQUICTransport = { isQUICBox.get() }
            audio.onRTP = { sink.append($0) }

            audio.encodeScratch = [Float](repeating: 0.25, count: AudioEngine.frameSamples)
            audio.encodeFrame()
            // Escalate adaptive RED on QUIC so the second frame emits PT 63.
            audio.adaptiveRed.onNack(lostCount: 1, nowMs: AudioEngine.monotonicNowMs())
            audio.encodeScratch = [Float](repeating: 0.25, count: AudioEngine.frameSamples)
            audio.encodeFrame()
            isQUICBox.set(false)
            audio.encodeScratch = [Float](repeating: 0.25, count: AudioEngine.frameSamples)
            audio.encodeFrame()
            // Escalate adaptive RED on non-QUIC so the third frame still skips PT 63.
            audio.adaptiveRed.onNack(lostCount: 1, nowMs: AudioEngine.monotonicNowMs())
            audio.encodeScratch = [Float](repeating: 0.25, count: AudioEngine.frameSamples)
            audio.encodeFrame()
        }

        func readPT(_ data: Data) -> UInt8 {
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
            XCTAssertTrue(ok)
            return pt
        }

        let packets = sink.all()
        XCTAssertEqual(packets.count, 4)
        XCTAssertEqual(readPT(packets[0]), 96, "Clean QUIC link starts with plain primary PT")
        XCTAssertEqual(readPT(packets[1]), 63, "After loss signal, QUIC packs RED on PT 63")
        XCTAssertEqual(readPT(packets[2]), 96, "TCP/WSS fallback must skip RED and send plain primary PT")
        XCTAssertEqual(readPT(packets[3]), 96, "TCP/WSS fallback must skip RED and send plain primary PT")
    }

    func testAdaptiveRedEscalatesAndDecays() {
        var ar = AudioEngine.AdaptiveRed()
        XCTAssertEqual(ar.depth(nowMs: 0), 0)
        ar.onReceiverReport(fractionLost: 0, nowMs: 100)
        XCTAssertEqual(ar.depth(nowMs: 100), 0)
        ar.onNack(lostCount: 1, nowMs: 1_000)
        XCTAssertEqual(ar.depth(nowMs: 1_000), 1)
        XCTAssertEqual(ar.depth(nowMs: 6_999), 1)
        XCTAssertEqual(ar.depth(nowMs: 7_000), 0)
        ar.onNack(lostCount: 1, nowMs: 10_000)
        XCTAssertEqual(ar.depth(nowMs: 10_000), 1)
        ar.onNack(lostCount: 1, nowMs: 10_400)
        XCTAssertEqual(ar.depth(nowMs: 10_400), 2)
        XCTAssertEqual(ar.depth(nowMs: 16_399), 2)
        XCTAssertEqual(ar.depth(nowMs: 16_400), 1)
        XCTAssertEqual(ar.depth(nowMs: 22_400), 0)
        ar.onNack(lostCount: 2, nowMs: 25_000)
        XCTAssertEqual(ar.depth(nowMs: 25_000), 2)
        ar.onNack(lostCount: 3, nowMs: 25_200)
        XCTAssertEqual(ar.depth(nowMs: 25_200), 3)
        XCTAssertEqual(ar.depth(nowMs: 31_200), 2)
        XCTAssertEqual(ar.depth(nowMs: 37_200), 1)
        XCTAssertEqual(ar.depth(nowMs: 43_200), 0)
        ar.onReceiverReport(fractionLost: 12, nowMs: 50_000)
        XCTAssertEqual(ar.depth(nowMs: 50_000), 1)
        ar.onReceiverReport(fractionLost: 25, nowMs: 50_500)
        XCTAssertEqual(ar.depth(nowMs: 50_500), 2)
        ar.onReceiverReport(fractionLost: 26, nowMs: 51_000)
        XCTAssertEqual(ar.depth(nowMs: 51_000), 3)
        ar.reset()
        XCTAssertEqual(ar.depth(nowMs: 51_000), 0)
    }

    func testReceiverEmitsCompoundGenericNACKTargetingPrimarySSRCOnQUICGap() throws {
        final class RTCPSink: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var packets: [Data] = []
            func append(_ d: Data) {
                os_unfair_lock_lock(&lock)
                packets.append(d)
                os_unfair_lock_unlock(&lock)
            }
            func all() -> [Data] {
                os_unfair_lock_lock(&lock)
                let copy = packets
                os_unfair_lock_unlock(&lock)
                return copy
            }
        }

        let frames = try encodeSineOpusFrames(count: 5, dtx: false)
        let audio = AudioEngine()
        defer { audio.stop() }
        let rtcpSink = RTCPSink()
        let primarySSRC: UInt32 = 0x2233_4455
        let frameTS = UInt32(AudioEngine.frameSamples)

        audio.workQueue.sync {
            audio.isQUICTransport = { true }
            audio.sendRTCP = { rtcpSink.append($0) }

            // Seq 0 then seq 2 -> gap at seq 1 triggers compound RR + Generic NACK.
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: 96,
                participantID: 3, trackID: 1, receiverID: 9, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "speaker-1",
                data: makeRTPBytes(seq: 0, ts: 0, ssrc: primarySSRC, payload: frames[0])
            ))
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: 96,
                participantID: 3, trackID: 1, receiverID: 9, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "speaker-1",
                data: makeRTPBytes(seq: 2, ts: 2 * frameTS, ssrc: primarySSRC, payload: frames[2])
            ))
        }

        let nacks = rtcpSink.all()
        XCTAssertEqual(nacks.count, 1)
        let compound = nacks[0]
        let valid = compound.withUnsafeBytes { raw -> Bool in
            guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return false }
            return qa_signal_validate_rtcp(base, raw.count)
        }
        XCTAssertTrue(valid, "Emitted compound RR + Generic NACK must pass qa_signal_validate_rtcp")
        XCTAssertEqual(compound.count, 24)
        // First sub-packet: Empty RR (PT=201, RC=0, len=1).
        XCTAssertEqual(compound[0], 0x80)
        XCTAssertEqual(compound[1], 201)
        // Second sub-packet: Generic NACK (PT=205, FMT=1) targeting primarySSRC with PID=1, BLP=0.
        XCTAssertEqual(compound[8], 0x81)
        XCTAssertEqual(compound[9], 205)
        let mediaSSRC = (UInt32(compound[16]) << 24) | (UInt32(compound[17]) << 16)
            | (UInt32(compound[18]) << 8) | UInt32(compound[19])
        XCTAssertEqual(mediaSSRC, primarySSRC)
        let pid = (UInt16(compound[20]) << 8) | UInt16(compound[21])
        let blp = (UInt16(compound[22]) << 8) | UInt16(compound[23])
        XCTAssertEqual(pid, 1)
        XCTAssertEqual(blp, 0)
    }

    func testReceiverPrunesPastPlayoutMissingSeqsFromNACK() throws {
        final class RTCPSink: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var packets: [Data] = []
            func append(_ d: Data) {
                os_unfair_lock_lock(&lock)
                packets.append(d)
                os_unfair_lock_unlock(&lock)
            }
            func all() -> [Data] {
                os_unfair_lock_lock(&lock)
                let copy = packets
                os_unfair_lock_unlock(&lock)
                return copy
            }
        }

        let audio = AudioEngine()
        defer { audio.stop() }
        let frames = try encodeSineOpusFrames(count: 6, dtx: false)
        let rtcpSink = RTCPSink()
        let primarySSRC: UInt32 = 0x5544_3322
        let frameTS = UInt32(AudioEngine.frameSamples)

        audio.workQueue.sync {
            audio.isQUICTransport = { true }
            audio.sendRTCP = { rtcpSink.append($0) }
            for seq in 0..<3 {
                audio.handleInboundRTP(InboundRTPPacket(
                    generation: 1, ssrc: primarySSRC, payloadType: 96,
                    participantID: 7, trackID: 1, receiverID: 3, layerIndex: 0,
                    trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                    publisherSessionID: "speaker-1",
                    data: makeRTPBytes(seq: UInt16(seq), ts: UInt32(seq) * frameTS, ssrc: primarySSRC, payload: frames[seq])
                ))
            }
            let rx = audio.receivers[3]!
            var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
            // Advance playout through seq 0, 1, 2.
            for _ in 0..<3 {
                XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
            }
            XCTAssertEqual(rx.lastPlayedExtSeq, 2)
            // Simulate a stale missing seq (seq 1) already behind playout + trigger gap check.
            rx.missingSeqs.insert(1)
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: 96,
                participantID: 7, trackID: 1, receiverID: 3, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "speaker-1",
                data: makeRTPBytes(seq: 3, ts: 3 * frameTS, ssrc: primarySSRC, payload: frames[3])
            ))
            XCTAssertTrue(rx.missingSeqs.isEmpty)
        }
        XCTAssertTrue(rtcpSink.all().isEmpty, "Stale missing seq behind playout must NOT trigger NACK")
    }

    func testReceiverRecoversTwoPacketBurstFromREDAndAdaptsLossHintFromRR() throws {
        let frames = try encodeSineOpusFrames(count: 6, dtx: false)
        let frameTS = UInt32(AudioEngine.frameSamples)
        let primarySSRC: UInt32 = 0x3344_5566
        let rxEngine = AudioEngine()
        defer { rxEngine.stop() }

        // Pack 2-block RED for seq=3 carrying redundant seq=1 (offset 1920), seq=2 (offset 960), primary seq=3.
        var redBuf = [UInt8](repeating: 0, count: AudioEngine.maxREDDatagramBytes)
        let redLen = AudioEngine.packREDMulti(
            redPT: AudioEngine.defaultREDPayloadType,
            primaryPT: AudioEngine.defaultPayloadType,
            marker: false,
            seq: 3,
            ts: 3 * frameTS,
            ssrc: primarySSRC,
            prev: [
                (ts: 1 * frameTS, payload: frames[1]),
                (ts: 2 * frameTS, payload: frames[2]),
            ],
            curr: frames[3],
            into: &redBuf
        )
        XCTAssertGreaterThan(redLen, 12)
        let redData = Data(redBuf.prefix(redLen))

        rxEngine.workQueue.sync {
            rxEngine.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: AudioEngine.defaultPayloadType,
                participantID: 2, trackID: 1, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "peer",
                data: makeRTPBytes(pt: AudioEngine.defaultPayloadType, seq: 0, ts: 0, ssrc: primarySSRC, payload: frames[0])
            ))
            rxEngine.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: AudioEngine.defaultREDPayloadType,
                participantID: 2, trackID: 1, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: true,
                publisherSessionID: "peer",
                data: redData
            ))
            let rx = rxEngine.receivers[5]!
            XCTAssertNotNil(rx.jitter[1 * frameTS], "2-back RED block must recover seq=1")
            XCTAssertNotNil(rx.jitter[2 * frameTS], "1-back RED block must recover seq=2")
            XCTAssertNotNil(rx.jitter[3 * frameTS])
            XCTAssertTrue(rx.missingSeqs.isEmpty)

            // Verify RTCP RR fraction_lost adapts Opus LBRR loss hint even with RTX disabled.
            rxEngine.sendSSRC = primarySSRC
            rxEngine.rtxEnabled = false
            XCTAssertEqual(rxEngine.lossHintPercent, AudioEngine.defaultLossHintPercent)
            var rr = Data([0x81, 201, 0, 7, 0, 0, 0, 99])
            rr.append(contentsOf: [
                UInt8(primarySSRC >> 24), UInt8((primarySSRC >> 16) & 0xFF),
                UInt8((primarySSRC >> 8) & 0xFF), UInt8(primarySSRC & 0xFF),
                102, 0, 0, 5, // ~40% loss
            ])
            rr.append(contentsOf: [UInt8](repeating: 0, count: 16))
            rxEngine.handleInboundRTCP(rr)
            XCTAssertGreaterThan(rxEngine.lossHintPercent, AudioEngine.defaultLossHintPercent)
        }
    }

    func testReceiverSourceEpochImmutableAcrossHitlessHandover() throws {
        let frames = try encodeSineOpusFrames(count: 6, dtx: false)
        let frameTS = UInt32(AudioEngine.frameSamples)
        let audio = AudioEngine()
        defer { audio.stop() }
        audio.workQueue.sync {
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: 0x1001, payloadType: AudioEngine.defaultPayloadType,
                participantID: 2, trackID: 1, receiverID: 10, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "alice",
                data: makeRTPBytes(pt: AudioEngine.defaultPayloadType, seq: 0, ts: 0, ssrc: 0x1001, payload: frames[0])
            ))
            let epoch1 = audio.receivers[10]!.sourceEpoch
            XCTAssertGreaterThan(epoch1, 0)
            // Hitless handover: same logical track (alice, trackID 1) on gen 2, new SSRC/receiverID.
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 2, ssrc: 0x2002, payloadType: AudioEngine.defaultPayloadType,
                participantID: 3, trackID: 1, receiverID: 20, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "alice",
                data: makeRTPBytes(pt: AudioEngine.defaultPayloadType, seq: 1, ts: frameTS, ssrc: 0x2002, payload: frames[1])
            ))
            let rx = audio.receivers[10]!
            XCTAssertEqual(rx.sourceEpoch, epoch1, "sourceEpoch must remain immutable across hitless handover")
            XCTAssertEqual(rx.lastGeneration, 2)
            XCTAssertEqual(rx.ssrc, 0x2002)
        }
    }

    func testPackREDMultiShedsBlocksUnderLiveMTUCap() throws {
        let frameTS = UInt32(AudioEngine.frameSamples)
        let ssrc: UInt32 = 0x1122_3344
        let prev2 = [UInt8](repeating: 0x22, count: 400)
        let prev1 = [UInt8](repeating: 0x11, count: 400)
        let curr = [UInt8](repeating: 0xAA, count: 400)
        // Total sizes:
        // RED-2: 12 + (4*2+1) + 400 + 400 + 400 = 1221 (> 1162)
        // RED-1: 12 + (4*1+1) + 400 + 400 = 817 (<= 1162)
        var out = [UInt8](repeating: 0, count: AudioEngine.maxREDDatagramBytes)
        let len1 = AudioEngine.packREDMulti(
            redPT: AudioEngine.defaultREDPayloadType,
            primaryPT: AudioEngine.defaultPayloadType,
            marker: false,
            seq: 3,
            ts: 3 * frameTS,
            ssrc: ssrc,
            prev: [(ts: 1 * frameTS, payload: prev2), (ts: 2 * frameTS, payload: prev1)],
            curr: curr,
            into: &out,
            maxBytes: 1162
        )
        XCTAssertEqual(len1, 817, "RED-2 exceeding 1162 must shed n-2 and pack RED-1")
        let unpacked = try XCTUnwrap(AudioEngine.unpackREDBlocks(Data(out.prefix(len1))))
        XCTAssertEqual(unpacked.redundant.count, 1)
        XCTAssertEqual(unpacked.redundant[0].payload, prev1)
        XCTAssertEqual(unpacked.primary, curr)

        // When even RED-1 exceeds cap, packREDMulti returns 0 so caller sends plain Opus.
        let len0 = AudioEngine.packREDMulti(
            redPT: AudioEngine.defaultREDPayloadType,
            primaryPT: AudioEngine.defaultPayloadType,
            marker: false,
            seq: 3,
            ts: 3 * frameTS,
            ssrc: ssrc,
            prev: [(ts: 1 * frameTS, payload: prev2), (ts: 2 * frameTS, payload: prev1)],
            curr: curr,
            into: &out,
            maxBytes: 700
        )
        XCTAssertEqual(len0, 0, "When RED-1 also exceeds cap, packREDMulti must return 0 for plain Opus fallback")
    }

    func testDTXSilenceStatsZeroUnderrunsAndNonDTXPLCCappedAtFiveFrames() throws {
        // 1. Real Opus DTX frame (<= 2 bytes) transitions cleanly to inSilence with zero fake underruns/concealment.
        let toneFrames = try encodeSineOpusFrames(count: 3, dtx: false)
        let enc = try XCTUnwrap(AudioEngine.makeOpusEncoder())
        defer { qa_opus_encoder_destroy(enc) }
        XCTAssertEqual(qa_opus_encoder_set_dtx(enc, 1), 0)

        var dtxFrame: [UInt8]?
        let silencePCM = [Float](repeating: 0, count: AudioEngine.frameSamples)
        var outBuf = [UInt8](repeating: 0, count: AudioEngine.maxOpusFrameBytes)
        for _ in 0..<40 {
            let n = Int(silencePCM.withUnsafeBufferPointer { src in
                outBuf.withUnsafeMutableBufferPointer { dst in
                    qa_opus_encode_float(enc, src.baseAddress, Int32(AudioEngine.frameSamples), dst.baseAddress, Int32(dst.count))
                }
            })
            if n > 0 && n <= 2 {
                dtxFrame = Array(outBuf.prefix(n))
                break
            }
        }
        let dtxPayload = try XCTUnwrap(dtxFrame, "libopus with DTX enabled must emit a <= 2 byte silence/DTX frame")

        let dtxRx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)
        dtxRx.insert(extSeq: 0, ts: 0, payload: toneFrames[0], isRecovered: false, nowMs: 0)
        dtxRx.insert(extSeq: 1, ts: frameTS, payload: dtxPayload, isRecovered: false, nowMs: 20)

        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { dtxRx.popNextFrame(into: $0.baseAddress!) })
        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { dtxRx.popNextFrame(into: $0.baseAddress!) })
        XCTAssertTrue(dtxRx.inSilence)

        // 10 silent ticks after DTX must produce zero fake underruns, losses, concealment, or glitches.
        for _ in 0..<10 {
            XCTAssertFalse(pcm.withUnsafeMutableBufferPointer { dtxRx.popNextFrame(into: $0.baseAddress!) })
        }
        XCTAssertEqual(dtxRx.underruns, 0)
        XCTAssertEqual(dtxRx.packetsLost, 0)
        XCTAssertEqual(dtxRx.concealedMs, 0)
        XCTAssertEqual(dtxRx.currentGlitchMs, 0)

        // 2. Non-DTX loss caps PLC at 5 frames (100 ms); frame 6+ outputs pure zeros.
        let plcRx = try makeReceiver()
        for i in 0..<3 {
            plcRx.insert(extSeq: Int64(i), ts: UInt32(i) * frameTS, payload: toneFrames[i], isRecovered: false, nowMs: UInt64(i * 20))
        }
        for _ in 0..<3 {
            _ = pcm.withUnsafeMutableBufferPointer { plcRx.popNextFrame(into: $0.baseAddress!) }
        }
        var plcFrames = 0
        for miss in 1...8 {
            let didPLC = pcm.withUnsafeMutableBufferPointer { plcRx.popNextFrame(into: $0.baseAddress!) }
            if miss <= 5 {
                if didPLC { plcFrames += 1 }
            } else {
                XCTAssertFalse(didPLC, "Non-DTX PLC must stop after 5 frames (miss \(miss))")
                XCTAssertTrue(pcm.allSatisfy { $0 == 0 }, "Post-cap frames must output pure silence")
            }
        }
        XCTAssertGreaterThan(plcFrames, 0)
    }

    func testNACKRespectsMaxRetriesRetryIntervalAndMaxBatch() throws {
        final class RTCPSink: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var packets: [Data] = []
            func append(_ d: Data) {
                os_unfair_lock_lock(&lock)
                packets.append(d)
                os_unfair_lock_unlock(&lock)
            }
            func all() -> [Data] {
                os_unfair_lock_lock(&lock)
                let copy = packets
                os_unfair_lock_unlock(&lock)
                return copy
            }
        }
        final class Clock: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var now: UInt64 = 1_000
            func get() -> UInt64 {
                os_unfair_lock_lock(&lock)
                defer { os_unfair_lock_unlock(&lock) }
                return now
            }
            func set(_ v: UInt64) {
                os_unfair_lock_lock(&lock)
                now = v
                os_unfair_lock_unlock(&lock)
            }
        }

        func countNACKSeqs(_ compound: Data) -> Int {
            var count = 0
            var pos = 20 // 8B RR + 12B NACK header
            while pos + 4 <= compound.count {
                let blp = (UInt16(compound[pos + 2]) << 8) | UInt16(compound[pos + 3])
                count += 1 + blp.nonzeroBitCount
                pos += 4
            }
            return count
        }

        let frames = try encodeSineOpusFrames(count: 2, dtx: false)
        let audio = AudioEngine()
        defer { audio.stop() }
        let sink = RTCPSink()
        let clock = Clock()
        let ssrc: UInt32 = 0x7788_99AA
        let frameTS = UInt32(AudioEngine.frameSamples)

        audio.workQueue.sync {
            audio.isQUICTransport = { true }
            audio.sendRTCP = { sink.append($0) }
            audio.nowMsProvider = { clock.get() }

            // Seed seq 0.
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: ssrc, payloadType: 96,
                participantID: 1, trackID: 1, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "peer",
                data: makeRTPBytes(seq: 0, ts: 0, ssrc: ssrc, payload: frames[0])
            ))

            // Jump to seq 26 -> 25 missing seqs (1...25). First NACK must cap batch to 16.
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: ssrc, payloadType: 96,
                participantID: 1, trackID: 1, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "peer",
                data: makeRTPBytes(seq: 26, ts: 26 * frameTS, ssrc: ssrc, payload: frames[1])
            ))
            XCTAssertEqual(sink.all().count, 1)
            XCTAssertEqual(countNACKSeqs(sink.all()[0]), AudioEngine.nackMaxBatch)

            // Still < 40 ms since first NACK (lastNackMs=1000): must be throttled by nackMinIntervalMs.
            clock.set(1_020)
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: ssrc, payloadType: 96,
                participantID: 1, trackID: 1, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "peer",
                data: makeRTPBytes(seq: 26, ts: 26 * frameTS, ssrc: ssrc, payload: frames[1])
            ))
            XCTAssertEqual(sink.all().count, 1, "nackMinIntervalMs=40 must suppress NACKs emitted < 40 ms after lastNackMs")

            // At +40 ms (1040 ms): both nackMinIntervalMs and nackRetryIntervalMs (40 ms) have elapsed,
            // so lowest eligible 16 seqs (1..16) are retried (attempt 2).
            clock.set(1_040)
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: ssrc, payloadType: 96,
                participantID: 1, trackID: 1, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "peer",
                data: makeRTPBytes(seq: 26, ts: 26 * frameTS, ssrc: ssrc, payload: frames[1])
            ))
            XCTAssertEqual(sink.all().count, 2)
            XCTAssertEqual(countNACKSeqs(sink.all()[1]), AudioEngine.nackMaxBatch)

            // Still < 40 ms after 1040 -> must suppress retries.
            clock.set(1_070)
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: ssrc, payloadType: 96,
                participantID: 1, trackID: 1, receiverID: 5, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "peer",
                data: makeRTPBytes(seq: 26, ts: 26 * frameTS, ssrc: ssrc, payload: frames[1])
            ))
            XCTAssertEqual(sink.all().count, 2)

            // Advance >= 40 ms between rounds:
            // - 1080: seqs 1..16 (attempt 3, count 16)
            // - 1120: seqs 17..25 (attempt 1, count 9)
            // - 1160: seqs 17..25 (attempt 2, count 9)
            // - 1200: seqs 17..25 (attempt 3, count 9)
            // - 1240+: suppressed (all 25 exhausted maxRetries=3)
            let expectedCounts = [16, 16, 16, 9, 9, 9]
            for round in 1...6 {
                let t = 1_040 + UInt64(round) * 40
                clock.set(t)
                audio.handleInboundRTP(InboundRTPPacket(
                    generation: 1, ssrc: ssrc, payloadType: 96,
                    participantID: 1, trackID: 1, receiverID: 5, layerIndex: 0,
                    trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                    publisherSessionID: "peer",
                    data: makeRTPBytes(seq: 26, ts: 26 * frameTS, ssrc: ssrc, payload: frames[1])
                ))
            }
            let emitted = sink.all()
            XCTAssertEqual(emitted.count, 6, "All missing seqs must stop after maxRetries=3")
            XCTAssertEqual(emitted.map(countNACKSeqs), expectedCounts)
        }
    }

    func testPaddedRTCPNACKParsedAndInvalidPaddingRejected() throws {
        final class PacketSink: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var packets: [Data] = []
            func append(_ d: Data) {
                os_unfair_lock_lock(&lock)
                packets.append(d)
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

        let audio = AudioEngine()
        defer { audio.stop() }
        let enc = try XCTUnwrap(AudioEngine.makeOpusEncoder())
        let sink = PacketSink()
        let primarySSRC: UInt32 = 0x1020_3040
        let rtxSSRC: UInt32 = 0x5060_7080

        audio.workQueue.sync {
            audio.encoder = enc
            audio.sendSSRC = primarySSRC
            audio.sendPT = AudioEngine.defaultPayloadType
            audio.sendSeq = 0
            audio.sendTS = 0
            audio.rtxEnabled = true
            audio.rtxPayloadType = AudioEngine.defaultRTXPayloadType
            audio.rtxSSRC = rtxSSRC
            audio.onRTP = { sink.append($0) }
            for _ in 0..<4 {
                audio.encodeScratch = [Float](repeating: 0.3, count: AudioEngine.frameSamples)
                audio.encodeFrame()
            }
        }
        sink.clear()

        func buildNACK(senderSSRC: UInt32, mediaSSRC: UInt32, pid: UInt16, blp: UInt16, rrPadded: Bool, nackPadded: Bool, padBytes: [UInt8]) -> Data {
            var out = Data()
            out.append(contentsOf: [rrPadded ? 0xA0 : 0x80, 201, 0x00, 0x01])
            out.append(contentsOf: [
                UInt8(truncatingIfNeeded: senderSSRC >> 24), UInt8(truncatingIfNeeded: senderSSRC >> 16),
                UInt8(truncatingIfNeeded: senderSSRC >> 8), UInt8(truncatingIfNeeded: senderSSRC),
            ])
            let fciCount = 1
            let padWords = padBytes.count / 4
            let nackWords = 2 + fciCount + padWords
            out.append(contentsOf: [
                nackPadded ? 0xA1 : 0x81, 205,
                UInt8(truncatingIfNeeded: nackWords >> 8), UInt8(truncatingIfNeeded: nackWords),
            ])
            out.append(contentsOf: [
                UInt8(truncatingIfNeeded: senderSSRC >> 24), UInt8(truncatingIfNeeded: senderSSRC >> 16),
                UInt8(truncatingIfNeeded: senderSSRC >> 8), UInt8(truncatingIfNeeded: senderSSRC),
                UInt8(truncatingIfNeeded: mediaSSRC >> 24), UInt8(truncatingIfNeeded: mediaSSRC >> 16),
                UInt8(truncatingIfNeeded: mediaSSRC >> 8), UInt8(truncatingIfNeeded: mediaSSRC),
                UInt8(truncatingIfNeeded: pid >> 8), UInt8(truncatingIfNeeded: pid),
                UInt8(truncatingIfNeeded: blp >> 8), UInt8(truncatingIfNeeded: blp),
            ])
            out.append(contentsOf: padBytes)
            return out
        }

        // Valid RFC 3550 padded final sub-packet: padBytes encodes seq=2 in first 2 bytes, last byte = 4.
        // Without stripping padding, seq=2 would also be falsely retransmitted.
        let validPadded = buildNACK(
            senderSSRC: 0xDEAD_BEEF,
            mediaSSRC: primarySSRC,
            pid: 1,
            blp: 0,
            rrPadded: false,
            nackPadded: true,
            padBytes: [0x00, 0x02, 0x00, 0x04]
        )
        audio.workQueue.sync { audio.handleInboundRTCP(validPadded) }
        XCTAssertEqual(sink.all().count, 1, "Valid padded NACK must retransmit PID=1 and ignore trailing pad bytes")
        if let rtx = sink.all().first {
            let osn = (UInt16(rtx[12]) << 8) | UInt16(rtx[13])
            XCTAssertEqual(osn, 1)
        }
        sink.clear()

        // Invalid: P=1 on non-final RR sub-packet.
        let nonFinalPad = buildNACK(
            senderSSRC: 0xDEAD_BEEF,
            mediaSSRC: primarySSRC,
            pid: 1,
            blp: 0,
            rrPadded: true,
            nackPadded: false,
            padBytes: []
        )
        audio.workQueue.sync { audio.handleInboundRTCP(nonFinalPad) }
        XCTAssertTrue(sink.all().isEmpty, "Non-final padded RTCP sub-packet must be rejected")

        // Invalid: pad count == 0.
        let zeroPad = buildNACK(
            senderSSRC: 0xDEAD_BEEF,
            mediaSSRC: primarySSRC,
            pid: 1,
            blp: 0,
            rrPadded: false,
            nackPadded: true,
            padBytes: [0x00, 0x00, 0x00, 0x00]
        )
        audio.workQueue.sync { audio.handleInboundRTCP(zeroPad) }
        XCTAssertTrue(sink.all().isEmpty, "pad == 0 must be rejected")

        // Invalid: pad count > subLen - 4.
        let overPad = buildNACK(
            senderSSRC: 0xDEAD_BEEF,
            mediaSSRC: primarySSRC,
            pid: 1,
            blp: 0,
            rrPadded: false,
            nackPadded: true,
            padBytes: [0x00, 0x00, 0x00, 0xFF]
        )
        audio.workQueue.sync { audio.handleInboundRTCP(overPad) }
        XCTAssertTrue(sink.all().isEmpty, "pad > subLen - 4 must be rejected")
    }

    func testPlayoutToFullDuplexUpgradePreservesReceiversAndResetsUplink() throws {
        let audio = AudioEngine()
        audio.managesAudioSession = false
        defer { audio.stop() }
        let rx = try makeReceiver()

        audio.workQueue.sync {
            #if os(iOS)
            audio.startEngine = { _ in }
            #endif
            audio.receivers[1] = rx
            audio.sendSeq = 42
            audio.sendTS = 9_600
            try? audio.startLocked(
                ssrc: 0x1122_3344,
                payloadType: AudioEngine.defaultPayloadType,
                preserveClock: false,
                preserveReceivers: true,
                reconfigureSession: false,
                captureEnabled: false,
                onRTP: { _ in }
            )
            XCTAssertTrue(audio.receivers[1] === rx, "Upgrading with preserveReceivers: true must keep existing ReceiverState")
            XCTAssertEqual(audio.sendSeq, 0, "Uplink sequence must initialize cleanly when preserveClock is false")
            XCTAssertEqual(audio.sendTS, 0, "Uplink timestamp must initialize cleanly when preserveClock is false")
        }
    }

    func testMalformedREDPacketDoesNotAdvanceSeqOrInsertMissingGaps() throws {
        final class RTCPSink: @unchecked Sendable {
            private var lock = os_unfair_lock()
            var packets: [Data] = []
            func append(_ d: Data) {
                os_unfair_lock_lock(&lock)
                packets.append(d)
                os_unfair_lock_unlock(&lock)
            }
            func all() -> [Data] {
                os_unfair_lock_lock(&lock)
                let copy = packets
                os_unfair_lock_unlock(&lock)
                return copy
            }
        }

        let frames = try encodeSineOpusFrames(count: 2, dtx: false)
        let audio = AudioEngine()
        defer { audio.stop() }
        let rtcpSink = RTCPSink()
        let primarySSRC: UInt32 = 0x4455_6677
        let frameTS = UInt32(AudioEngine.frameSamples)

        audio.workQueue.sync {
            audio.isQUICTransport = { true }
            audio.sendRTCP = { rtcpSink.append($0) }

            // Seed valid packet seq 0.
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: 96,
                participantID: 1, trackID: 1, receiverID: 7, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: false,
                publisherSessionID: "peer",
                data: makeRTPBytes(seq: 0, ts: 0, ssrc: primarySSRC, payload: frames[0])
            ))
            let rx = audio.receivers[7]!
            XCTAssertEqual(rx.maxExtSeq, 0)
            XCTAssertTrue(rx.missingSeqs.isEmpty)

            // Malformed RED packet at seq 5: redundant header claims blockLen=500 but only 1 byte follows.
            let badREDPayload: [UInt8] = [0x80 | 96, 0x0F, 0x01, 0xF4, 96, 0xAA]
            audio.handleInboundRTP(InboundRTPPacket(
                generation: 1, ssrc: primarySSRC, payloadType: 63,
                participantID: 1, trackID: 1, receiverID: 7, layerIndex: 0,
                trackType: .audio, codec: .opus, isRTX: false, isRED: true,
                publisherSessionID: "peer",
                data: makeRTPBytes(pt: 63, seq: 5, ts: 5 * frameTS, ssrc: primarySSRC, payload: badREDPayload)
            ))
            XCTAssertEqual(rx.maxExtSeq, 0, "Malformed RED must NOT advance maxExtSeq")
            XCTAssertTrue(rx.missingSeqs.isEmpty, "Malformed RED must NOT insert missing NACK gaps")
        }
        XCTAssertTrue(rtcpSink.all().isEmpty, "Malformed RED must NOT trigger NACKs")
    }

    func testThreeByteOpusSilenceTreatedAsDTX() throws {
        let toneFrames = try encodeSineOpusFrames(count: 2, dtx: false)
        let rx = try makeReceiver()
        let frameTS = UInt32(AudioEngine.frameSamples)
        let silence3: [UInt8] = [0xf8, 0xff, 0xfe]

        rx.insert(extSeq: 0, ts: 0, payload: toneFrames[0], isRecovered: false, nowMs: 0)
        rx.insert(extSeq: 1, ts: frameTS, payload: silence3, isRecovered: false, nowMs: 20)

        var pcm = [Float](repeating: 0, count: AudioEngine.frameSamples)
        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        XCTAssertFalse(rx.inSilence)
        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        XCTAssertTrue(rx.inSilence, "3-byte Opus silence [0xf8, 0xff, 0xfe] must set inSilence")

        // Subsequent missing frames after 3-byte Opus silence stay cleanly silent with zero underruns/loss.
        for _ in 0..<5 {
            XCTAssertFalse(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        }
        XCTAssertEqual(rx.underruns, 0)
        XCTAssertEqual(rx.packetsLost, 0)
        XCTAssertEqual(rx.concealedMs, 0)

        // Verify non-DTX 3-byte payload does NOT match the exact silence pattern.
        let nonSilence: [UInt8] = [0xf8, 0x00, 0x01]
        XCTAssertFalse(nonSilence.withUnsafeBufferPointer {
            AudioEngine.ReceiverState.isOpusDTXSilence($0.baseAddress!, count: $0.count)
        })
        XCTAssertTrue(silence3.withUnsafeBufferPointer {
            AudioEngine.ReceiverState.isOpusDTXSilence($0.baseAddress!, count: $0.count)
        })
    }
}
