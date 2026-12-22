import XCTest
import AudioToolbox
import QuicAudioSignalCore
@testable import QuicAudioSignal

final class QASignalAudioTests: XCTestCase {
    private static let errNoDataNow: OSStatus = 0x21646174 // '!dat'

    private final class EncBox {
        let ptr: UnsafeMutablePointer<Float>
        var available = false
        init() {
            ptr = .allocate(capacity: QASignalAudio.frameSamples)
            ptr.initialize(repeating: 0, count: QASignalAudio.frameSamples)
        }
        deinit {
            ptr.deinitialize(count: QASignalAudio.frameSamples)
            ptr.deallocate()
        }
    }

    private func encodeSineOpusFrames(count: Int, freqHz: Double = 440.0, amplitude: Float = 0.5) throws -> [[UInt8]] {
        guard let enc = QASignalAudio.makeOpusEncoder() else {
            throw XCTSkip("Opus AudioConverter encoder unavailable on this platform")
        }
        defer { AudioConverterDispose(enc) }

        let box = EncBox()
        var outBuf = [UInt8](repeating: 0, count: QASignalAudio.maxOpusFrameBytes)
        var frames: [[UInt8]] = []
        frames.reserveCapacity(count)

        for frameIdx in 0..<count {
            let base = frameIdx * QASignalAudio.frameSamples
            for i in 0..<QASignalAudio.frameSamples {
                let t = Double(base + i) / QASignalAudio.sampleRate
                box.ptr[i] = amplitude * Float(sin(2.0 * .pi * freqHz * t))
            }
            box.available = true

            var desc = AudioStreamPacketDescription()
            var outPackets: UInt32 = 1
            let status: OSStatus = outBuf.withUnsafeMutableBufferPointer { dst in
                var abl = AudioBufferList(
                    mNumberBuffers: 1,
                    mBuffers: AudioBuffer(
                        mNumberChannels: 1,
                        mDataByteSize: UInt32(dst.count),
                        mData: dst.baseAddress
                    )
                )
                return AudioConverterFillComplexBuffer(enc, { _, ioPackets, ioData, _, userData in
                    guard let userData else { return -1 }
                    let b = Unmanaged<EncBox>.fromOpaque(userData).takeUnretainedValue()
                    if !b.available {
                        ioPackets.pointee = 0
                        return QASignalAudioTests.errNoDataNow
                    }
                    b.available = false
                    ioPackets.pointee = UInt32(QASignalAudio.frameSamples)
                    ioData.pointee.mBuffers.mNumberChannels = 1
                    ioData.pointee.mBuffers.mDataByteSize = UInt32(QASignalAudio.frameSamples * MemoryLayout<Float>.size)
                    ioData.pointee.mBuffers.mData = UnsafeMutableRawPointer(b.ptr)
                    return noErr
                }, Unmanaged.passUnretained(box).toOpaque(), &outPackets, &abl, &desc)
            }
            let len = (status == noErr || status == Self.errNoDataNow) ? Int(desc.mDataByteSize) : 0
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

    private func makeReceiver() throws -> QASignalAudio.ReceiverState {
        guard let rx = QASignalAudio.ReceiverState(
            receiverID: 1, participantID: 2, ssrc: 0x11223344, trackID: 10, sourceEpoch: 1
        ) else {
            throw XCTSkip("Opus AudioConverter decoder unavailable on this platform")
        }
        return rx
    }

    // MARK: - AudioToolbox Opus encode -> decode roundtrip

    func testOpusEncodeDecodeRoundtrip() throws {
        let opusFrames = try encodeSineOpusFrames(count: 10)
        let rx = try makeReceiver()
        var pcm = [Float](repeating: 0, count: QASignalAudio.frameSamples)
        var maxRMS: Float = 0

        for (i, payload) in opusFrames.enumerated() {
            rx.insert(extSeq: Int64(i), ts: UInt32(i * QASignalAudio.frameSamples), payload: payload, isRecovered: false, nowMs: UInt64(i * 20))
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
                ts: UInt32(i * QASignalAudio.frameSamples),
                payload: payload,
                isRecovered: false,
                nowMs: UInt64(i * 20)
            )
        }

        XCTAssertEqual(rx.jitter.count, 10)
        XCTAssertEqual(rx.nextPlayTS, UInt32(2 * QASignalAudio.frameSamples), "nextPlayTS must advance past evicted frames to earliest retained timestamp")
        XCTAssertEqual(rx.packetsLost, 2, "Only the 2 evicted frames should be counted as lost")
        XCTAssertEqual(rx.underruns, 0)
        XCTAssertEqual(rx.concealedMs, 0)

        var pcm = [Float](repeating: 0, count: QASignalAudio.frameSamples)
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
        let frameTS = UInt32(QASignalAudio.frameSamples)

        // Start playback at ts=0 by inserting ts=0 and ts=960, then immediately pop ts=0
        // so nextPlayTS=960. Insert 10 future frames [1920..10560] (gap at 960), then trigger
        // overflow with 11520 -> evicts 1920, skipping both 960 and 1920 -> nextPlayTS=2880.
        rx.insert(extSeq: 0, ts: 0, payload: opusFrames[0], isRecovered: false, nowMs: 0)
        rx.insert(extSeq: 1, ts: frameTS, payload: opusFrames[1], isRecovered: false, nowMs: 20)
        var pcm = [Float](repeating: 0, count: QASignalAudio.frameSamples)
        XCTAssertTrue(pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) })
        // Remove 960? Instead just advance past 960 via overflow after filling without 960.
        rx.jitter.removeValue(forKey: frameTS)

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
        let frameTS = UInt32(QASignalAudio.frameSamples)

        // Frame 0 valid, frame 1 missing (PLC), frame 2 valid, frame 3 corrupt.
        rx.insert(extSeq: 0, ts: 0, payload: opusFrames[0], isRecovered: false, nowMs: 0)
        rx.insert(extSeq: 2, ts: 2 * frameTS, payload: opusFrames[1], isRecovered: false, nowMs: 20)
        rx.insert(extSeq: 3, ts: 3 * frameTS, payload: [0xFF, 0xFF], isRecovered: false, nowMs: 40)

        var pcm = [Float](repeating: 0, count: QASignalAudio.frameSamples)
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.playedMs, 20)
        XCTAssertEqual(rx.concealedMs, 0)

        // Missing frame 1 -> PLC interval must advance BOTH playedMs and concealedMs.
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.playedMs, 40)
        XCTAssertEqual(rx.concealedMs, 20)
        XCTAssertLessThanOrEqual(rx.concealedMs, rx.playedMs)
        XCTAssertEqual(rx.packetsLost, 1)
        XCTAssertEqual(rx.underruns, 1)

        // Valid frame 2.
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.playedMs, 60)
        XCTAssertEqual(rx.concealedMs, 20)

        // Corrupt frame 3.
        _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
        XCTAssertEqual(rx.playedMs, 80)
        XCTAssertEqual(rx.concealedMs, 40)
        XCTAssertLessThanOrEqual(rx.concealedMs, rx.playedMs)

        // Starvation through 15 consecutive misses -> rebuffer, playedMs advances every tick.
        for _ in 0..<15 {
            _ = pcm.withUnsafeMutableBufferPointer { rx.popNextFrame(into: $0.baseAddress!) }
            XCTAssertLessThanOrEqual(rx.concealedMs, rx.playedMs)
        }
        XCTAssertNil(rx.nextPlayTS, "300 ms starvation must reset nextPlayTS for rebuffering")
        XCTAssertEqual(rx.playedMs, 80 + 15 * 20)
        XCTAssertEqual(rx.concealedMs, 40 + 15 * 20)
    }

    // MARK: - Non-zero Data.startIndex slice handling in RTP and RED

    func testNonZeroStartIndexDataSliceInRTPAndRED() throws {
        let opusFrames = try encodeSineOpusFrames(count: 3)
        let audio = QASignalAudio()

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
        let redLen = redBuf.withUnsafeMutableBufferPointer { dst in
            opusFrames[2].withUnsafeBufferPointer { prim in
                opusFrames[1].withUnsafeBufferPointer { prev in
                    qa_signal_pack_red(
                        111, 3, UInt32(2 * QASignalAudio.frameSamples), 0xAABBCCDD,
                        96, false, prim.baseAddress, prim.count,
                        96, UInt16(QASignalAudio.frameSamples), prev.baseAddress, prev.count,
                        dst.baseAddress, dst.count
                    )
                }
            }
        }
        XCTAssertGreaterThan(redLen, 12)
        let redOuter = Data(repeating: 0xAA, count: 23) + Data(redBuf.prefix(redLen)) + Data(repeating: 0xBB, count: 5)
        let redSlice = redOuter[23..<(23 + redLen)]
        XCTAssertEqual(redSlice.startIndex, 23)

        let pkt1 = QASignalInboundRTPPacket(
            generation: 1, ssrc: 0xAABBCCDD, payloadType: 96,
            participantID: 2, trackID: 10, receiverID: 5, layerIndex: 0,
            trackType: .audio, codec: .opus, isRTX: false, isRED: false, data: rtpSlice
        )
        let pkt2 = QASignalInboundRTPPacket(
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
            var pcm = [Float](repeating: 0, count: QASignalAudio.frameSamples)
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
        let audio = QASignalAudio()
        audio.managesAudioSession = false
        let rx = try makeReceiver()
        let frameTS = UInt32(QASignalAudio.frameSamples)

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
            XCTAssertEqual(audio.playoutRing.available(), QASignalAudio.frameSamples)
        }
    }

    // MARK: - I3: Failed restart on interruption .ended rolls back via stopLocked

    func testFailedInterruptionRestartRollsBackStarted() throws {
        #if os(iOS)
        // Case A: AVAudioSession.setActive(true) throws.
        let audioA = QASignalAudio()
        audioA.managesAudioSession = true
        audioA.workQueue.sync {
            audioA.started = true
            audioA.interrupted = true
            audioA.sessionGen = 5
            audioA.activateSession = { throw QASignalError.audioStartFailed("session denied") }
            audioA.startEngine = { _ in }
            audioA.handleInterruption(began: false, expectedGen: 5)
            XCTAssertFalse(audioA.started, "Failed setActive(true) must roll back started to false")
            XCTAssertFalse(audioA.interrupted)
            XCTAssertEqual(audioA.sessionGen, 6)
        }

        // Case B: engine.start() throws.
        let audioB = QASignalAudio()
        audioB.managesAudioSession = false
        audioB.workQueue.sync {
            audioB.started = true
            audioB.interrupted = true
            audioB.sessionGen = 7
            audioB.startEngine = { _ in throw QASignalError.audioStartFailed("engine failed") }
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
        let audio = QASignalAudio()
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
}
