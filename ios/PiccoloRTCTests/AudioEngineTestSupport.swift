import Foundation
import PiccoloTransportBridge
import QuicAudioSignalCore
@testable import PiccoloRTC

extension AudioEngine.FloatRing {
    func available() -> Int { PiccoloFloatRingAvailable(raw) }
}

extension PiccoloAudioController {
    var localSSRC: UInt32 { withLock { _localSSRC } }
    var localRTXSSRC: UInt32 { withLock { _localRTXSSRC } }
    var isRunning: Bool { withLock { _isRunning } }
    var lifecycleEpoch: UInt64 { withLock { _lifecycleEpoch } }
}

extension AudioEngine.ReceiverState {
    func removeJitterEntry(forKey ts: UInt32) {
        if let removed = jitter.removeValue(forKey: ts) {
            releaseSlot(removed.slot)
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
}

extension AudioEngine {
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
}
