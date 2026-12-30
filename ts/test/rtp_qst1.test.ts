import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  AdaptiveRed,
  BitrateController,
  encodeNackCompound,
  encodeRtpPacket,
  isPayloadTypeMuxSafe,
  isRtcp,
  NackTracker,
  packRedMultiPacket,
  packRedPacket,
  packRtxPacket,
  parseNacks,
  parseReceiverReportLoss,
  parseRtpPacket,
  RED_PAYLOAD_TYPE,
  rewriteRtpSsrc,
  RTX_PAYLOAD_TYPE,
  RtpAudioPacketizer,
  RtxHistory,
  unpackRedPacket,
  unwrapRtxPacket,
} from "../src/rtp.ts";
import { decodeStatsReport, encodeStatsReport, getQuicVarint, putQuicVarint } from "../src/qst1.ts";
import { parseRtcpCompound, reportRtt } from "../src/rtcp.ts";
import { MAX_STATS_FRAME, STATS_FLAG_HAS_EXT, STATS_VERSION } from "../src/types.ts";
import { decodeUvarint, VarintFrameReader } from "../src/wire.ts";

describe("RTP & QST1", () => {
  it("roundtrips RTP headers with CSRC, RFC 8285 extension, and padding", () => {
    const payload = new Uint8Array([0xf8, 0xaa, 0xbb, 0xcc, 0xdd]);
    const ext = new Uint8Array([0x10, 0x5f, 0x00, 0x00]);
    const raw = encodeRtpPacket({
      payloadType: 111,
      sequenceNumber: 0x1234,
      timestamp: 0x89ab_cdef,
      ssrc: 0xdead_beef,
      marker: true,
      csrcs: [0x1111_2222, 0x3333_4444],
      extensionProfile: 0xbede,
      extensionData: ext,
      payload,
    });
    const parsed = parseRtpPacket(raw);
    assert.equal(parsed.version, 2);
    assert.equal(parsed.marker, true);
    assert.equal(parsed.payloadType, 111);
    assert.equal(parsed.sequenceNumber, 0x1234);
    assert.equal(parsed.timestamp, 0x89ab_cdef);
    assert.equal(parsed.ssrc, 0xdead_beef);
    assert.deepEqual(parsed.csrcs, [0x1111_2222, 0x3333_4444]);
    assert.equal(parsed.extensionProfile, 0xbede);
    assert.deepEqual(parsed.extensionData, ext);
    assert.deepEqual(parsed.payload, payload);

    // Add padding and verify strip.
    const padded = new Uint8Array(raw.length + 3);
    padded.set(raw, 0);
    padded[0] = padded[0]! | 0x20;
    padded[padded.length - 1] = 3;
    assert.deepEqual(parseRtpPacket(padded).payload, payload);

    // SSRC rewrite.
    const rewritten = rewriteRtpSsrc(raw, 0x0102_0304);
    assert.equal(parseRtpPacket(rewritten).ssrc, 0x0102_0304);
    assert.equal(parseRtpPacket(raw).ssrc, 0xdead_beef);
  });

  it("demuxes RTCP per RFC 5761 and checks mux-safe payload types", () => {
    assert.equal(isRtcp(new Uint8Array([0x80, 200, 0, 1])), true);
    assert.equal(isRtcp(new Uint8Array([0x80, 223, 0, 1])), true);
    assert.equal(isRtcp(new Uint8Array([0x80, 111, 0, 1])), false);
    assert.equal(isPayloadTypeMuxSafe(111), true);
    assert.equal(isPayloadTypeMuxSafe(0), true);
    assert.equal(isPayloadTypeMuxSafe(64), false);
    assert.equal(isPayloadTypeMuxSafe(95), false);
  });

  it("packetizes audio frames with wrapping seq and advancing timestamp", () => {
    const p = new RtpAudioPacketizer({
      ssrc: 0xa121_a001,
      payloadType: 111,
      initialSequence: 0xffff,
      initialTimestamp: 1000,
    });
    const pkt1 = parseRtpPacket(p.packetize(new Uint8Array([1, 2]), 960, true));
    const pkt2 = parseRtpPacket(p.packetize(new Uint8Array([3, 4]), 960, false));
    assert.equal(pkt1.sequenceNumber, 0xffff);
    assert.equal(pkt1.marker, true);
    assert.equal(pkt1.timestamp, 1000);
    assert.equal(pkt2.sequenceNumber, 0);
    assert.equal(pkt2.marker, false);
    assert.equal(pkt2.timestamp, 1960);
  });

  it("roundtrips QST1 stats reports, AudioHealth TLV, and skips unknown TLVs", () => {
    for (const v of [0n, 63n, 64n, 16383n, 16384n, 1_073_741_823n, 1_073_741_824n, 4_611_686_018_427_387_903n]) {
      const buf: number[] = [];
      putQuicVarint(v, buf);
      assert.deepEqual(getQuicVarint(Uint8Array.from(buf)), { value: v, consumed: buf.length });
    }

    assert.throws(() => getQuicVarint(Uint8Array.of(1), -1), /truncated/);
    const report = {
      seq: 7,
      isFinal: true,
      tracks: [
        {
          trackId: 1,
          sourceEpoch: 2,
          playedMs: 4200,
          concealedMs: 40,
          underruns: 1,
          bufferMs: 60,
          packetsLost: 3,
          packetsRecovered: 2,
        },
      ],
      health: { maxGlitchMs: 25, uplinkDrops: 4 },
    };
    const encoded = encodeStatsReport(report);
    assert.deepEqual(decodeStatsReport(encoded), report);

    // Append an unknown extension TLV (type=99, len=3, payload=[1,2,3]) and ensure it is skipped.
    const withUnknown: number[] = [...encoded];
    withUnknown[0] = (STATS_VERSION << 4) | STATS_FLAG_HAS_EXT | (encoded[0]! & 0x01);
    putQuicVarint(99, withUnknown);
    putQuicVarint(3, withUnknown);
    withUnknown.push(1, 2, 3);
    assert.deepEqual(decodeStatsReport(Uint8Array.from(withUnknown)), report);

    // Validation rejections.
    assert.throws(() => encodeStatsReport({ seq: 0, tracks: [] }));
    assert.throws(() =>
      encodeStatsReport({
        seq: 1,
        tracks: [
          { trackId: 1, sourceEpoch: 1, playedMs: 10, concealedMs: 0, underruns: 0, bufferMs: 0, packetsLost: 0, packetsRecovered: 0 },
          { trackId: 1, sourceEpoch: 1, playedMs: 10, concealedMs: 0, underruns: 0, bufferMs: 0, packetsLost: 0, packetsRecovered: 0 },
        ],
      }),
    );
  });

  it("packs and unpacks RFC 2198 RED packets with bounds enforcement", () => {
    assert.equal(RED_PAYLOAD_TYPE, 63);
    const prev = new Uint8Array([0xaa, 0xbb, 0xcc]);
    const curr = new Uint8Array([0xdd, 0xee]);
    const red = packRedPacket({
      primaryPt: 96,
      marker: true,
      seq: 10,
      ts: 9600,
      ssrc: 0x1122_3344,
      prevTs: 9600 - 960,
      prevPayload: prev,
      currPayload: curr,
    });
    assert.ok(red);
    const hdr = parseRtpPacket(red);
    assert.equal(hdr.payloadType, RED_PAYLOAD_TYPE);
    assert.equal(hdr.marker, true);
    assert.equal(hdr.sequenceNumber, 10);

    const blocks = unpackRedPacket(red, 96);
    assert.ok(blocks);
    assert.equal(blocks.length, 2);
    assert.equal(blocks[0]!.seq, 9);
    assert.equal(blocks[0]!.ts, 9600 - 960);
    assert.equal(blocks[0]!.pt, 96);
    assert.equal(blocks[0]!.isRecovered, true);
    assert.deepEqual(blocks[0]!.payload, prev);
    assert.equal(blocks[1]!.seq, 10);
    assert.equal(blocks[1]!.ts, 9600);
    assert.equal(blocks[1]!.pt, 96);
    assert.equal(blocks[1]!.isRecovered, false);
    assert.deepEqual(blocks[1]!.payload, curr);

    // Mismatched expected PT rejected.
    assert.equal(unpackRedPacket(red, 111), null);
    // Timestamp offset >= 16384 rejected.
    assert.equal(
      packRedPacket({
        primaryPt: 96,
        seq: 11,
        ts: 20_000,
        ssrc: 1,
        prevTs: 20_000 - 16_384,
        prevPayload: prev,
        currPayload: curr,
      }),
      null,
    );
    // Previous payload > 1023 bytes rejected.
    assert.equal(
      packRedPacket({
        primaryPt: 96,
        seq: 12,
        ts: 20_000,
        ssrc: 1,
        prevTs: 19_040,
        prevPayload: new Uint8Array(1024).fill(1),
        currPayload: curr,
      }),
      null,
    );
  });

  it("packs and unwraps RFC 4588 RTX packets and validates length >= 2", () => {
    assert.equal(RTX_PAYLOAD_TYPE, 112);
    const orig = new Uint8Array([0x01, 0x02, 0x03, 0x04]);
    const rtx = packRtxPacket({
      marker: true,
      rtxSeq: 7,
      ts: 4800,
      rtxSsrc: 0x9999_0001,
      origSeq: 512,
      origPayload: orig,
    });
    assert.ok(rtx);
    const parsedRtx = parseRtpPacket(rtx);
    assert.equal(parsedRtx.payloadType, RTX_PAYLOAD_TYPE);
    assert.equal(parsedRtx.ssrc, 0x9999_0001);
    assert.equal(parsedRtx.sequenceNumber, 7);

    const unwrapped = unwrapRtxPacket(rtx, 0x1111_2222, 96);
    assert.ok(unwrapped);
    assert.equal(unwrapped.origSeq, 512);
    assert.equal(unwrapped.ts, 4800);
    assert.equal(unwrapped.marker, true);
    assert.deepEqual(unwrapped.payload, orig);
    const clean = parseRtpPacket(unwrapped.rtp);
    assert.equal(clean.ssrc, 0x1111_2222);
    assert.equal(clean.payloadType, 96);
    assert.equal(clean.sequenceNumber, 512);
    assert.deepEqual(clean.payload, orig);

    // Payload < 2 bytes rejected.
    const tooShort = encodeRtpPacket({
      payloadType: RTX_PAYLOAD_TYPE,
      sequenceNumber: 8,
      timestamp: 4800,
      ssrc: 0x9999_0001,
      payload: new Uint8Array([0x01]),
    });
    assert.equal(unwrapRtxPacket(tooShort, 0x1111_2222, 96), null);
  });

  it("roundtrips RTCP Generic NACK compounds, RtxHistory ring, and rate-limited NackTracker", () => {
    const compound = encodeNackCompound(0xaaa, 0xbbb, [10, 11, 13, 26, 40]);
    assert.equal(isRtcp(compound), true);
    assert.equal(compound[1], 201); // starts with empty RR
    assert.deepEqual(
      parseNacks(compound).map((n) => ({ mediaSsrc: n.mediaSsrc, seq: n.seq })).sort((a, b) => a.seq - b.seq),
      [10, 11, 13, 26, 40].map((seq) => ({ mediaSsrc: 0xbbb, seq })),
    );

    const hist = new RtxHistory();
    const buf = new Uint8Array([9, 8, 7]);
    hist.store(1, 960, false, buf);
    buf[0] = 0xff; // history must own a copy
    assert.deepEqual(hist.lookup(1)?.payload, new Uint8Array([9, 8, 7]));
    hist.store(65, 960 * 65, true, new Uint8Array([4, 5])); // overwrites slot 1
    assert.equal(hist.lookup(1), undefined);
    assert.deepEqual(hist.lookup(65)?.payload, new Uint8Array([4, 5]));

    const tracker = new NackTracker({ minIntervalMs: 20, maxSeqsPerNack: 16 });
    assert.deepEqual(tracker.record(100, 1000), []);
    assert.deepEqual(tracker.record(125, 1000).length, 16); // capped at 16 seqs/NACK
    assert.deepEqual(tracker.record(126, 1010), []); // rate-limited within 20ms
    const retry = tracker.record(127, 1025);
    assert.ok(retry.length > 0 && retry.length <= 16);
    tracker.markReceived(101);
    assert.equal(tracker.record(128, 1050).includes(101), false);
  });

  it("validates and strips RFC 3550 RTCP padding in parseNacks", () => {
    // Valid padded NACK as final sub-packet (4B trailing padding).
    const base = encodeNackCompound(0xaaa, 0xbbb, [42, 43]);
    const padded = new Uint8Array(base.length + 4);
    padded.set(base, 0);
    // Second sub-packet starts at offset 8 (after 8B empty RR).
    padded[8] = padded[8]! | 0x20;
    const view = new DataView(padded.buffer, padded.byteOffset, padded.byteLength);
    const oldWords = view.getUint16(10, false);
    view.setUint16(10, oldWords + 1, false);
    padded[padded.length - 1] = 4;
    assert.deepEqual(
      parseNacks(padded).map((n) => n.seq).sort((a, b) => a - b),
      [42, 43],
    );

    // Malformed: P=1 on non-final sub-packet (empty RR with trailing NACK) must be rejected.
    const badNonFinal = encodeNackCompound(0xaaa, 0xbbb, [7]);
    badNonFinal[0] = badNonFinal[0]! | 0x20;
    badNonFinal[7] = 1;
    assert.deepEqual(parseNacks(badNonFinal), []);

    // Malformed: pad length 0 on final sub-packet.
    const badZero = padded.slice();
    badZero[badZero.length - 1] = 0;
    assert.deepEqual(parseNacks(badZero), []);

    // Malformed: pad length > lenBytes - 4 on final sub-packet.
    const badOverflow = padded.slice();
    badOverflow[badOverflow.length - 1] = (oldWords + 2) * 4;
    assert.deepEqual(parseNacks(badOverflow), []);
    assert.deepEqual(parseNacks(new Uint8Array([...base, 0])), []);
  });

  it("sheds oldest RED frames to fit maxBytes and preserves NackTracker cooldown on recovered gaps", () => {
    const f1 = new Uint8Array(400).fill(1);
    const f2 = new Uint8Array(400).fill(2);
    const f3 = new Uint8Array(400).fill(3);
    // With maxBytes = 830, n-2 (400B) + n-1 (400B) + n (400B) doesn't fit; n-1 + n = 817B fits.
    const red = packRedMultiPacket({
      primaryPt: 111,
      seq: 3,
      ts: 2880,
      ssrc: 0x1234,
      prev: [
        { ts: 960, payload: f1 },
        { ts: 1920, payload: f2 },
      ],
      currPayload: f3,
      maxBytes: 830,
    });
    assert.ok(red && red.length <= 830);
    const blocks = unpackRedPacket(red, 111);
    assert.ok(blocks);
    assert.equal(blocks.length, 2);
    assert.equal(blocks[0]!.seq, 2);
    assert.equal(blocks[1]!.seq, 3);

    // Primary alone larger than maxBytes returns null.
    assert.equal(
      packRedMultiPacket({
        primaryPt: 111,
        seq: 4,
        ts: 3840,
        ssrc: 0x1234,
        prev: [{ ts: 2880, payload: f3 }],
        currPayload: new Uint8Array(500).fill(4),
        maxBytes: 400,
      }),
      null,
    );

    // recordSeq + markReceived + collect must NOT burn NACK cooldown when RED covers the gap.
    const tracker = new NackTracker({ minIntervalMs: 20, retryIntervalMs: 40 });
    tracker.recordSeq(1);
    tracker.recordSeq(3);
    tracker.markReceived(2);
    assert.deepEqual(tracker.collect(1000), []);
    // Real gap immediately 5ms later emits without waiting 20ms cooldown.
    tracker.recordSeq(5);
    assert.deepEqual(tracker.collect(1005), [4]);
    // Per-seq 40ms retry cooldown suppresses re-NACK of seq 4 at +25ms, emits at +45ms.
    assert.deepEqual(tracker.collect(1030), []);
    assert.deepEqual(tracker.collect(1045), [4]);
  });

  it("packRedMultiPacket returns null when all redundant frames are dropped and MAX_STATS_FRAME is 600", () => {
    assert.equal(MAX_STATS_FRAME, 600);
    assert.equal(
      packRedMultiPacket({
        primaryPt: 111,
        seq: 5,
        ts: 20_000,
        ssrc: 0x1234,
        prev: [{ ts: 0, payload: new Uint8Array([1, 2, 3]) }],
        currPayload: new Uint8Array([4, 5, 6]),
        maxBytes: 1200,
      }),
      null,
    );
    assert.equal(
      packRedMultiPacket({
        primaryPt: 111,
        seq: 6,
        ts: 1920,
        ssrc: 0x1234,
        prev: [{ ts: 960, payload: new Uint8Array(500).fill(1) }],
        currPayload: new Uint8Array(100).fill(2),
        maxBytes: 200,
      }),
      null,
    );
  });

  it("raises RED to 2 for late retransmissions only while loss is recent", () => {
    const ar = new AdaptiveRed();
    assert.equal(ar.depth(0, 1, true), 1);
    ar.onReceiverReport(3, 1_000);
    assert.equal(ar.depth(1_000, 1, false), 1);
    assert.equal(ar.depth(6_999, 1, true), 2);
    assert.equal(ar.depth(7_000, 1, true), 1);
    ar.onNack(3, 8_000);
    assert.equal(ar.depth(8_000, 1, true), 3);
    assert.equal(ar.depth(8_000, 99, false), 3);
    ar.reset();
    assert.equal(ar.depth(8_000, Number.NaN, false), 0);
    assert.equal(ar.depth(8_000, 1.9, false), 1);
  });

  it("expires stale queue pressure after RTT_WINDOW_MS without RTT samples", () => {
    const bwe = new BitrateController(32_000);
    bwe.onFeedback(0, 40, 1_000);
    bwe.onFeedback(0, 200, 1_500);
    const afterBackoff = bwe.wireBudgetBps;
    bwe.onFeedback(0, undefined, 1_500 + BitrateController.RTT_WINDOW_MS + 1);
    bwe.onFeedback(0, undefined, 1_500 + BitrateController.RTT_WINDOW_MS + 501);
    assert.ok(bwe.wireBudgetBps > afterBackoff);
  });

  it("adds a spare RED frame after an RTT baseline and drops it when a queue builds", () => {
    const bwe = new BitrateController(32_000);
    assert.equal(bwe.baseRedDepth(5_000), 0);
    bwe.onFeedback(0, 40, 5_000);
    assert.equal(bwe.baseRedDepth(5_999), 0);
    assert.equal(bwe.baseRedDepth(6_000), 1);
    assert.equal(bwe.evaluate(1, 6_000).opusBitrateBps, 24_000);
    assert.equal(bwe.evaluate(1, 10_000).opusBitrateBps, 32_000);
    let t = 10_000;
    for (const hold of [60_000, 120_000]) {
      bwe.onFeedback(0, 300, t);
      assert.equal(bwe.baseRedDepth(t + hold - 1), 0);
      assert.equal(bwe.baseRedDepth(t + hold), 1);
      for (let i = 0; i < hold / 500; i++) {
        t += 500;
        bwe.onFeedback(0, 40, t);
      }
    }
    bwe.onFeedback(0, 300, t);
    bwe.onPathChanged();
    bwe.onFeedback(0, 80, t + 500);
    assert.equal(bwe.baseRedDepth(t + 1_500), 1);
  });

  it("adapts RED depth from NACKs, RR fraction_lost, and decays cleanly", () => {
    const ar = new AdaptiveRed();
    assert.equal(ar.depth(0), 0);
    ar.onReceiverReport(0, 100);
    assert.equal(ar.depth(100), 0);
    // Verify independent per-tier holds: tier 1 holds 6s, tiers 2 and 3 hold 4s.
    ar.onNack(1, 1_000);
    assert.equal(ar.depth(1_000), 1);
    assert.equal(ar.depth(6_999), 1);
    assert.equal(ar.depth(7_000), 0);
    ar.onNack(1, 10_000);
    assert.equal(ar.depth(10_000), 1);
    ar.onNack(1, 10_400);
    assert.equal(ar.depth(10_400), 2);
    assert.equal(ar.depth(14_399), 2);
    assert.equal(ar.depth(14_400), 1);
    assert.equal(ar.depth(16_399), 1);
    assert.equal(ar.depth(16_400), 0);
    ar.onNack(2, 25_000);
    assert.equal(ar.depth(25_000), 2);
    ar.onNack(3, 25_200);
    assert.equal(ar.depth(25_200), 3);
    assert.equal(ar.depth(29_199), 3);
    assert.equal(ar.depth(29_200), 1);
    assert.equal(ar.depth(31_199), 1);
    assert.equal(ar.depth(31_200), 0);
    ar.reset();
    assert.equal(ar.depth(31_200), 0);
    ar.onReceiverReport(12, 50_000);
    assert.equal(ar.depth(50_000), 1);
    ar.onReceiverReport(25, 50_500);
    assert.equal(ar.depth(50_500), 2);
    ar.onReceiverReport(26, 51_000);
    assert.equal(ar.depth(51_000), 3);
    ar.reset();
    assert.equal(ar.depth(51_000), 0);

    // RtxHistory.markNacked deduplicates repeated NACKs for the same seq.
    const nh = new RtxHistory();
    nh.store(10, 9600, false, new Uint8Array([1, 2, 3]));
    assert.equal(nh.markNacked(10), true);
    assert.equal(nh.markNacked(10), false);
    assert.equal(nh.markNacked(11), false);

    // BitrateController couples wire budget with RED depth.
    const bwe = new BitrateController(32_000);
    const initialBudget = bwe.wireBudgetBps;
    const clean = bwe.evaluate(0, 1_000);
    assert.equal(clean.redDepth, 0);
    assert.equal(clean.opusBitrateBps, 32_000);
    const coupled = bwe.evaluate(2, 1_000);
    assert.equal(coupled.redDepth, 2);
    assert.ok(coupled.opusBitrateBps < 32_000 && coupled.opusBitrateBps >= BitrateController.MIN_OPUS_BPS);
    bwe.onRtt(20, 1_500);
    assert.equal(bwe.wireBudgetBps, initialBudget);
    bwe.onFeedback(20, 80, 1_600);
    assert.equal(bwe.wireBudgetBps, initialBudget);
    bwe.onFeedback(20, 160, 2_000);
    const firstCut = bwe.wireBudgetBps;
    assert.ok(firstCut < initialBudget);
    // Repeated feedback inside cooldown must not double-cut.
    bwe.onFeedback(80, 160, 2_100);
    assert.equal(bwe.wireBudgetBps, firstCut);
    bwe.onFeedback(20, 160, 3_500);
    assert.ok(bwe.evaluate(3, 3_500).redDepth <= 1);
    const backedOffBudget = bwe.wireBudgetBps;
    bwe.onPathChanged();
    assert.equal(bwe.wireBudgetBps, backedOffBudget);
    assert.equal(backedOffBudget, 32_000);
    assert.equal(bwe.evaluate(3, 3_500).redDepth, 0);
    bwe.reset();
    assert.equal(bwe.wireBudgetBps, initialBudget);
    assert.equal(bwe.evaluate(3, 3_500).redDepth, 3);

    // Parse RFC 3550 RR fraction_lost matching target SSRC.
    const rr = new Uint8Array(32);
    const dv = new DataView(rr.buffer);
    rr[0] = 0x81;
    rr[1] = 201;
    dv.setUint16(2, 7, false);
    dv.setUint32(4, 0x9999, false);
    dv.setUint32(8, 0x12345678, false);
    rr[12] = 25;
    assert.deepEqual(parseReceiverReportLoss(rr, 0x12345678), [25]);
    assert.deepEqual(parseReceiverReportLoss(rr, 0xdeadbeef), []);
    rr[0] = 0x82;
    assert.deepEqual(parseReceiverReportLoss(rr, 0x12345678), []);
  });

  it("handles NTP middle-32 wraparound and rejects malformed RTCP compounds", () => {
    // 65_536_000 ms wraps compact NTP (2^32 ticks * 1000 / 65536 = 65_536_000 ms).
    const wrapBase = 65_536_000;
    const lastSr = Math.floor((wrapBase - 50) * 65536 / 1000) >>> 0;
    const rrWrap = new Uint8Array(32);
    const dv = new DataView(rrWrap.buffer);
    rrWrap[0] = 0x81;
    rrWrap[1] = 201;
    dv.setUint16(2, 7, false);
    dv.setUint32(4, 0x9999, false);
    dv.setUint32(8, 0x12345678, false);
    dv.setUint32(24, lastSr, false);
    dv.setUint32(28, 0, false);
    assert.ok(parseRtcpCompound(rrWrap, 0x12345678));
    const rtt = reportRtt(dv, 8, wrapBase + 30);
    assert.ok(rtt !== undefined && rtt >= 78 && rtt <= 82);

    // Misaligned padding (pad = 2) on final sub-packet must be rejected.
    const nackBase = encodeNackCompound(0xaaa, 0xbbb, [42]);
    const badPad = new Uint8Array(nackBase.length + 4);
    badPad.set(nackBase, 0);
    badPad[8] = badPad[8]! | 0x20;
    const badPadView = new DataView(badPad.buffer);
    badPadView.setUint16(10, badPadView.getUint16(10, false) + 1, false);
    badPad[badPad.length - 1] = 2;
    assert.equal(parseRtcpCompound(badPad, 0xbbb), null);

    // Trailing extra word on RR (RC=1 expects 32B, given 36B) must be rejected.
    const trailingRr = new Uint8Array(36);
    trailingRr.set(rrWrap, 0);
    new DataView(trailingRr.buffer).setUint16(2, 8, false);
    assert.equal(parseRtcpCompound(trailingRr, 0x12345678), null);

    // Trailing extra word on SR (RC=0 expects 28B, given 32B) must be rejected.
    const trailingSr = new Uint8Array(32);
    trailingSr[0] = 0x80;
    trailingSr[1] = 200;
    new DataView(trailingSr.buffer).setUint16(2, 7, false);
    assert.equal(parseRtcpCompound(trailingSr, 0x12345678), null);

    // Leading sub-packet must be SR (200), RR (201), or RTPFB (205); SDES alone fails.
    const sdesOnly = new Uint8Array([0x80, 202, 0, 0]);
    assert.equal(parseRtcpCompound(sdesOnly), null);

    // Valid RR + valid SDES (1 chunk, empty END item) succeeds.
    const rrSdesValid = new Uint8Array([
      0x80, 201, 0, 1, 0, 0, 0, 1,
      0x81, 202, 0, 2, 0, 0, 0, 1, 0, 0, 0, 0,
    ]);
    assert.ok(parseRtcpCompound(rrSdesValid));
    // Malformed SDES with extra trailing word fails.
    const rrSdesBad = new Uint8Array([
      0x80, 201, 0, 1, 0, 0, 0, 1,
      0x81, 202, 0, 3, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0,
    ]);
    assert.equal(parseRtcpCompound(rrSdesBad), null);
  });

  it("rejects overlapping RED redundant blocks, non-minimal varints, and unsafe QST1 seq", () => {
    // RED redundant block with ts_offset=0 (same ts as primary) must be rejected by packer.
    const sameTs = packRedPacket({
      primaryPt: 111,
      seq: 10,
      ts: 9600,
      ssrc: 1,
      prevTs: 9600,
      prevPayload: new Uint8Array([0xf8, 1, 2]),
      currPayload: new Uint8Array([0xf8, 3, 4]),
    });
    assert.equal(sameTs, null);

    // Multi-block packer keeps only strictly decreasing, nonzero offset suffix.
    const multiNonDec = packRedMultiPacket({
      primaryPt: 111,
      seq: 12,
      ts: 9600,
      ssrc: 1,
      prev: [
        { ts: 7680, payload: new Uint8Array([0xf8, 1]) },
        { ts: 8640, payload: new Uint8Array([0xf8, 2]) },
        { ts: 8000, payload: new Uint8Array([0xf8, 3]) },
      ],
      currPayload: new Uint8Array([0xf8, 4]),
    });
    assert.ok(multiNonDec);
    const unpackedMulti = unpackRedPacket(multiNonDec, 111);
    assert.ok(unpackedMulti);
    assert.equal(unpackedMulti.length, 2);

    // RtxHistory copies Node Buffer backing memory instead of aliasing.
    const hist = new RtxHistory();
    const buf = Buffer.from([10, 20, 30]);
    hist.store(7, 9600, false, buf);
    buf[0] = 99;
    assert.deepEqual(Array.from(hist.lookup(7)!.payload), [10, 20, 30]);

    // RED redundant block with 20ms Opus duration (960) and ts_offset=480 (10ms) overlaps.
    const overlap = packRedPacket({
      primaryPt: 111,
      seq: 11,
      ts: 9600,
      ssrc: 1,
      prevTs: 9600 - 480,
      prevPayload: new Uint8Array([0xf8, 1, 2]),
      currPayload: new Uint8Array([0xf8, 3, 4]),
    });
    assert.ok(overlap);
    assert.equal(unpackRedPacket(overlap, 111), null);

    // Non-minimal LEB128 varints must be rejected.
    assert.equal(decodeUvarint(Uint8Array.of(0x80, 0x00)).kind, "overflow");
    assert.equal(decodeUvarint(Uint8Array.of(0x81, 0x00)).kind, "overflow");
    const reader = new VarintFrameReader();
    reader.push(Uint8Array.of(0x81, 0x00, 0x42));
    assert.throws(() => reader.nextFrame(), /overflow/);

    // Unsafe integer QST1 seq (> Number.MAX_SAFE_INTEGER) must be rejected on encode and decode.
    assert.throws(() => encodeStatsReport({ seq: Number.MAX_SAFE_INTEGER + 1, tracks: [] }));
    const unsafe: number[] = [STATS_VERSION << 4];
    putQuicVarint(BigInt(Number.MAX_SAFE_INTEGER) + 1n, unsafe);
    unsafe.push(0);
    assert.throws(() => decodeStatsReport(Uint8Array.from(unsafe)), /safe integer/);
  });
});
