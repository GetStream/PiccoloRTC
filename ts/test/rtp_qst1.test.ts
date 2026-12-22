import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  encodeRtpPacket,
  isPayloadTypeMuxSafe,
  isRtcp,
  parseRtpPacket,
  rewriteRtpSsrc,
  RtpAudioPacketizer,
} from "../src/rtp.ts";
import { decodeStatsReport, encodeStatsReport, getQuicVarint, putQuicVarint } from "../src/qst1.ts";
import { STATS_FLAG_HAS_EXT, STATS_VERSION } from "../src/types.ts";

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
});
