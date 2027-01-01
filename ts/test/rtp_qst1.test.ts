import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  encodeNackCompound,
  encodeRtpPacket,
  NackTracker,
  parseRtpPacket,
  RED_PAYLOAD_TYPE,
  RTX_PAYLOAD_TYPE,
  unpackRedPacket,
  unwrapRtxPacket,
} from "../src/rtp.ts";
import { STATS_VERSION } from "../src/types.ts";
import {
  decodeStatsReport,
  encodeStatsReport,
  getQuicVarint,
  MAX_STATS_FRAME,
  putQuicVarint,
  STATS_FLAG_HAS_EXT,
} from "./helpers/qst1.ts";
import { packRedPacket, packRtxPacket, parseNacks } from "./helpers/rtp.ts";

describe("RTP & QST1 wire helpers", () => {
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

    const padded = new Uint8Array(raw.length + 3);
    padded.set(raw, 0);
    padded[0] = padded[0]! | 0x20;
    padded[padded.length - 1] = 3;
    assert.deepEqual(parseRtpPacket(padded).payload, payload);
  });

  it("roundtrips QST1 stats reports, AudioHealth TLV, and skips unknown TLVs", () => {
    assert.equal(MAX_STATS_FRAME, 600);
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

    const withUnknown: number[] = [...encoded];
    withUnknown[0] = (STATS_VERSION << 4) | STATS_FLAG_HAS_EXT | (encoded[0]! & 0x01);
    putQuicVarint(99, withUnknown);
    putQuicVarint(3, withUnknown);
    withUnknown.push(1, 2, 3);
    assert.deepEqual(decodeStatsReport(Uint8Array.from(withUnknown)), report);

    assert.throws(() => encodeStatsReport({ seq: 0, tracks: [] }));
    assert.throws(() => encodeStatsReport({ seq: Number.MAX_SAFE_INTEGER + 1, tracks: [] }));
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
    const prev = new Uint8Array([0xf8, 0xbb, 0xcc]);
    const curr = new Uint8Array([0xf8, 0xdd, 0xee]);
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
    assert.ok(blocks && blocks.length === 2);
    assert.equal(blocks[0]!.seq, 9);
    assert.equal(blocks[0]!.ts, 9600 - 960);
    assert.equal(blocks[0]!.isRecovered, true);
    assert.deepEqual(blocks[0]!.payload, prev);
    assert.equal(blocks[1]!.seq, 10);
    assert.equal(blocks[1]!.isRecovered, false);
    assert.deepEqual(blocks[1]!.payload, curr);
    assert.equal(unpackRedPacket(red, 111), null);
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
    const unwrapped = unwrapRtxPacket(rtx, 0x1111_2222, 96);
    assert.ok(unwrapped);
    assert.equal(unwrapped.origSeq, 512);
    assert.equal(unwrapped.ts, 4800);
    assert.equal(unwrapped.marker, true);
    assert.deepEqual(unwrapped.payload, orig);

    const tooShort = encodeRtpPacket({
      payloadType: RTX_PAYLOAD_TYPE,
      sequenceNumber: 8,
      timestamp: 4800,
      ssrc: 0x9999_0001,
      payload: new Uint8Array([0x01]),
    });
    assert.equal(unwrapRtxPacket(tooShort, 0x1111_2222, 96), null);
  });

  it("roundtrips RTCP Generic NACK compounds and rate-limited NackTracker", () => {
    const compound = encodeNackCompound(0xaaa, 0xbbb, [10, 11, 13, 26, 40]);
    assert.equal(compound[1], 201);
    assert.deepEqual(
      parseNacks(compound)
        .map((n) => ({ mediaSsrc: n.mediaSsrc, seq: n.seq }))
        .sort((a, b) => a.seq - b.seq),
      [10, 11, 13, 26, 40].map((seq) => ({ mediaSsrc: 0xbbb, seq })),
    );

    const nt = new NackTracker({ minIntervalMs: 20, retryIntervalMs: 40, maxRetries: 2 });
    assert.deepEqual(nt.record(100, 1000), []);
    assert.deepEqual(nt.record(102, 1000), [101]);
    assert.deepEqual(nt.collect(1020), []);
    assert.deepEqual(nt.collect(1040), [101]);
    nt.markReceived(101);
    assert.deepEqual(nt.collect(1100), []);
  });
});
