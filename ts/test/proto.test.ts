import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  decodeEvent,
  decodeRequest,
  encodeEvent,
  encodeRequest,
  GoAwayReason,
  type SfuEvent,
  type SfuRequest,
} from "./helpers/proto.ts";
import {
  CloseCode,
  CodecId,
  TrackType,
  TrackUnpublishReason,
  type SessionUpdate,
  type Track,
} from "../src/types.ts";

function fromHex(hex: string): Uint8Array {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

function toHex(bytes: Uint8Array): string {
  return [...bytes].map((b) => b.toString(16).padStart(2, "0")).join("");
}

function sampleTrack(): Track {
  return {
    trackId: 7,
    trackType: TrackType.Video,
    muted: true,
    encodings: [
      {
        codec: CodecId.Vp8,
        payloadType: 96,
        rtxPayloadType: 97,
        redPayloadType: 63,
        clockRate: 90_000,
        fmtp: "x=1",
      },
      {
        codec: CodecId.Pcmu,
        payloadType: 0,
        channels: 1,
        dtx: true,
      },
    ],
    layers: [
      {
        ssrc: 0x1234_5678,
        rtxSsrc: 0x89ab_cdef,
        rid: "f",
        width: 1280,
        height: 720,
        fps: 30,
        maxBitrateBps: 1_500_000,
      },
    ],
  };
}

function sampleSessionUpdate(): SessionUpdate {
  return {
    grants: { canPublishAudio: true, canPublishVideo: true, canScreenshare: false },
    publishOptions: [
      {
        trackType: TrackType.Video,
        codec: CodecId.Vp8,
        maxBitrateBps: 800_000,
        maxWidth: 1280,
        maxHeight: 720,
        maxFps: 30,
        paused: false,
        layers: [
          { rid: "q", active: true, maxBitrateBps: 0, scaleResolutionDownByBits: 0, scalabilityMode: "" },
          { rid: "h", active: true, maxBitrateBps: 0, scaleResolutionDownByBits: 0, scalabilityMode: "" },
        ],
        trackId: 7,
        audioBitrates: [],
        degradationPreference: 0,
      },
    ],
    remoteMutes: [{ trackId: 3, reason: TrackUnpublishReason.Moderation }],
    inboundTracks: {
      isSnapshot: true,
      tracks: [
        {
          receiverId: 1,
          participantId: 9,
          trackId: 2,
          paused: true,
          ssrc: 0x1122_3344,
          rtxSsrc: 0x5566_7788,
        },
      ],
      removedReceiverIds: [4, 5],
    },
    resumeToken: new Uint8Array([0xde, 0xad]),
    resumeTtlSeconds: 60,
  };
}

function assertReqGolden(req: SfuRequest, goHex: string): void {
  const encoded = encodeRequest(req);
  assert.equal(toHex(encoded), goHex, `encoded SfuRequest mismatch`);
  const decoded = decodeRequest(fromHex(goHex));
  assert.equal(toHex(encodeRequest(decoded)), goHex, `re-encoded SfuRequest mismatch`);
}

function assertEvGolden(ev: SfuEvent, goHex: string): void {
  const encoded = encodeEvent(ev);
  assert.equal(toHex(encoded), goHex, `encoded SfuEvent mismatch`);
  const decoded = decodeEvent(fromHex(goHex));
  assert.equal(toHex(encodeEvent(decoded)), goHex, `re-encoded SfuEvent mismatch`);
}

describe("proto3 codec", () => {
  it("matches every Go vtproto / Rust golden hex vector byte-for-byte", () => {
    const track = sampleTrack();
    const upd = sampleSessionUpdate();

    assertReqGolden(
      {
        type: "attach",
        attach: {
          join: {
            token: new Uint8Array([0xaa, 0xbb, 0xcc]),
            callCid: "default:call-1",
            unifiedSessionId: "usid-1",
            clientDetails: { sdk: "rust", sdkVersion: "0.1.0", os: "ios", device: "iphone" },
          },
          generation: 2,
          includeMetadata: true,
          e2ee: true,
          codecs: [CodecId.Opus, CodecId.Vp8, CodecId.H264],
          activeTracks: [track],
        },
      },
      "1018022001280132030102033a3e0a3c0807100218012a11080210601861203f2890bf054203783d312a0608063001380132190d7856341215efcdab891a016620800a28d005301e38e0c65b0a390a03aabbcc120e64656661756c743a63616c6c2d311a06757369642d31221a0a04727573741205302e312e301a03696f7322066970686f6e65",
    );

    assertReqGolden(
      {
        type: "attach",
        attach: {
          resume: {
            token: new Uint8Array([0x01, 0x02, 0x03, 0x04]),
            epoch: 0xdead_beef,
            stateVersion: 42,
          },
          generation: 5,
        },
      },
      "101805120d0a040102030415efbeadde182a",
    );

    assertReqGolden({ type: "publish", tracks: [] }, "11");
    assertReqGolden(
      { type: "publish", tracks: [track] },
      "110a3c0807100218012a11080210601861203f2890bf054203783d312a0608063001380132190d7856341215efcdab891a016620800a28d005301e38e0c65b",
    );

    assertReqGolden({ type: "subscribe", subscriptions: [] }, "12");
    assertReqGolden(
      {
        type: "subscribe",
        subscriptions: [{ participantId: 42, trackId: 7, rid: "h", width: 640, height: 360, maxFps: 15 }],
      },
      "120a0f082a10071a016820800528e802300f",
    );

    assertReqGolden({ type: "close", code: CloseCode.Leave }, "130801");

    assertEvGolden(
      {
        type: "attached",
        attached: {
          sessionId: "sess-1",
          resumeToken: new Uint8Array([0x10, 0x20]),
          resumeTtlSeconds: 120,
          selfParticipantId: 11,
          epoch: 0x0102_0304,
          startedAtUnix: 1_700_000_000,
          e2eeEnabled: true,
          sessionUpdate: upd,
        },
      },
      "200a06736573732d31120210201878200b2d040302013500f15365380142520a040801100112220a20080210021880ea3020800a28d005301e42050a0171100142050a0168100148071a0408031003221a0801121208011009180220012d4433221135887766551a0204052a02dead303c",
    );

    assertEvGolden(
      {
        type: "call_state",
        callState: {
          epoch: 0x0a0b_0c0d,
          version: 12,
          isSnapshot: true,
          chunkIndex: 0,
          moreChunks: true,
          truncated: true,
          participantCount: { total: 150, anonymous: 12 },
          pins: [1, 200],
          removedParticipantIds: [5, 6],
          participants: [
            {
              participantId: 1,
              backstage: true,
              userId: "alice",
              sessionId: "sa",
              tracks: [],
              metadata: { roles: [] },
            },
            {
              participantId: 2,
              backstage: false,
              userId: "bob",
              sessionId: "sb",
              tracks: [track],
              metadata: {
                name: "Bob",
                image: "https://x/b.png",
                roles: ["host", "mod"],
                custom: new TextEncoder().encode('{"k":1}'),
                joinedAtOffsetSeconds: 15,
              },
            },
          ],
        },
      },
      "210d0d0c0b0a100c1801280130013a05089601100c42050a0301c8014a0205065213080110011a05616c696365220273612a003200527908021a03626f62220273622a3e0a3c0807100218012a11080210601861203f2890bf054203783d312a0608063001380132190d7856341215efcdab891a016620800a28d005301e38e0c65b322c0a03426f62120f68747470733a2f2f782f622e706e671a04686f73741a036d6f6422077b226b223a317d280f",
    );

    assertEvGolden(
      { type: "session_update", sessionUpdate: upd },
      "220a040801100112220a20080210021880ea3020800a28d005301e42050a0171100142050a0168100148071a0408031003221a0801121208011009180220012d4433221135887766551a0204052a02dead303c",
    );

    assertEvGolden(
      {
        type: "migrate",
        migrate: {
          url: "wss://sfu2.stream.io/signal/v2",
          resumeToken: new Uint8Array([0xca, 0xfe]),
          deadlineMs: 3000,
          reason: GoAwayReason.Rebalance,
        },
      },
      "230a1e7773733a2f2f736675322e73747265616d2e696f2f7369676e616c2f76321202cafe18b8172002",
    );

    assertEvGolden({ type: "close", code: CloseCode.StaleGeneration }, "24080b");
  });

  it("preserves Attach.activeTracks presence (omitted vs empty TrackList)", () => {
    const omitted = encodeRequest({ type: "attach", attach: { generation: 1 } });
    const decOmitted = decodeRequest(omitted);
    assert.equal(decOmitted.type, "attach");
    assert.equal(decOmitted.attach.activeTracks, undefined);

    const empty = encodeRequest({ type: "attach", attach: { generation: 1, activeTracks: [] } });
    assert.equal(toHex(empty), "1018013a00");
    const decEmpty = decodeRequest(empty);
    assert.equal(decEmpty.type, "attach");
    assert.deepEqual(decEmpty.attach.activeTracks, []);
  });

  it("roundtrips PublishLayer float bits, AudioBitrate, and degradationPreference", () => {
    const ev: SfuEvent = {
      type: "session_update",
      sessionUpdate: {
        remoteMutes: [],
        publishOptions: [
          {
            trackType: TrackType.Video,
            codec: CodecId.Vp9,
            maxBitrateBps: 1_200_000,
            maxWidth: 1920,
            maxHeight: 1080,
            maxFps: 30,
            paused: false,
            trackId: 3,
            layers: [
              {
                rid: "q",
                active: true,
                maxBitrateBps: 150_000,
                scaleResolutionDownByBits: 0x4000_0000, // 2.0f32
                scalabilityMode: "L1T3",
              },
            ],
            audioBitrates: [
              { profile: 0, maxBitrateBps: 24_000 },
              { profile: 2, maxBitrateBps: 96_000 },
            ],
            degradationPreference: 2,
          },
        ],
      },
    };
    const dec = decodeEvent(encodeEvent(ev));
    assert.deepEqual(dec, ev);
  });

  it("handles large nested backpatch (>127 byte lengths) and enforces caps", () => {
    const ev: SfuEvent = {
      type: "call_state",
      callState: {
        epoch: 1,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: Array.from({ length: 30 }, (_, i) => ({
          participantId: i + 1,
          backstage: false,
          userId: "user-with-a-long-identifier",
          sessionId: "session-identifier",
        })),
      },
    };
    const enc = encodeEvent(ev);
    assert.ok(enc.length > 1000);
    assert.deepEqual(decodeEvent(enc), ev);

    // Reject unknown frame types and excessive track count.
    assert.throws(() => decodeEvent(new Uint8Array([0xfe, 0x01])));
    assert.throws(() => decodeRequest(new Uint8Array([0x10, 0x00])));
  });

  it("rejects oversized uint32 varints while preserving sign-extended negative enums", () => {
    // ServerClose code = 1n << 32n (not a valid uint32 or sign-extended negative int32) must throw.
    const oversized = new Uint8Array([0x24, 0x08, 0x80, 0x80, 0x80, 0x80, 0x10]);
    assert.throws(() => decodeEvent(oversized), /overflow/);

    // ServerClose code = -1 sign-extended to 64-bit two's complement enum must succeed.
    const negOne = new Uint8Array([
      0x24, 0x08,
      0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
    ]);
    const decoded = decodeEvent(negOne);
    assert.equal(decoded.type, "close");
    if (decoded.type === "close") {
      assert.equal(decoded.code, 0xffff_ffff);
    }

    // Plain uint32 field (ClientClose is enum; Attach.generation is uint32):
    // tag 3 varint = (3 << 3) | 0 = 0x18, value = 1n << 32n must throw.
    const badGen = new Uint8Array([0x10, 0x18, 0x80, 0x80, 0x80, 0x80, 0x10]);
    assert.throws(() => decodeRequest(badGen), /overflow/);
  });
});
