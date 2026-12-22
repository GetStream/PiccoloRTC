import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { isValidMigrateUrl, parseConnectorTarget, sameHost, SubscriptionTracker } from "../src/policy.ts";
import { CallStateStore } from "../src/state.ts";
import { CodecId, TrackType } from "../src/types.ts";

describe("CallStateStore & policy", () => {
  it("commits multi-chunk snapshots atomically and requests resync on gaps", () => {
    const store = new CallStateStore();
    const r1 = store.apply({
      epoch: 1,
      version: 10,
      isSnapshot: true,
      chunkIndex: 0,
      moreChunks: true,
      truncated: false,
      participantCount: { total: 2, anonymous: 0 },
      pins: [1],
      removedParticipantIds: [],
      participants: [
        {
          participantId: 1,
          backstage: false,
          userId: "alice",
          sessionId: "sess-a",
          tracks: [
            {
              trackId: 1,
              trackType: TrackType.Audio,
              encodings: [{ codec: CodecId.Opus, payloadType: 111, rtxPayloadType: 97, redPayloadType: 63 }],
              layers: [{ ssrc: 0x1111_1111, rtxSsrc: 0x2222_2222 }],
            },
          ],
        },
      ],
    });
    assert.equal(r1.outcome, "incomplete");
    assert.equal(store.snapshot().participants.length, 0);

    // Gap chunk triggers resync_needed and clears pending without committing partial state.
    const gap = store.apply({
      epoch: 1,
      version: 10,
      isSnapshot: true,
      chunkIndex: 2,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [],
    });
    assert.equal(gap.outcome, "resync_needed");

    // Re-send complete 2-chunk snapshot.
    assert.equal(
      store.apply({
        epoch: 1,
        version: 11,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: true,
        truncated: false,
        participantCount: { total: 2, anonymous: 0 },
        pins: [1],
        removedParticipantIds: [],
        participants: [
          {
            participantId: 1,
            backstage: false,
            userId: "alice",
            sessionId: "sess-a",
            tracks: [
              {
                trackId: 1,
                trackType: TrackType.Audio,
                encodings: [{ codec: CodecId.Opus, payloadType: 111, rtxPayloadType: 97, redPayloadType: 63 }],
                layers: [{ ssrc: 0x1111_1111, rtxSsrc: 0x2222_2222 }],
              },
            ],
          },
        ],
      }).outcome,
      "incomplete",
    );
    const done = store.apply({
      epoch: 1,
      version: 11,
      isSnapshot: true,
      chunkIndex: 1,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [
        { participantId: 2, backstage: true, userId: "bob", sessionId: "sess-b", tracks: [] },
      ],
    });
    assert.equal(done.outcome, "committed");
    assert.equal(store.participantBySession("sess-a")?.participantId, 1);
    assert.equal(store.participantBySession("sess-b")?.backstage, true);

    // Media route resolution (primary Opus, RTX, RED, PCMU fallback).
    const opus = store.resolveSSRCMedia(0x1111_1111, 111);
    assert.equal(opus?.codec, CodecId.Opus);
    assert.equal(opus?.isRtx, false);
    assert.equal(opus?.isRed, false);
    const rtx = store.resolveSSRCMedia(0x2222_2222, 97);
    assert.equal(rtx?.isRtx, true);
    const red = store.resolveSSRCMedia(0x1111_1111, 63);
    assert.equal(red?.isRed, true);
    const pcmu = store.resolveSSRCMedia(0x1111_1111, 0);
    assert.equal(pcmu?.codec, CodecId.Pcmu);
  });

  it("preserves late-publisher sessionId subscription intents across epochs", () => {
    const store = new CallStateStore();
    const tracker = new SubscriptionTracker();
    tracker.set([{ sessionId: "sess-late", trackType: TrackType.Video }]);

    // Before late publisher appears, intent is preserved verbatim.
    assert.deepEqual(tracker.resolveForAttach(store), [
      { sessionId: "sess-late", trackType: TrackType.Video },
    ]);

    // After epoch rollover and publisher arrival with new pid/trackId, resolves automatically.
    store.apply({
      epoch: 2,
      version: 1,
      isSnapshot: true,
      chunkIndex: 0,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [
        {
          participantId: 77,
          backstage: false,
          userId: "carol",
          sessionId: "sess-late",
          tracks: [{ trackId: 9, trackType: TrackType.Video, encodings: [], layers: [] }],
        },
      ],
    });
    assert.deepEqual(tracker.resolveForAttach(store), [
      { sessionId: "sess-late", trackType: TrackType.Video, participantId: 77, trackId: 9 },
    ]);
  });

  it("parses targets strictly and blocks ws:// migrate downgrades", () => {
    assert.deepEqual(parseConnectorTarget("sfu.example.com:443"), {
      hostPort: "sfu.example.com:443",
      host: "sfu.example.com",
      wsUrl: "wss://sfu.example.com:443/signal/v2",
      wsOnly: false,
    });
    assert.equal(parseConnectorTarget("[::1]:14543").host, "::1");
    assert.equal(sameHost("sfu-a.local:443", "wss://SFU-A.LOCAL:8443/signal/v2"), true);
    assert.throws(() => parseConnectorTarget("wss://user:pass@sfu.example.com/signal/v2"));
    assert.throws(() => parseConnectorTarget("http://sfu.example.com"));

    assert.equal(isValidMigrateUrl("sfu-a.example.com:443", "ws://sfu-b.example.com/signal/v2"), false);
    assert.equal(isValidMigrateUrl("wss://sfu-a.example.com/signal/v2", "ws://evil.test/signal/v2"), false);
    assert.equal(isValidMigrateUrl("wss://sfu-a.example.com/signal/v2", "wss://sfu-b.example.com/signal/v2"), true);
    assert.equal(isValidMigrateUrl("ws://127.0.0.1:8080/signal/v2", "ws://127.0.0.1:8081/signal/v2"), true);
  });
});
