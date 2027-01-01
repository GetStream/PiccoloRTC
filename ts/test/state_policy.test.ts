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
    // Unregistered PT 0 on an Opus-only track must not resolve as PCMU.
    assert.equal(store.resolveSSRCMedia(0x1111_1111, 0), undefined);
  });

  it("replaces full participant records and rejects unknown patches", () => {
    const store = new CallStateStore();
    assert.equal(
      store.apply({
        epoch: 1,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [
          {
            participantId: 10,
            backstage: false,
            userId: "alice",
            sessionId: "sfu:sess-10",
            metadata: { roles: ["host"] },
            tracks: [{ trackId: 1, trackType: TrackType.Audio, encodings: [], layers: [] }],
          },
        ],
      }).outcome,
      "committed",
    );
    // Full record omitting tracks and metadata must clear stale values.
    assert.equal(
      store.apply({
        epoch: 1,
        version: 2,
        isSnapshot: false,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [{ participantId: 10, backstage: false, userId: "alice", sessionId: "sfu:sess-10" }],
      }).outcome,
      "committed",
    );
    assert.equal(store.participantById(10)?.tracks, undefined);
    assert.equal(store.participantById(10)?.metadata, undefined);

    // Patch for an unknown participantId must trigger resync_needed instead of inserting a ghost.
    assert.equal(
      store.apply({
        epoch: 1,
        version: 3,
        isSnapshot: false,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [{ participantId: 999, backstage: false, userId: "", sessionId: "" }],
      }).outcome,
      "resync_needed",
    );
    assert.equal(store.participantById(999), undefined);
  });

  it("preserves late-publisher sessionId subscription intents across epochs", () => {
    const store = new CallStateStore();
    const tracker = new SubscriptionTracker();
    tracker.set([{ sessionId: "sess-late", trackType: TrackType.Video }]);

    // Before late publisher appears, resolveForAttach emits participantId: 0 with sessionId preserved.
    assert.deepEqual(tracker.resolveForAttach(store), [
      { sessionId: "sess-late", trackType: TrackType.Video, participantId: 0 },
    ]);
    // Mid-call Subscribe preserves unresolved sessionId intent verbatim.
    assert.deepEqual(tracker.resolveForSubscribe(store), [
      { sessionId: "sess-late", trackType: TrackType.Video },
    ]);

    // After epoch rollover and publisher arrival with new pid/trackId:
    // Attach still emits participantId: 0 alongside sessionId; mid-call Subscribe strips sessionId/trackType.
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
      { sessionId: "sess-late", trackType: TrackType.Video, participantId: 0, trackId: 9 },
    ]);
    assert.deepEqual(tracker.resolveForSubscribe(store), [
      { participantId: 77, trackId: 9 },
    ]);
  });

  it("defers multi-chunk epoch switch until commit and preserves state on abort", () => {
    const store = new CallStateStore();
    assert.equal(
      store.apply({
        epoch: 10,
        version: 5,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [{ participantId: 1, backstage: false, userId: "alice", sessionId: "sa" }],
      }).outcome,
      "committed",
    );
    store.applyInboundTracks(10, {
      isSnapshot: true,
      tracks: [{ receiverId: 1, participantId: 1, trackId: 1, paused: false, ssrc: 0x1111, rtxSsrc: 0 }],
      removedReceiverIds: [],
    });

    // Start chunk 0 of a 2-chunk epoch switch (10 -> 20, lower version 1).
    const c0 = store.apply({
      epoch: 20,
      version: 1,
      isSnapshot: true,
      chunkIndex: 0,
      moreChunks: true,
      truncated: false,
      removedParticipantIds: [],
      participants: [{ participantId: 2, backstage: false, userId: "bob", sessionId: "sb" }],
    });
    assert.equal(c0.outcome, "incomplete");
    assert.equal(c0.epochChanged, true);
    // Committed state, epoch, and inboundById must remain untouched before commit.
    assert.equal(store.epoch, 10);
    assert.equal(store.participantBySession("sa")?.participantId, 1);
    assert.equal(store.inboundTracks().length, 1);

    // Abort via gap chunk -> resync_needed, committed epoch 10 state still preserved.
    const abort = store.apply({
      epoch: 20,
      version: 1,
      isSnapshot: true,
      chunkIndex: 2,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [],
    });
    assert.equal(abort.outcome, "resync_needed");
    assert.equal(store.epoch, 10);
    assert.equal(store.participantBySession("sa")?.participantId, 1);
    assert.equal(store.inboundTracks().length, 1);

    // Now complete a full 2-chunk epoch switch (10 -> 20).
    assert.equal(
      store.apply({
        epoch: 20,
        version: 2,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: true,
        truncated: false,
        removedParticipantIds: [],
        participants: [{ participantId: 2, backstage: false, userId: "bob", sessionId: "sb" }],
      }).outcome,
      "incomplete",
    );
    const done = store.apply({
      epoch: 20,
      version: 2,
      isSnapshot: true,
      chunkIndex: 1,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [{ participantId: 3, backstage: false, userId: "carol", sessionId: "sc" }],
    });
    assert.equal(done.outcome, "committed");
    assert.equal(done.epochChanged, true);
    assert.equal(store.epoch, 20);
    assert.equal(store.participantBySession("sa"), undefined);
    assert.equal(store.participantBySession("sb")?.participantId, 2);
    assert.equal(store.participantBySession("sc")?.participantId, 3);
    assert.equal(store.inboundTracks().length, 0);
  });

  it("deletes zeroed inbound slots and propagates inherited receiverId when InboundTrack.ssrc === 0", () => {
    const store = new CallStateStore();
    store.apply({
      epoch: 1,
      version: 1,
      isSnapshot: true,
      chunkIndex: 0,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [
        {
          participantId: 5,
          backstage: false,
          userId: "alice",
          sessionId: "sa",
          tracks: [
            {
              trackId: 7,
              trackType: TrackType.Audio,
              encodings: [{ codec: CodecId.Opus, payloadType: 111 }],
              layers: [{ ssrc: 0x5001, rtxSsrc: 0x5002 }],
            },
          ],
        },
      ],
    });
    // InboundTrack with ssrc === 0 and rtxSsrc === 0 propagates receiverId 42.
    store.applyInboundTracks(1, {
      isSnapshot: true,
      tracks: [
        { receiverId: 42, participantId: 5, trackId: 7, paused: false, ssrc: 0, rtxSsrc: 0 },
        { receiverId: 99, participantId: 5, trackId: 7, paused: false, ssrc: 0x6001, rtxSsrc: 0x6002 },
      ],
      removedReceiverIds: [],
    });
    assert.equal(store.resolveSSRC(0x5001)?.receiverId, 42);
    assert.equal(store.resolveSSRC(0x5002)?.receiverId, 42);
    assert.equal(store.resolveSSRC(0x6001)?.receiverId, 99);

    // Zero participantId or trackId deletes the slot.
    store.applyInboundTracks(1, {
      isSnapshot: false,
      tracks: [
        { receiverId: 42, participantId: 0, trackId: 7, paused: false, ssrc: 0, rtxSsrc: 0 },
        { receiverId: 99, participantId: 5, trackId: 0, paused: false, ssrc: 0, rtxSsrc: 0 },
      ],
      removedReceiverIds: [],
    });
    assert.equal(store.inboundTracks().length, 0);
    assert.equal(store.resolveSSRC(0x5001)?.receiverId, 0);
    assert.equal(store.resolveSSRC(0x6001), undefined);
  });

  it("parses targets strictly and blocks ws:// migrate downgrades", () => {
    assert.deepEqual(parseConnectorTarget("sfu.example.com:443"), {
      hostPort: "sfu.example.com:443",
      host: "sfu.example.com",
      wsUrl: "wss://sfu.example.com:443/signal/v2",
      httpsUrl: "https://sfu.example.com:443/signal/v2",
      wsOnly: false,
    });
    assert.equal(parseConnectorTarget("[::1]:14543").host, "::1");
    assert.equal(sameHost("sfu-a.local:443", "wss://SFU-A.LOCAL:8443/signal/v2"), true);
    assert.throws(() => parseConnectorTarget("wss://user:pass@sfu.example.com/signal/v2"));
    assert.throws(() => parseConnectorTarget("http://sfu.example.com"));
    for (const bad of [
      "sfu.example.com?foo=1:443",
      "sfu.example.com#frag:443",
      "sfu.example.com\\path:443",
      "sfu.example.com%2f:443",
      "bad_host.example.com:443",
      "..:443",
      ".example.com:443",
      "a..b.example.com:443",
      "::1:443",
      "[::1:443",
      "::1]:443",
      "[not-ipv6]:443",
    ]) {
      assert.throws(() => parseConnectorTarget(bad), `expected reject for "${bad}"`);
    }

    assert.equal(isValidMigrateUrl("sfu-a.example.com:443", "ws://sfu-b.example.com/signal/v2"), false);
    assert.equal(isValidMigrateUrl("wss://sfu-a.example.com/signal/v2", "ws://evil.test/signal/v2"), false);
    assert.equal(isValidMigrateUrl("wss://sfu-a.example.com/signal/v2", "wss://sfu-b.example.com/signal/v2"), true);
    assert.equal(isValidMigrateUrl("ws://127.0.0.1:8080/signal/v2", "ws://127.0.0.1:8081/signal/v2"), true);
  });

  it("treats epoch as opaque unordered ID and wipes inbound tracks on same-epoch cold rejoin", () => {
    const store = new CallStateStore();
    assert.equal(
      store.apply({
        epoch: 0xdead_beef,
        version: 5,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [{ participantId: 1, backstage: false, userId: "a", sessionId: "sa" }],
      }).outcome,
      "committed",
    );
    store.applyAttachedSession(0xdead_beef, "self-1", 9, {
      isSnapshot: true,
      tracks: [{ receiverId: 1, participantId: 1, trackId: 1, paused: false, ssrc: 0x1010, rtxSsrc: 0 }],
      removedReceiverIds: [],
    });
    assert.equal(store.inboundTracks().length, 1);

    // Same-epoch cold rejoin (sessionId changed) clears subscriber-scoped inbound tracks.
    store.applyAttachedSession(0xdead_beef, "self-2", 10);
    assert.equal(store.inboundTracks().length, 0);

    // Non-snapshot for a different (numerically smaller!) epoch triggers resync_needed.
    const badDelta = store.apply({
      epoch: 0x0102_0304,
      version: 1,
      isSnapshot: false,
      chunkIndex: 0,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [],
    });
    assert.deepEqual(badDelta, { outcome: "resync_needed", epochChanged: true });
    assert.deepEqual(store.cursor(), { epoch: 0, version: 0 });

    // Snapshot for numerically smaller opaque epoch (2 -> 1 / 0xdeadbeef -> 0x01020304) commits cleanly.
    const snap = store.apply({
      epoch: 0x0102_0304,
      version: 1,
      isSnapshot: true,
      chunkIndex: 0,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [{ participantId: 2, backstage: false, userId: "b", sessionId: "sb" }],
    });
    assert.equal(snap.outcome, "committed");
    assert.equal(store.epoch, 0x0102_0304);
    assert.deepEqual(store.cursor(), { epoch: 0x0102_0304, version: 1 });
    assert.equal(store.participantBySession("sa"), undefined);
    assert.equal(store.participantBySession("sb")?.participantId, 2);
  });

  it("reconcileAfterCommit auto-rebinds same-epoch track replacements", () => {
    const store = new CallStateStore();
    const tracker = new SubscriptionTracker();
    store.apply({
      epoch: 1,
      version: 1,
      isSnapshot: true,
      chunkIndex: 0,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [
        {
          participantId: 7,
          backstage: false,
          userId: "alice",
          sessionId: "sess-a",
          tracks: [{ trackId: 1, trackType: TrackType.Video, encodings: [], layers: [] }],
        },
      ],
    });
    tracker.set([{ participantId: 7, trackId: 1 }]);
    tracker.captureSessionIds(store);
    const initial = tracker.resolveForAttach(store)!;
    tracker.markSent(initial);

    // Same epoch, same participant, republished video with trackId = 2.
    store.apply({
      epoch: 1,
      version: 2,
      isSnapshot: false,
      chunkIndex: 0,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [
        {
          participantId: 7,
          backstage: false,
          userId: "alice",
          sessionId: "sess-a",
          tracks: [{ trackId: 2, trackType: TrackType.Video, encodings: [], layers: [] }],
        },
      ],
    });
    const rebound = tracker.reconcileAfterCommit(store, false);
    assert.ok(rebound);
    assert.equal(rebound[0]?.trackId, 2);

    store.applyAttachedSession(2, "self", 1);
    assert.deepEqual(tracker.resolveForSubscribe(store), [
      { sessionId: "sess-a", trackType: TrackType.Video, trackId: 1 },
    ]);
  });

  it("preserves new-epoch inboundTracks arriving between chunk 0 and chunk 1", () => {
    const store = new CallStateStore();
    assert.equal(
      store.apply({
        epoch: 10,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [{ participantId: 1, backstage: false, userId: "alice", sessionId: "sa" }],
      }).outcome,
      "committed",
    );
    store.applyInboundTracks(10, {
      isSnapshot: true,
      tracks: [{ receiverId: 1, participantId: 1, trackId: 1, paused: false, ssrc: 0x1001, rtxSsrc: 0 }],
      removedReceiverIds: [],
    });

    // Chunk 0 of new epoch 20 arrives.
    assert.equal(
      store.apply({
        epoch: 20,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: true,
        truncated: false,
        removedParticipantIds: [],
        participants: [{ participantId: 2, backstage: false, userId: "bob", sessionId: "sb" }],
      }).outcome,
      "incomplete",
    );

    // SessionUpdate(inboundTracks) for epoch 20 arrives between chunk 0 and chunk 1.
    store.applyInboundTracks(20, {
      isSnapshot: true,
      tracks: [{ receiverId: 7, participantId: 2, trackId: 3, paused: false, ssrc: 0x2007, rtxSsrc: 0 }],
      removedReceiverIds: [],
    });

    // Chunk 1 commits epoch 20 and must NOT wipe epoch 20 inbound tracks.
    const done = store.apply({
      epoch: 20,
      version: 1,
      isSnapshot: true,
      chunkIndex: 1,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [],
      participants: [{ participantId: 3, backstage: false, userId: "carol", sessionId: "sc" }],
    });
    assert.equal(done.outcome, "committed");
    assert.equal(done.epochChanged, true);
    assert.equal(store.epoch, 20);
    assert.deepEqual(store.inboundTracks(), [
      { receiverId: 7, participantId: 2, trackId: 3, paused: false, ssrc: 0x2007, rtxSsrc: 0 },
    ]);
    assert.equal(store.resolveSSRC(0x2007)?.receiverId, 7);
    assert.equal(store.resolveSSRC(0x1001), undefined);
  });

  it("rejects partial update after removal without mutating live state", () => {
    const store = new CallStateStore();
    assert.equal(
      store.apply({
        epoch: 1,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [{ participantId: 1, backstage: false, userId: "alice", sessionId: "sa" }],
      }).outcome,
      "committed",
    );
    const bad = store.apply({
      epoch: 1,
      version: 2,
      isSnapshot: false,
      chunkIndex: 0,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [1],
      participants: [{ participantId: 1, backstage: true, userId: "", sessionId: "" }],
    });
    assert.equal(bad.outcome, "resync_needed");
    assert.equal(store.version, 1);
    assert.equal(store.participantById(1)?.userId, "alice");
    assert.equal(store.participantBySession("sa")?.participantId, 1);
  });

  it("reports each removal once across chunked deltas and deduplicates upserts", () => {
    const store = new CallStateStore();
    const alice = { participantId: 1, backstage: false, userId: "alice", sessionId: "sa" };
    assert.equal(
      store.apply({
        epoch: 1,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [alice],
      }).outcome,
      "committed",
    );
    assert.equal(
      store.apply({
        epoch: 1,
        version: 2,
        isSnapshot: false,
        chunkIndex: 0,
        moreChunks: true,
        truncated: false,
        removedParticipantIds: [1],
        participants: [alice],
      }).outcome,
      "incomplete",
    );
    const done = store.apply({
      epoch: 1,
      version: 2,
      isSnapshot: false,
      chunkIndex: 1,
      moreChunks: false,
      truncated: false,
      removedParticipantIds: [1],
      participants: [],
    });
    assert.equal(done.outcome, "committed");
    assert.deepEqual(done.delta.upserted, []);
    assert.deepEqual(done.delta.removed, [1]);
    assert.equal(store.snapshot().participants.length, 0);
  });
});
