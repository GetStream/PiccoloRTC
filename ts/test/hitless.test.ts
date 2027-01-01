import assert from "node:assert/strict";
import { test } from "node:test";
import {
  ClientState,
  CloseCode,
  CodecId,
  PiccoloClient,
  PiccoloPeer,
  TrackType,
  type TransportLink,
} from "../src/index.ts";
import { decodeRequest, encodeEvent } from "./helpers/proto.ts";
import { encodeRtpPacket } from "../src/rtp.ts";
import { MediaTunnelLink } from "../src/transport.ts";

class MockMediaLink implements TransportLink {
  readonly transport = "quic" as const;
  readonly mediaCapable = true;
  readonly maxDatagramSize = 1200;
  readonly usesDatagrams: boolean;
  constructor(_usesDatagrams = true) {
    this.usesDatagrams = _usesDatagrams;
  }
  onFrame: ((frame: Uint8Array) => void) | undefined;
  onUniFrame: ((frame: Uint8Array) => void) | undefined;
  onRTP: ((packet: Uint8Array) => void) | undefined;
  onRTCP: ((packet: Uint8Array) => void) | undefined;
  onStats: ((frame: Uint8Array) => void) | undefined;
  onEphemeral: ((frame: Uint8Array) => void) | undefined;
  onClose: ((err?: Error) => void) | undefined;

  sentRequests: ReturnType<typeof decodeRequest>[] = [];
  sentRtp: Uint8Array[] = [];
  closed = false;

  async sendFrame(frame: Uint8Array): Promise<void> {
    this.sentRequests.push(decodeRequest(frame));
  }
  async sendUniFrame(): Promise<void> {}
  sendRTP(packet: Uint8Array): boolean {
    this.sentRtp.push(packet);
    return true;
  }
  sendRTCP(): boolean {
    return true;
  }
  sendStats(): boolean {
    return true;
  }
  sendEphemeral(): boolean {
    return true;
  }
  close(): void {
    this.closed = true;
  }
}

async function waitForLink(link: MockMediaLink, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!link.onFrame && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 2));
  }
  assert.ok(link.onFrame, "timed out waiting for link.onFrame to attach");
}

function makeOpusRtp(seq: number, ssrc: number): Uint8Array {
  return encodeRtpPacket({
    payloadType: 111,
    marker: false,
    sequenceNumber: seq,
    timestamp: seq * 960,
    ssrc,
    payload: new Uint8Array([0x48, seq & 0xff]),
  });
}

test("TS PiccoloPeer hitless overlap merges dual-SFU RTP with 0 gaps and 0 duplicates", async () => {
  const linkA = new MockMediaLink();
  const linkB = new MockMediaLink();
  const links: Record<string, MockMediaLink> = {
    "wss://sfu-a.example/signal/v2": linkA,
    "wss://sfu-b.example/signal/v2": linkB,
  };

  const peer = new PiccoloPeer({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:hitless",
    tokens: () => "tok",
    statsIntervalMs: 0,
    handoverOverlapMs: 250,
    allowCrossHostMigrate: true,
    connector: {
      connect: async (url) => {
        const l = links[url];
        if (!l) throw new Error(`unexpected ${url}`);
        return l;
      },
    },
  });

  const gotSeqs: number[] = [];
  peer.onAudioFrame((f) => gotSeqs.push(f.packet.sequenceNumber));

  const joinP = peer.join();
  await waitForLink(linkA);
  linkA.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "alice-s1",
        resumeToken: new Uint8Array([1]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 10,
        startedAtUnix: 1,
        e2eeEnabled: false,
        sessionUpdate: {
          grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
          publishOptions: [],
          remoteMutes: [],
          inboundTracks: {
            isSnapshot: true,
            tracks: [{ receiverId: 1, participantId: 2, trackId: 7, paused: false, ssrc: 0x1111, rtxSsrc: 0 }],
            removedReceiverIds: [],
          },
          resumeToken: new Uint8Array(),
          resumeTtlSeconds: 0,
        },
      },
    }),
  );
  linkA.onFrame?.(
    encodeEvent({
      type: "call_state",
      callState: {
        epoch: 10,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        participants: [
          {
            participantId: 2,
            backstage: false,
            userId: "bob",
            sessionId: "bob-s1",
            tracks: [
              {
                trackId: 7,
                trackType: TrackType.Audio,
                muted: false,
                paused: false,
                encodings: [{ codec: 1, payloadType: 111, rtxPayloadType: 0, redPayloadType: 0, clockRate: 48000, channels: 1, dtx: true }],
                layers: [{ ssrc: 0x1111, rtxSsrc: 0, inactive: false }],
              },
            ],
          },
        ],
        removedParticipantIds: [],
        pins: [],
        truncated: false,
      },
    }),
  );
  await joinP;

  // Receive frames 1,2 on sfu-a.
  linkA.onRTP?.(makeOpusRtp(1, 0x1111));
  linkA.onRTP?.(makeOpusRtp(2, 0x1111));

  // Trigger Migrate to sfu-b where bob moves to pid=9, ssrc=0x2222.
  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://sfu-b.example/signal/v2", resumeToken: new Uint8Array([2]), deadlineMs: 2000, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  linkB.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "alice-s1",
        resumeToken: new Uint8Array([3]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 20,
        startedAtUnix: 1,
        e2eeEnabled: false,
        sessionUpdate: {
          grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
          publishOptions: [],
          remoteMutes: [],
          inboundTracks: {
            isSnapshot: true,
            tracks: [{ receiverId: 42, participantId: 9, trackId: 7, paused: false, ssrc: 0x2222, rtxSsrc: 0 }],
            removedReceiverIds: [],
          },
          resumeToken: new Uint8Array(),
          resumeTtlSeconds: 0,
        },
      },
    }),
  );
  linkB.onFrame?.(
    encodeEvent({
      type: "call_state",
      callState: {
        epoch: 20,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        participants: [
          {
            participantId: 9,
            backstage: false,
            userId: "bob",
            sessionId: "bob-s1",
            tracks: [
              {
                trackId: 7,
                trackType: TrackType.Audio,
                muted: false,
                paused: false,
                encodings: [{ codec: 1, payloadType: 111, rtxPayloadType: 0, redPayloadType: 0, clockRate: 48000, channels: 1, dtx: true }],
                layers: [{ ssrc: 0x2222, rtxSsrc: 0, inactive: false }],
              },
            ],
          },
        ],
        removedParticipantIds: [],
        pins: [],
        truncated: false,
      },
    }),
  );
  await new Promise((r) => setTimeout(r, 10));

  // Old link must still be open during overlap!
  assert.equal(linkA.closed, false);

  // Uplink bicast: first 8 (~160ms @ 20ms) go to BOTH links, 9..10 only to linkB.
  await peer.publishAudio({ ssrc: 0xaaaa });
  for (let i = 0; i < 10; i++) {
    assert.equal(peer.sendAudioFrame(new Uint8Array([0x48, i])), true);
  }
  assert.equal(linkA.sentRtp.length, 8);
  assert.equal(linkB.sentRtp.length, 10);

  // Overlapping downlink: frame 3 on old linkA, dup frame 3 + frames 4,5 on new linkB.
  linkA.onRTP?.(makeOpusRtp(3, 0x1111));
  linkB.onRTP?.(makeOpusRtp(3, 0x2222)); // dup -> dropped!
  linkB.onRTP?.(makeOpusRtp(4, 0x2222));
  await new Promise((r) => setTimeout(r, 55));
  linkB.onRTP?.(makeOpusRtp(5, 0x2222));

  assert.deepEqual(gotSeqs, [1, 2, 3, 4, 5]);
  assert.equal(peer.continuity.sequenceGaps, 0);
  assert.equal(peer.continuity.duplicatesDropped, 1);

  await new Promise((r) => setTimeout(r, 10));
  assert.equal(linkA.closed, true);
  assert.ok(linkA.sentRequests.some((r) => r.type === "close" && r.code === CloseCode.Replaced));

  await peer.leave();
});

test("TS PiccoloPeer seq dedup handles diff 32..63, out-of-order fill, and forward restart jump", async () => {
  const link = new MockMediaLink();
  const peer = new PiccoloPeer({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:dedup",
    tokens: () => "tok",
    statsIntervalMs: 0,
    connector: { connect: async () => link },
  });
  const gotSeqs: number[] = [];
  peer.onAudioFrame((f) => gotSeqs.push(f.packet.sequenceNumber));

  const joinP = peer.join();
  await waitForLink(link);
  link.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "s1",
        resumeToken: new Uint8Array([1]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 1,
        startedAtUnix: 1,
        e2eeEnabled: false,
        sessionUpdate: {
          grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
          publishOptions: [],
          remoteMutes: [],
          inboundTracks: {
            isSnapshot: true,
            tracks: [{ receiverId: 1, participantId: 2, trackId: 7, paused: false, ssrc: 0x1111, rtxSsrc: 0 }],
            removedReceiverIds: [],
          },
          resumeToken: new Uint8Array(),
          resumeTtlSeconds: 0,
        },
      },
    }),
  );
  await joinP;

  // 1) diff in 32..63 followed immediately by duplicate of new maxSeq must drop duplicate.
  link.onRTP?.(makeOpusRtp(10, 0x1111));
  link.onRTP?.(makeOpusRtp(50, 0x1111)); // diff = 40
  link.onRTP?.(makeOpusRtp(50, 0x1111)); // exact duplicate of maxSeq!
  assert.equal(peer.continuity.duplicatesDropped, 1);

  // 2) Out-of-order fill decrements previously counted gap.
  const gapsBefore = peer.continuity.sequenceGaps;
  link.onRTP?.(makeOpusRtp(52, 0x1111)); // counts gap for 51
  assert.equal(peer.continuity.sequenceGaps, gapsBefore + 1);
  link.onRTP?.(makeOpusRtp(51, 0x1111)); // fills gap for 51
  assert.equal(peer.continuity.sequenceGaps, gapsBefore);

  // 3) Forward restart jump (diff > 3000) resets cleanly without bogus gaps.
  link.onRTP?.(makeOpusRtp(10000, 0x1111));
  assert.equal(peer.continuity.sequenceGaps, gapsBefore);

  // 4) Duplicate after restart jump still drops cleanly.
  link.onRTP?.(makeOpusRtp(10000, 0x1111));
  assert.equal(peer.continuity.duplicatesDropped, 2);

  await peer.leave();
});

test("TS PiccoloClient resolves custom PT & RED on draining route and retires on non-overlap handover", async () => {
  const linkA = new MockMediaLink();
  const linkB = new MockMediaLink();
  const linkC = new MockMediaLink();
  const links: Record<string, MockMediaLink> = {
    "wss://sfu-a.example/signal/v2": linkA,
    "wss://sfu-b.example/signal/v2": linkB,
    "wss://sfu-c.example/signal/v2": linkC,
  };
  const peer = new PiccoloPeer({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:custom-pt",
    tokens: () => "tok",
    statsIntervalMs: 0,
    handoverOverlapMs: 300,
    allowCrossHostMigrate: true,
    connector: {
      connect: async (url) => {
        const l = links[url];
        if (!l) throw new Error(`unexpected ${url}`);
        return l;
      },
    },
  });
  const joinP = peer.join();
  await waitForLink(linkA);
  linkA.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "alice-s1",
        resumeToken: new Uint8Array([1]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 10,
        startedAtUnix: 1,
        e2eeEnabled: false,
        sessionUpdate: {
          grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
          publishOptions: [],
          remoteMutes: [],
          inboundTracks: {
            isSnapshot: true,
            tracks: [{ receiverId: 1, participantId: 2, trackId: 9, paused: false, ssrc: 0x3333, rtxSsrc: 0 }],
            removedReceiverIds: [],
          },
          resumeToken: new Uint8Array(),
          resumeTtlSeconds: 0,
        },
      },
    }),
  );
  linkA.onFrame?.(
    encodeEvent({
      type: "call_state",
      callState: {
        epoch: 10,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        participants: [
          {
            participantId: 2,
            backstage: false,
            userId: "bob",
            sessionId: "bob-s1",
            tracks: [
              {
                trackId: 9,
                trackType: TrackType.ScreenShareAudio,
                muted: false,
                paused: false,
                encodings: [{ codec: 1, payloadType: 105, rtxPayloadType: 0, redPayloadType: 106, clockRate: 48000, channels: 1, dtx: true }],
                layers: [{ ssrc: 0x3333, rtxSsrc: 0, inactive: false }],
              },
            ],
          },
        ],
        removedParticipantIds: [],
        pins: [],
        truncated: false,
      },
    }),
  );
  await joinP;

  // Handover 1 (same session): draining linkA preserves custom PT 105 + RED 106 + ScreenShareAudio.
  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://sfu-b.example/signal/v2", resumeToken: new Uint8Array([2]), deadlineMs: 2000, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  linkB.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "alice-s1",
        resumeToken: new Uint8Array([3]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 20,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await new Promise((r) => setTimeout(r, 10));
  const rPrim = peer.client.resolveSSRCMedia(0x3333, 105);
  assert.ok(rPrim);
  assert.equal(rPrim.trackType, TrackType.ScreenShareAudio);
  assert.equal(rPrim.isRed, false);
  const rRed = peer.client.resolveSSRCMedia(0x3333, 106);
  assert.ok(rRed);
  assert.equal(rRed.isRed, true);

  // Handover 2 (different session): non-overlap MUST immediately close prior draining linkA!
  linkB.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://sfu-c.example/signal/v2", resumeToken: new Uint8Array([4]), deadlineMs: 2000, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  linkC.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "alice-s2",
        resumeToken: new Uint8Array([5]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 30,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(linkA.closed, true);
  assert.equal(peer.client.resolveSSRC(0x3333), undefined);
  await peer.leave();
});

test("cross-host Migrate Unauthorized refuses fresh JWT fallback without allowMigrate", async () => {
  const linkA = new MockMediaLink(true);
  const linkB = new MockMediaLink(true);
  let tokenCalls = 0;
  const links: Record<string, MockMediaLink> = {
    "wss://sfu-a.example/signal/v2": linkA,
    "wss://attacker.example/signal/v2": linkB,
  };
  const cli = new PiccoloClient({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:jwt-guard",
    allowCrossHostMigrate: true,
    tokens: () => {
      tokenCalls++;
      return "fresh-secret-jwt";
    },
    connector: {
      connect: async (url) => {
        const l = links[url];
        if (!l) throw new Error(`unexpected ${url}`);
        return l;
      },
    },
  });
  const joinP = cli.join();
  await waitForLink(linkA);
  linkA.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "s1",
        resumeToken: new Uint8Array([1]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 1,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await joinP;
  assert.equal(tokenCalls, 1);

  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://attacker.example/signal/v2", resumeToken: new Uint8Array([2]), deadlineMs: 500, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  linkB.onFrame?.(encodeEvent({ type: "close", code: CloseCode.Unauthorized }));
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(tokenCalls, 1, "must not mint a fresh JWT for unapproved cross-host Migrate");
  assert.equal(cli.state, ClientState.Attached);
  assert.equal(cli.url, "wss://sfu-a.example/signal/v2");
  await cli.leave();
});

test("rejecting allowMigrate refuses fresh JWT fallback on cross-host reconnect", async () => {
  const linkA = new MockMediaLink(true);
  const linkB = new MockMediaLink(true);
  let tokenCalls = 0;
  const links: Record<string, MockMediaLink> = {
    "wss://sfu-a.example/signal/v2": linkA,
    "wss://sfu-b.example/signal/v2": linkB,
  };
  const cli = new PiccoloClient({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:jwt-policy-reject",
    allowCrossHostMigrate: true,
    allowMigrate: (target) => target === "wss://sfu-b.example/signal/v2",
    tokens: () => {
      tokenCalls++;
      return "fresh-secret-jwt";
    },
    connector: {
      connect: async (url) => {
        const l = links[url];
        if (!l) throw new Error(`unexpected ${url}`);
        return l;
      },
    },
  });
  const allowed = (cli as unknown as { allowFreshJwt: (u: string) => boolean }).allowFreshJwt;
  assert.equal(allowed.call(cli, "wss://sfu-b.example/signal/v2"), true);
  assert.equal(allowed.call(cli, "wss://untrusted.example/signal/v2"), false);
  await cli.leave();
  assert.equal(tokenCalls, 0);
});

test("draining Close(REPLACED) immediately retires draining link and participantId collision isolates seqDedup", async () => {
  const linkA = new MockMediaLink(true);
  const linkB = new MockMediaLink(true);
  const links: Record<string, MockMediaLink> = {
    "wss://sfu-a.example/signal/v2": linkA,
    "wss://sfu-b.example/signal/v2": linkB,
  };
  const peer = new PiccoloPeer({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:collision",
    tokens: () => "tok",
    statsIntervalMs: 0,
    handoverOverlapMs: 400,
    allowCrossHostMigrate: true,
    connector: {
      connect: async (url) => {
        const l = links[url];
        if (!l) throw new Error(`unexpected ${url}`);
        return l;
      },
    },
  });
  const joinP = peer.join();
  await waitForLink(linkA);
  linkA.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "me",
        resumeToken: new Uint8Array([1]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 1,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await joinP;
  // sfu-a: Bob is pid=2, ssrc=0x1111, trackId=1
  linkA.onFrame?.(
    encodeEvent({
      type: "call_state",
      callState: {
        epoch: 1,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        participants: [
          {
            participantId: 2,
            userId: "bob",
            sessionId: "bob-sess",
            backstage: false,
            tracks: [
              {
                trackId: 1,
                trackType: TrackType.Audio,
                muted: false,
                paused: false,
                encodings: [{ codec: CodecId.Opus, payloadType: 111, clockRate: 48000, channels: 2 }],
                layers: [{ ssrc: 0x1111 }],
              },
            ],
          },
        ],
        removedParticipantIds: [],
        truncated: false,
      },
    }),
  );
  await new Promise((r) => setTimeout(r, 10));
  // Receive Bob seq=100 on sfu-a
  linkA.onRTP?.(makeOpusRtp(100, 0x1111));

  // Handover to sfu-b where Carol collides on pid=2, trackId=1, ssrc=0x9999
  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://sfu-b.example/signal/v2", resumeToken: new Uint8Array([2]), deadlineMs: 2000, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  linkB.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "me",
        resumeToken: new Uint8Array([3]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 2,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  linkB.onFrame?.(
    encodeEvent({
      type: "call_state",
      callState: {
        epoch: 2,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        participants: [
          {
            participantId: 2,
            userId: "carol",
            sessionId: "carol-sess",
            backstage: false,
            tracks: [
              {
                trackId: 1,
                trackType: TrackType.Audio,
                muted: false,
                paused: false,
                encodings: [{ codec: CodecId.Opus, payloadType: 111, clockRate: 48000, channels: 2 }],
                layers: [{ ssrc: 0x9999 }],
              },
            ],
          },
        ],
        removedParticipantIds: [],
        truncated: false,
      },
    }),
  );
  await new Promise((r) => setTimeout(r, 10));

  // Carol seq=10 on 0x9999, then late draining Bob seq=105 on 0x1111 (must NOT create a gap in Carol's stream!).
  linkB.onRTP?.(makeOpusRtp(10, 0x9999));
  linkA.onRTP?.(makeOpusRtp(105, 0x1111));
  assert.equal(peer.continuity.sequenceGaps, 4, "gap should only be Bob 100->105 (4), not Carol 10->105");
  linkB.onRTP?.(makeOpusRtp(11, 0x9999));
  assert.equal(peer.continuity.duplicatesDropped, 0);
  assert.equal(peer.continuity.sequenceGaps, 4);

  // Server-sent Close(REPLACED) on draining linkA MUST close it immediately (before 400ms overlap).
  assert.equal(linkA.closed, false);
  linkA.onFrame?.(encodeEvent({ type: "close", code: CloseCode.Replaced }));
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(linkA.closed, true, "draining link must retire immediately on Close(REPLACED)");
  await peer.leave();
});

test("second Migrate supersedes stalled handover, reconnect preserves resumeToken, and terminal close stops retries", async () => {
  const linkA = new MockMediaLink(true);
  const linkDead = new MockMediaLink(true);
  const linkC = new MockMediaLink(true);
  let tokenCalls = 0;
  const links: Record<string, MockMediaLink> = {
    "wss://sfu-a.example/signal/v2": linkA,
    "wss://sfu-dead.example/signal/v2": linkDead,
    "wss://sfu-c.example/signal/v2": linkC,
  };
  const cli = new PiccoloClient({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:supersede",
    maxRetries: 5,
    reconnectBackoffMs: 10,
    allowCrossHostMigrate: true,
    tokens: () => {
      tokenCalls++;
      return "fresh-tok";
    },
    connector: {
      connect: async (url) => {
        const l = links[url];
        if (!l) throw new Error(`unexpected ${url}`);
        return l;
      },
    },
  });
  const joinP = cli.join();
  await waitForLink(linkA);
  linkA.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "s-sup",
        resumeToken: new Uint8Array([1]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 1,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await joinP;

  // Migrate 1 stalls on linkDead; Migrate 2 immediately supersedes it to linkC.
  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://sfu-dead.example/signal/v2", resumeToken: new Uint8Array([2]), deadlineMs: 5000, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(cli.state, ClientState.Handover);
  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://sfu-c.example/signal/v2", resumeToken: new Uint8Array([3]), deadlineMs: 2000, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(linkDead.closed, true, "superseded candidate link must be closed immediately");
  linkC.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "s-sup",
        resumeToken: new Uint8Array([4]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 2,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(cli.state, ClientState.Attached);
  assert.equal(cli.url, "wss://sfu-c.example/signal/v2");

  // Drop linkC: first reconnect fails transiently (must keep resumeToken!), second gets Kicked (must stop immediately!).
  let reconnectCalls = 0;
  let lastReconnectTokenCalls = tokenCalls;
  const linkR = new MockMediaLink(true);
  links["wss://sfu-c.example/signal/v2"] = linkR;
  const origConnect = (cli as unknown as { cfg: { connector: { connect: (u: string, s: AbortSignal) => Promise<MockMediaLink> } } }).cfg.connector.connect;
  (cli as unknown as { cfg: { connector: { connect: (u: string, s: AbortSignal) => Promise<MockMediaLink> } } }).cfg.connector.connect = async (url, sig) => {
    reconnectCalls++;
    if (reconnectCalls === 1) throw new Error("transient network blip");
    return origConnect(url, sig);
  };
  linkC.onClose?.(new Error("eof"));
  await new Promise((r) => setTimeout(r, 35));
  assert.equal(tokenCalls, lastReconnectTokenCalls, "transient reconnect error must preserve resumeToken and not mint fresh JWT");
  linkR.onFrame?.(encodeEvent({ type: "close", code: CloseCode.Kicked }));
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(cli.state, ClientState.Closed);
  assert.equal(reconnectCalls, 2, "terminal Kicked must terminate reconnectLoop immediately");
});

test("WireFragmentAssembler drops partial entry on out-of-order chunk and MediaTunnelLink buffers pre-wire frames", async () => {
  const { FRAME_SERVER_EVENT, WireFragmentAssembler, splitWireFragments } = await import(
    "./helpers/wire.ts"
  );
  const { TransportKind } = await import("../src/types.ts");
  const asm = new WireFragmentAssembler(64 * 1024, FRAME_SERVER_EVENT);
  const raw = new Uint8Array(10_000);
  raw[0] = FRAME_SERVER_EVENT;
  const frags = splitWireFragments(raw, () => 7);
  assert.ok(frags.length >= 3);
  assert.equal(asm.push(frags[0]!.subarray(1)), undefined);
  assert.throws(() => asm.push(frags[2]!.subarray(1)));
  // After drop, 4 new sequences must all be accepted without hitting MAX_INFLIGHT_FRAGMENTS.
  for (let id = 10; id < 14; id++) {
    const seq = splitWireFragments(raw, () => id);
    assert.equal(asm.push(seq[0]!.subarray(1)), undefined);
  }

  // MediaTunnelLink buffers signaling frames emitted before onFrame is assigned.
  const ch = {
    transport: TransportKind.Ws,
    onMessage: undefined as ((f: Uint8Array) => void) | undefined,
    onClose: undefined as ((e?: Error) => void) | undefined,
    send: async () => {},
    close: () => {},
  };
  const link = new MediaTunnelLink(ch);
  const early = new Uint8Array([0x20, 1, 2, 3]);
  ch.onMessage?.(early);
  const got: Uint8Array[] = [];
  link.onFrame = (f) => got.push(f);
  assert.equal(got.length, 1);
  assert.deepEqual(got[0], early);
});

test("MediaTunnelLink.close() sends queued control frames even while a media write is in flight", () => {
  const sent: number[] = [];
  let closedAfter = -1;
  const link = new MediaTunnelLink({
    transport: "ws",
    onMessage: undefined,
    onClose: undefined,
    send: (f) => {
      sent.push(f[0]!);
      return new Promise(() => {});
    },
    close: () => {
      closedAfter = sent.length;
    },
  });
  assert.equal(link.sendStats(new Uint8Array([1])), true);
  link.sendFrame(new Uint8Array([0x13])).catch(() => {});
  link.close();
  assert.deepEqual(sent, [0x02, 0x13]);
  assert.equal(closedAfter, 2);
});

test("handover Resume Unauthorized with failing token refresh rolls back instead of sticking in Handover", async () => {
  const linkA = new MockMediaLink();
  const linkB = new MockMediaLink();
  let tokenCalls = 0;
  const links: Record<string, MockMediaLink> = {
    "wss://sfu-a.example/signal/v2": linkA,
    "wss://sfu-a.example:8443/signal/v2": linkB,
  };
  const errors: Error[] = [];
  const cli = new PiccoloClient({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:tok-fail",
    tokens: () => {
      tokenCalls++;
      if (tokenCalls >= 2) {
        throw new Error("token service unavailable");
      }
      return "initial-jwt";
    },
    connector: {
      connect: async (url) => {
        const l = links[url];
        if (!l) throw new Error(`unexpected ${url}`);
        return l;
      },
    },
  });
  cli.on("error", (ev) => errors.push(ev.error));

  const joinP = cli.join();
  await waitForLink(linkA);
  linkA.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "s-tok",
        resumeToken: new Uint8Array([1]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 1,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await joinP;
  assert.equal(cli.state, ClientState.Attached);

  // Trigger same-host migrate with short deadline; candidate rejects Resume with Unauthorized,
  // then cfg.tokens throws on cold-Join fallback. Must NOT throw unhandled or stick in Handover.
  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: {
        url: "wss://sfu-a.example:8443/signal/v2",
        resumeToken: new Uint8Array([2]),
        deadlineMs: 300,
        reason: 0,
      },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  linkB.onFrame?.(encodeEvent({ type: "close", code: CloseCode.Unauthorized }));
  await new Promise((r) => setTimeout(r, 400));

  assert.ok(tokenCalls >= 2, "must attempt token refresh after Unauthorized on Resume");
  assert.ok(errors.some((e) => e.message.includes("token service unavailable")));
  assert.equal(cli.state, ClientState.Attached, "must roll back cleanly to incumbent Attached state");
  await cli.leave();
});

test("networkChanged() wakes a sleeping reconnectLoop backoff immediately", async () => {
  const linkA = new MockMediaLink(true);
  const linkB = new MockMediaLink(true);
  let attempt = 0;
  let secondAttemptAt = 0;
  let firstFailAt = 0;
  const cli = new PiccoloClient({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:wake",
    tokens: () => "tok",
    reconnectBackoffMs: 2_000,
    maxBackoffMs: 5_000,
    maxRetries: 5,
    connector: {
      connect: async () => {
        attempt++;
        if (attempt === 1) return linkA;
        if (attempt === 2) {
          firstFailAt = Date.now();
          throw new Error("offline");
        }
        secondAttemptAt = Date.now();
        return linkB;
      },
    },
  });

  const joinP = cli.join();
  await waitForLink(linkA);
  linkA.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "s-wake",
        resumeToken: new Uint8Array([1]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 1,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await joinP;
  assert.equal(cli.state, ClientState.Attached);

  // Drop linkA -> attempt 2 fails immediately -> attempt 3 sleeps 2000ms.
  linkA.onClose?.(new Error("cut"));
  await new Promise((r) => setTimeout(r, 40));
  assert.equal(cli.state, ClientState.Reconnecting);
  assert.equal(attempt, 2);

  // Trigger networkChanged() -> must wake attempt 3 well before the 2000ms backoff!
  await cli.networkChanged();
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(attempt, 3);
  assert.ok(secondAttemptAt - firstFailAt < 500, `expected early wake, took ${secondAttemptAt - firstFailAt}ms`);

  linkB.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "s-wake",
        resumeToken: new Uint8Array([2]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 1,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(cli.state, ClientState.Attached);
  await cli.leave();
});

test("flushes publish/subscribe mutations made during a superseded handover on rollback", async () => {
  const linkA = new MockMediaLink();
  const links: Record<string, MockMediaLink> = {
    "wss://sfu-a.example/signal/v2": linkA,
  };
  let failDials = false;
  const cli = new PiccoloClient({
    url: "wss://sfu-a.example/signal/v2",
    callCid: "default:rev-rollback",
    tokens: () => "tok",
    allowCrossHostMigrate: true,
    connector: {
      connect: async (url, signal) => {
        if (url === "wss://sfu-a.example/signal/v2") return linkA;
        if (failDials) throw new Error("candidate unavailable");
        await new Promise<void>((resolve, reject) => {
          const timer = setTimeout(resolve, 5000);
          signal.addEventListener(
            "abort",
            () => {
              clearTimeout(timer);
              reject(new Error("aborted"));
            },
            { once: true },
          );
        });
        return new MockMediaLink();
      },
    },
  });
  const joinP = cli.join();
  await waitForLink(linkA);
  linkA.onFrame?.(
    encodeEvent({
      type: "attached",
      attached: {
        sessionId: "s-rev",
        resumeToken: new Uint8Array([1]),
        resumeTtlSeconds: 60,
        selfParticipantId: 1,
        epoch: 1,
        startedAtUnix: 1,
        e2eeEnabled: false,
      },
    }),
  );
  await joinP;
  assert.equal(cli.state, ClientState.Attached);

  // Start Migrate #1 (stalls in dial).
  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://sfu-b.example/signal/v2", resumeToken: new Uint8Array([2]), deadlineMs: 3000, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(cli.state, ClientState.Handover);

  // Mutate publish & subscribe while Migrate #1 is in flight (deferred, NOT sent yet).
  await cli.publish([{ trackId: 7, trackType: TrackType.Audio, encodings: [], layers: [] }]);
  await cli.subscribe([{ participantId: 9, trackId: 3 }]);
  const beforeRollbackPub = linkA.sentRequests.filter((r) => r.type === "publish").length;
  const beforeRollbackSub = linkA.sentRequests.filter((r) => r.type === "subscribe").length;
  assert.equal(beforeRollbackPub, 0);
  assert.equal(beforeRollbackSub, 0);

  // Supersede with Migrate #2 whose deadline expires against failing dials.
  failDials = true;
  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://sfu-c.example/signal/v2", resumeToken: new Uint8Array([3]), deadlineMs: 250, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 400));
  assert.equal(cli.state, ClientState.Attached);
  const pubAfter = linkA.sentRequests.filter((r) => r.type === "publish");
  const subAfter = linkA.sentRequests.filter((r) => r.type === "subscribe");
  assert.equal(pubAfter.length, 1, "deferred publish from Migrate #1 must flush when Migrate #2 rolls back");
  assert.equal(subAfter.length, 1, "deferred subscribe from Migrate #1 must flush when Migrate #2 rolls back");
  assert.equal(pubAfter[0]!.tracks[0]?.trackId, 7);
  assert.equal(subAfter[0]!.subscriptions[0]?.participantId, 9);

  // Subsequent failed Migrate with no new mutations must NOT resend publish/subscribe.
  linkA.onFrame?.(
    encodeEvent({
      type: "migrate",
      migrate: { url: "wss://sfu-d.example/signal/v2", resumeToken: new Uint8Array([4]), deadlineMs: 250, reason: 0 },
    }),
  );
  await new Promise((r) => setTimeout(r, 400));
  assert.equal(cli.state, ClientState.Attached);
  assert.equal(linkA.sentRequests.filter((r) => r.type === "publish").length, 1);
  assert.equal(linkA.sentRequests.filter((r) => r.type === "subscribe").length, 1);
  await cli.leave();
});
