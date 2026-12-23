import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  normalizeAuth,
  PiccoloCall,
  type AudioAdapter,
  type AudioLevels,
  type AudioSource,
} from "../src/call.ts";
import { encodeEvent } from "../src/proto.ts";
import { decodeStatsReport } from "../src/qst1.ts";
import { encodeRtpPacket } from "../src/rtp.ts";
import { WebSocketConnector, type WebSocketLike } from "../src/transports/websocket.ts";
import {
  CodecId,
  FRAME_SERVER_EVENT,
  TrackType,
  TransportKind,
  type Connector,
  type InboundAudioFrame,
  type TransportLink,
} from "../src/types.ts";
import { encodeCustomEventFrame } from "../src/wire.ts";

class MockAudioAdapter implements AudioAdapter {
  readonly supported = true;
  unlocked = 0;
  speaker = true;
  decoded = 0;
  micRunning = false;
  sourceRunning = false;
  resets = 0;
  closed = false;
  private levelCb?: (l: AudioLevels) => void;
  private emitOpus?: (b: Uint8Array) => void;
  private emitError?: (msg: string) => void;
  failNextMic = false;

  unlock(speakerEnabled = true): void {
    this.unlocked++;
    this.speaker = speakerEnabled;
  }
  setSpeaker(enabled: boolean): void {
    this.speaker = enabled;
  }
  decode(_frame: InboundAudioFrame): void {
    this.decoded++;
    this.levelCb?.({ rx: 42, tx: this.micRunning ? 30 : 0 });
  }
  async startMic(
    onOpus: (b: Uint8Array) => void,
    _isMuted: () => boolean,
    onError: (msg: string) => void,
  ): Promise<void> {
    if (this.failNextMic) {
      this.failNextMic = false;
      throw new Error("mic denied");
    }
    this.micRunning = true;
    this.emitOpus = onOpus;
    this.emitError = onError;
  }
  stopMic(): void {
    this.micRunning = false;
    this.emitOpus = undefined;
    this.emitError = undefined;
  }
  async startSource(
    _src: AudioSource,
    onOpus: (b: Uint8Array) => void,
    _isMuted: () => boolean,
    onError: (msg: string) => void,
  ): Promise<void> {
    this.sourceRunning = true;
    this.emitOpus = onOpus;
    this.emitError = onError;
  }
  stopSource(): void {
    this.sourceRunning = false;
    this.emitOpus = undefined;
    this.emitError = undefined;
  }
  pushTestOpus(bytes: Uint8Array): void {
    this.emitOpus?.(bytes);
  }
  pushTestError(msg: string): void {
    this.emitError?.(msg);
  }
  stats() {
    return { playedMs: 640, underruns: 1, bufferMs: 40 };
  }
  onLevels(fn: (l: AudioLevels) => void): () => void {
    this.levelCb = fn;
    return () => {
      if (this.levelCb === fn) this.levelCb = undefined;
    };
  }
  reset(): void {
    this.resets++;
  }
  close(): void {
    this.closed = true;
    this.stopMic();
    this.stopSource();
  }
}

class FakeLink implements TransportLink {
  readonly transport = TransportKind.Ws;
  readonly mediaCapable = true;
  readonly maxDatagramSize = 1200;
  readonly usesDatagrams = false;
  onFrame: ((frame: Uint8Array) => void) | undefined;
  onRTP: ((packet: Uint8Array) => void) | undefined;
  onRTCP: ((packet: Uint8Array) => void) | undefined;
  onStats: ((frame: Uint8Array) => void) | undefined;
  onEphemeral: ((frame: Uint8Array) => void) | undefined;
  onClose: ((error?: Error) => void) | undefined;

  sentFrames: Uint8Array[] = [];
  sentRTP: Uint8Array[] = [];
  sentStats: Uint8Array[] = [];
  sentEphemeral: Uint8Array[] = [];

  async sendFrame(frame: Uint8Array): Promise<void> {
    this.sentFrames.push(frame);
    if (frame[0] === 0x10) {
      queueMicrotask(() => {
        this.onFrame?.(
          encodeEvent({
            type: "attached",
            attached: {
              sessionId: "sess-call-1",
              resumeToken: new Uint8Array([1, 2, 3]),
              resumeTtlSeconds: 60,
              selfParticipantId: 7,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
              callState: {
                epoch: 1,
                version: 1,
                truncated: false,
                total: 2,
                anonymous: 0,
                pins: [],
                upserted: [
                  {
                    participantId: 1,
                    backstage: false,
                    userId: "aria",
                    sessionId: "aria-sess",
                    tracks: [
                      {
                        trackId: 1,
                        trackType: TrackType.Audio,
                        muted: false,
                        paused: false,
                        encodings: [
                          {
                            codec: CodecId.Opus,
                            payloadType: 96,
                            rtxPayloadType: 0,
                            redPayloadType: 0,
                            clockRate: 48_000,
                            channels: 1,
                            dtx: true,
                            fmtp: "",
                          },
                        ],
                        layers: [
                          {
                            ssrc: 0x11223344,
                            rtxSsrc: 0,
                            rid: "",
                            width: 0,
                            height: 0,
                            fps: 0,
                            maxBitrateBps: 0,
                            inactive: false,
                          },
                        ],
                      },
                    ],
                  },
                ],
                removed: [],
              },
              sessionUpdate: {
                grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
                remoteMutes: [],
                inboundTracks: {
                  isSnapshot: true,
                  tracks: [
                    {
                      receiverId: 10,
                      participantId: 1,
                      trackId: 1,
                      paused: false,
                      ssrc: 0x11223344,
                      rtxSsrc: 0,
                    },
                  ],
                  removedReceiverIds: [],
                },
              },
            },
          }),
        );
      });
    }
  }
  sendRTP(pkt: Uint8Array): boolean {
    this.sentRTP.push(pkt);
    return true;
  }
  sendRTCP(): boolean {
    return true;
  }
  sendStats(frame: Uint8Array): boolean {
    this.sentStats.push(frame);
    return true;
  }
  sendEphemeral(frame: Uint8Array): boolean {
    this.sentEphemeral.push(frame);
    return true;
  }
  close(): void {
    this.onClose?.();
  }
}

describe("PiccoloCall", () => {
  it("encodes auth JSON objects, strings, bytes, and async providers", async () => {
    const ac = new AbortController();
    const objBytes = await normalizeAuth({ user_id: "u1", roles: ["speaker"] })(ac.signal);
    assert.deepEqual(JSON.parse(new TextDecoder().decode(objBytes)), { user_id: "u1", roles: ["speaker"] });
    assert.equal(await normalizeAuth("jwt-token")(ac.signal), "jwt-token");
    const raw = new Uint8Array([1, 2, 3]);
    assert.equal(await normalizeAuth(raw)(ac.signal), raw);
    assert.equal(await normalizeAuth(async () => "dyn")(ac.signal), "dyn");
    const dynObjBytes = await normalizeAuth(async () => ({ user_id: "u2", roles: ["listener"] }))(ac.signal);
    assert.deepEqual(JSON.parse(new TextDecoder().decode(dynObjBytes)), { user_id: "u2", roles: ["listener"] });
  });

  it("applies transformUrl in WebSocketConnector for initial and migrate targets", async () => {
    const opened: string[] = [];
    class FakeWs implements WebSocketLike {
      binaryType = "arraybuffer";
      readyState = 1;
      onopen: ((ev: unknown) => void) | null = null;
      onmessage: ((ev: { data: unknown }) => void) | null = null;
      onerror: ((ev: unknown) => void) | null = null;
      onclose: ((ev: { code?: number; reason?: string }) => void) | null = null;
      constructor(url: string) {
        opened.push(url);
        queueMicrotask(() => this.onopen?.({}));
      }
      send(): void {}
      close(): void {
        this.readyState = 3;
      }
    }
    const connector = new WebSocketConnector({
      WebSocket: FakeWs,
      transformUrl: (target) => `ws://127.0.0.1:9999/ws?target=${encodeURIComponent(target)}`,
    });
    const ac = new AbortController();
    const link1 = await connector.connect("127.0.0.1:14543", ac.signal);
    const link2 = await connector.connect("wss://127.0.0.1:14544/signal/v2", ac.signal);
    link1.close();
    link2.close();
    assert.deepEqual(opened, [
      `ws://127.0.0.1:9999/ws?target=${encodeURIComponent("wss://127.0.0.1:14543/signal/v2")}`,
      `ws://127.0.0.1:9999/ws?target=${encodeURIComponent("wss://127.0.0.1:14544/signal/v2")}`,
    ]);
  });

  it("wires call.audio, call.send, unsubscribe handles, participants event, grant revocation, and final QST1", async () => {
    const link = new FakeLink();
    const connector: Connector = { connect: async () => link };
    const audio = new MockAudioAdapter();
    let watched = 0;
    let unwatched = 0;
    const levels: AudioLevels[] = [];
    const frames: InboundAudioFrame[] = [];
    const participantSnapshots: number[] = [];

    const audioErrors: string[] = [];
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:test",
      connector,
      auth: { user_id: "web", roles: ["speaker"] },
      statsIntervalMs: 0,
      audio: {
        adapter: audio,
        toneSource: () => ({ sampleRate: 48_000, frameSamples: 960, nextFrame: (o) => o.fill(0.1) }),
        onError: (err) => audioErrors.push(err.message),
      },
      networkWatcher: () => ({ start: () => watched++, stop: () => unwatched++ }),
    });
    assert.equal(call.audio.adapter, audio);
    assert.equal(call.audio.supported, true);

    const unsubLevels = call.audio.onLevels((l) => levels.push(l));
    const unsubFrames = call.audio.onFrame((f) => frames.push(f));
    const unsubParticipants = call.on("participants", (list) => participantSnapshots.push(list.length));

    let chatCount = 0;
    let gotChat: { text: string } | undefined;
    const unsubChat = call.onEvent<{ text: string }>("chat.message", (p) => {
      chatCount++;
      gotChat = p;
    });

    const info = await call.join();
    assert.equal(info.sessionId, "sess-call-1");
    assert.equal(audio.unlocked, 1);
    assert.equal(watched, 1);

    // on("participants") fires on call_state updates.
    link.onFrame?.(
      encodeEvent({
        type: "call_state",
        callState: {
          epoch: 1,
          version: 2,
          isSnapshot: true,
          chunkIndex: 0,
          moreChunks: false,
          truncated: false,
          participantCount: { total: 1, anonymous: 0 },
          removedParticipantIds: [],
          participants: [
            { participantId: 1, backstage: false, userId: "aria", sessionId: "aria-sess", tracks: [] },
          ],
        },
      }),
    );
    assert.deepEqual(participantSnapshots, [1]);

    // Inbound RTP decodes through adapter and emits levels + frames.
    const rtp = encodeRtpPacket({
      ssrc: 0x11223344,
      sequenceNumber: 1,
      timestamp: 960,
      payloadType: 96,
      payload: new Uint8Array([1, 2, 3, 4]),
    });
    link.onRTP?.(rtp);
    assert.equal(call.audio.rxPackets, 1);
    assert.equal(frames.length, 1);
    assert.equal(audio.decoded, 1);
    assert.deepEqual(call.audio.stats, { playedMs: 640, underruns: 1, bufferMs: 40 });
    assert.deepEqual(levels.at(-1), { rx: 42, tx: 0 });

    // Unsubscribe stops further callbacks.
    unsubLevels();
    unsubFrames();
    unsubParticipants();
    link.onRTP?.(
      encodeRtpPacket({
        ssrc: 0x11223344,
        sequenceNumber: 2,
        timestamp: 1920,
        payloadType: 96,
        payload: new Uint8Array([5, 6]),
      }),
    );
    assert.equal(call.audio.rxPackets, 2);
    assert.equal(frames.length, 1);
    assert.equal(levels.length, 1);

    // Speaker output toggle.
    call.audio.setSpeaker(false);
    assert.equal(call.audio.speakerEnabled, false);
    assert.equal(audio.speaker, false);

    // Capture failure rolls back cleanly without leaving micEnabled stuck true.
    audio.failNextMic = true;
    await assert.rejects(() => call.audio.setMic(true), /mic denied/);
    assert.equal(call.audio.micEnabled, false);

    // Mic, mute, encoder error forwarding & tone source publishing.
    await call.audio.setMic(true);
    assert.equal(call.audio.micEnabled, true);
    audio.pushTestOpus(new Uint8Array([9, 8, 7]));
    assert.equal(link.sentRTP.length, 1);
    audio.pushTestError("opus boom");
    assert.deepEqual(audioErrors, ["opus boom"]);

    await call.audio.setMuted(true);
    assert.equal(call.audio.muted, true);
    await call.audio.setMuted(false);
    assert.equal(call.audio.muted, false);

    await call.audio.setTone(true);
    assert.equal(call.audio.micEnabled, false);
    assert.equal(call.audio.sourceEnabled, true);

    // Unified call.send supports omitted payload, object, string, Uint8Array, and reliable: false.
    await call.send("ping");
    await call.send("chat.message", { text: "hi" });
    await call.send("chat.note", "plain text");
    await call.send("raw.bin", new Uint8Array([1, 2, 3]));
    assert.equal(call.send("reaction.burst", { emoji: "🔥" }, { reliable: false }), true);
    assert.equal(link.sentEphemeral.length, 1);

    link.onFrame?.(
      encodeCustomEventFrame(
        FRAME_SERVER_EVENT,
        "chat.message",
        new TextEncoder().encode(JSON.stringify({ text: "yo" })),
      ),
    );
    assert.deepEqual(gotChat, { text: "yo" });
    assert.equal(chatCount, 1);

    unsubChat();
    link.onFrame?.(
      encodeCustomEventFrame(
        FRAME_SERVER_EVENT,
        "chat.message",
        new TextEncoder().encode(JSON.stringify({ text: "ignored" })),
      ),
    );
    assert.equal(chatCount, 1);

    // Revoking canPublishAudio automatically stops active source.
    link.onFrame?.(
      encodeEvent({
        type: "session_update",
        sessionUpdate: {
          grants: { canPublishAudio: false, canPublishVideo: false, canScreenshare: false },
          remoteMutes: [],
        },
      }),
    );
    assert.equal(call.audio.sourceEnabled, false);
    assert.equal(audio.sourceRunning, false);

    // Leave sends final QST1 report using adapter stats and stops watcher.
    await call.leave();
    assert.equal(unwatched, 1);
    assert.equal(link.sentStats.length, 1);
    const finalReport = decodeStatsReport(link.sentStats[0]!);
    assert.equal(finalReport.isFinal, true);
    assert.equal(finalReport.tracks[0]?.playedMs, 640);
    assert.equal(finalReport.tracks[0]?.underruns, 1);

    call.close();
    assert.equal(audio.closed, true);
  });
});
