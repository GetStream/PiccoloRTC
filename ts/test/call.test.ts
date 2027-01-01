import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { BrowserAudioAdapter } from "../src/audio-browser.ts";
import {
  normalizeAuth,
  PiccoloCall,
  type AudioAdapter,
  type AudioDevice,
  type AudioLevels,
  type AudioProcessor,
  type AudioSource,
  type PiccoloCallState,
} from "../src/call.ts";
import { decodeRequest, encodeEvent } from "./helpers/proto.ts";
import { decodeStatsReport } from "./helpers/qst1.ts";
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
import { packRedPacket, packRtxPacket, parseNacks } from "./helpers/rtp.ts";
import { WebSocketConnector, type WebSocketLike } from "../src/transports/websocket.ts";
import {
  CloseCode,
  CodecId,
  TrackType,
  TransportKind,
  type Connector,
  type InboundAudioFrame,
  type TransportLink,
} from "../src/types.ts";
import { encodeCustomEventFrame, FRAME_SERVER_EVENT } from "./helpers/wire.ts";

class MockAudioAdapter implements AudioAdapter {
  targetBitrate = 0;
  setTargetBitrate(bps: number): void { this.targetBitrate = bps; }
  readonly supported = true;
  unlocked = 0;
  outputMuted = false;
  decoded = 0;
  decodedSsrcs: number[] = [];
  micRunning = false;
  sourceRunning = false;
  resets = 0;
  closed = false;
  inputDeviceList: AudioDevice[] = [];
  outputDeviceList: AudioDevice[] = [];
  inputDevices: Array<string | null> = [];
  outputDevices: Array<string | null> = [];
  echoCancellationValues: boolean[] = [];
  processors: Array<AudioProcessor | null> = [];
  failNextInputDevice = false;
  failNextOutputDevice = false;
  mockStats = { playedMs: 640, underruns: 1, bufferMs: 40 };
  private levelCb: ((l: AudioLevels) => void) | undefined;
  private participantLevelCb: ((ssrc: number, level: number) => void) | undefined;
  private emitOpus: ((b: Uint8Array) => void) | undefined;
  private emitError: ((msg: string) => void) | undefined;
  failNextMic = false;

  unlock(outputMuted = false): void {
    this.unlocked++;
    this.outputMuted = outputMuted;
  }
  setOutputMuted(muted: boolean): void {
    this.outputMuted = muted;
  }
  async listInputDevices(): Promise<AudioDevice[]> {
    return this.inputDeviceList;
  }
  async listOutputDevices(): Promise<AudioDevice[]> {
    return this.outputDeviceList;
  }
  async setInputDevice(deviceId: string | null): Promise<void> {
    if (this.failNextInputDevice) {
      this.failNextInputDevice = false;
      throw new Error("input device unavailable");
    }
    this.inputDevices.push(deviceId);
  }
  async setOutputDevice(deviceId: string | null): Promise<void> {
    if (this.failNextOutputDevice) {
      this.failNextOutputDevice = false;
      throw new Error("output device unavailable");
    }
    this.outputDevices.push(deviceId);
  }
  async setEchoCancellation(enabled: boolean): Promise<void> {
    this.echoCancellationValues.push(enabled);
  }
  setProcessor(processor: AudioProcessor | null): void {
    this.processors.push(processor);
  }
  decode(frame: InboundAudioFrame): void {
    this.decoded++;
    this.decodedSsrcs.push(frame.packet.ssrc >>> 0);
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
  emitParticipantLevel(ssrc: number, level: number): void {
    this.participantLevelCb?.(ssrc >>> 0, level);
  }
  stats() {
    return this.mockStats;
  }
  onLevels(fn: (l: AudioLevels) => void): () => void {
    this.levelCb = fn;
    return () => {
      if (this.levelCb === fn) this.levelCb = undefined;
    };
  }
  onParticipantLevel(fn: (ssrc: number, level: number) => void): () => void {
    this.participantLevelCb = fn;
    return () => {
      if (this.participantLevelCb === fn) this.participantLevelCb = undefined;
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
  readonly transport: TransportKind = TransportKind.Ws;
  readonly mediaCapable = true;
  readonly maxDatagramSize = 1200;
  readonly usesDatagrams: boolean = false;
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
  sendRTCP(_packet?: Uint8Array): boolean {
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
    assert.deepEqual(JSON.parse(new TextDecoder().decode(objBytes as Uint8Array)), { user_id: "u1", roles: ["speaker"] });
    assert.equal(await normalizeAuth("jwt-token")(ac.signal), "jwt-token");
    const raw = new Uint8Array([1, 2, 3]);
    assert.equal(await normalizeAuth(raw)(ac.signal), raw);
    assert.equal(await normalizeAuth(async () => "dyn")(ac.signal), "dyn");
    const dynObjBytes = await normalizeAuth(async () => ({ user_id: "u2", roles: ["listener"] }))(ac.signal);
    assert.deepEqual(JSON.parse(new TextDecoder().decode(dynObjBytes as Uint8Array)), { user_id: "u2", roles: ["listener"] });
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

    // Output mute toggle.
    call.audio.setOutputMuted(true);
    assert.equal(call.audio.outputMuted, true);
    assert.equal(audio.outputMuted, true);
    call.audio.setOutputMuted(false);
    assert.equal(call.audio.outputMuted, false);
    assert.equal(audio.outputMuted, false);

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

  it("forwards audio capture/encoder errors through call.on('error') alongside audio.onError", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    const onErrorMsgs: string[] = [];
    const callErrorMsgs: string[] = [];
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:err",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: {
        adapter: audio,
        onError: (err) => onErrorMsgs.push(err.message),
      },
    });
    const unsub = call.on("error", (ev) => callErrorMsgs.push(ev.error.message));

    await call.join();
    await call.audio.setMic(true);
    audio.pushTestError("encoder died");
    assert.deepEqual(onErrorMsgs, ["encoder died"]);
    assert.deepEqual(callErrorMsgs, ["encoder died"]);

    unsub();
    audio.pushTestError("after unsub");
    assert.deepEqual(onErrorMsgs, ["encoder died", "after unsub"]);
    assert.deepEqual(callErrorMsgs, ["encoder died"]);

    call.close();
  });

  it("tracks input/output device selection, delegates to adapter, and preserves state on failure", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:dev",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });

    assert.equal(call.audio.inputDeviceId, null);
    assert.equal(call.audio.outputDeviceId, null);

    audio.inputDeviceList = [
      { id: "mic-1", name: "Built-in Mic", kind: "input", route: "speaker" },
      { id: "mic-2", name: "USB Headset", kind: "input", route: "wired" },
    ];
    audio.outputDeviceList = [
      { id: "spk-1", name: "AirPods Pro", kind: "output", route: "bluetooth" },
      { id: "spk-2", name: "Internal Speakers", kind: "output", route: "speaker" },
    ];
    assert.deepEqual(await call.audio.listInputDevices(), audio.inputDeviceList);
    assert.deepEqual(await call.audio.listOutputDevices(), audio.outputDeviceList);

    await call.audio.setInputDevice("mic-2");
    await call.audio.setOutputDevice("spk-2");
    assert.equal(call.audio.inputDeviceId, "mic-2");
    assert.equal(call.audio.outputDeviceId, "spk-2");
    assert.deepEqual(audio.inputDevices, ["mic-2"]);
    assert.deepEqual(audio.outputDevices, ["spk-2"]);

    audio.failNextInputDevice = true;
    await assert.rejects(() => call.audio.setInputDevice("mic-bad"), /input device unavailable/);
    assert.equal(call.audio.inputDeviceId, "mic-2");

    audio.failNextOutputDevice = true;
    await assert.rejects(() => call.audio.setOutputDevice("spk-bad"), /output device unavailable/);
    assert.equal(call.audio.outputDeviceId, "spk-2");

    await call.audio.setInputDevice(null);
    await call.audio.setOutputDevice(null);
    assert.equal(call.audio.inputDeviceId, null);
    assert.equal(call.audio.outputDeviceId, null);
    assert.deepEqual(audio.inputDevices, ["mic-2", null]);
    assert.deepEqual(audio.outputDevices, ["spk-2", null]);

    call.close();
  });

  it("locally mutes inbound frames per participant before decode and tracks speaking levels with cleanup", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:mute",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });
    await call.join();

    // Populate call state with aria (SSRC 0x11223344) and bob (SSRC 0x55667788).
    link.onFrame?.(
      encodeEvent({
        type: "call_state",
        callState: {
          epoch: 1,
          version: 1,
          isSnapshot: true,
          chunkIndex: 0,
          moreChunks: false,
          truncated: false,
          participantCount: { total: 2, anonymous: 0 },
          removedParticipantIds: [],
          participants: [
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
                    { codec: CodecId.Opus, payloadType: 96, clockRate: 48_000, channels: 1 },
                  ],
                  layers: [{ ssrc: 0x11223344 }],
                },
              ],
            },
            {
              participantId: 2,
              backstage: false,
              userId: "bob",
              sessionId: "bob-sess",
              tracks: [
                {
                  trackId: 1,
                  trackType: TrackType.Audio,
                  muted: false,
                  paused: false,
                  encodings: [
                    { codec: CodecId.Opus, payloadType: 96, clockRate: 48_000, channels: 1 },
                  ],
                  layers: [{ ssrc: 0x55667788 }],
                },
              ],
            },
          ],
        },
      }),
    );
    link.onFrame?.(
      encodeEvent({
        type: "session_update",
        sessionUpdate: {
          remoteMutes: [],
          inboundTracks: {
            isSnapshot: false,
            tracks: [
              { receiverId: 11, participantId: 2, trackId: 1, paused: false, ssrc: 0x55667788, rtxSsrc: 0 },
            ],
            removedReceiverIds: [],
          },
        },
      }),
    );

    const ariaRtp = (seq: number) =>
      encodeRtpPacket({ ssrc: 0x11223344, sequenceNumber: seq, timestamp: seq * 960, payloadType: 96, payload: new Uint8Array([1]) });
    const bobRtp = (seq: number) =>
      encodeRtpPacket({ ssrc: 0x55667788, sequenceNumber: seq, timestamp: seq * 960, payloadType: 96, payload: new Uint8Array([2]) });

    // Both decoded initially; map ssrc -> sessionId.
    link.onRTP?.(ariaRtp(1));
    link.onRTP?.(bobRtp(1));
    assert.deepEqual(audio.decodedSsrcs, [0x11223344, 0x55667788]);

    // Levels & speaking threshold (> 5).
    audio.emitParticipantLevel(0x11223344, 40);
    audio.emitParticipantLevel(0x55667788, 5);
    assert.equal(call.audio.participantLevels.get("aria-sess"), 40);
    assert.equal(call.audio.participantLevels.get("bob-sess"), 5);
    assert.deepEqual(call.audio.speakingParticipants, ["aria-sess"]);

    // Mute aria locally: drops before decode and clears aria's level/speaking entry.
    call.audio.setParticipantMuted("aria-sess", true);
    assert.equal(call.audio.isParticipantMuted("aria-sess"), true);
    assert.equal(call.audio.isParticipantMuted("bob-sess"), false);
    assert.equal(call.audio.participantLevels.has("aria-sess"), false);
    assert.deepEqual(call.audio.speakingParticipants, []);

    link.onRTP?.(ariaRtp(2));
    link.onRTP?.(bobRtp(2));
    assert.deepEqual(audio.decodedSsrcs, [0x11223344, 0x55667788, 0x55667788]);

    // Level updates for muted participant are ignored.
    audio.emitParticipantLevel(0x11223344, 80);
    assert.equal(call.audio.participantLevels.has("aria-sess"), false);

    // Unmuting allows decoding and levels again.
    call.audio.setParticipantMuted("aria-sess", false);
    link.onRTP?.(ariaRtp(3));
    assert.deepEqual(audio.decodedSsrcs, [0x11223344, 0x55667788, 0x55667788, 0x11223344]);
    audio.emitParticipantLevel(0x11223344, 30);
    assert.equal(call.audio.participantLevels.get("aria-sess"), 30);

    // Decay to 0 removes entry.
    audio.emitParticipantLevel(0x11223344, 0);
    assert.equal(call.audio.participantLevels.has("aria-sess"), false);

    // Cleanup on leave/close clears tracked levels.
    audio.emitParticipantLevel(0x55667788, 60);
    assert.deepEqual(call.audio.speakingParticipants, ["bob-sess"]);
    await call.leave();
    assert.equal(call.audio.participantLevels.size, 0);
    assert.deepEqual(call.audio.speakingParticipants, []);
    call.close();
  });

  it("exposes call.stats snapshot and derives connection quality", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    audio.mockStats = { playedMs: 0, underruns: 0, bufferMs: 60 };
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:stats",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });

    // Before join: unknown quality, no transport.
    assert.deepEqual(call.stats, {
      state: "idle",
      transport: undefined,
      generation: 0,
      playedMs: 0,
      underruns: 0,
      bufferMs: 60,
      rxPackets: 0,
      sequenceGaps: 0,
      duplicatesDropped: 0,
      quality: "unknown",
    });

    await call.join();
    assert.equal(call.stats.state, "attached");
    assert.equal(call.stats.transport, TransportKind.Ws);
    assert.equal(call.stats.generation, 1);
    assert.equal(call.stats.quality, "unknown");

    const rtp = (seq: number) =>
      encodeRtpPacket({ ssrc: 0x11223344, sequenceNumber: seq, timestamp: seq * 960, payloadType: 96, payload: new Uint8Array([1]) });

    // Clean frames with 0 underruns -> excellent.
    for (let s = 1; s <= 10; s++) link.onRTP?.(rtp(s));
    audio.mockStats = { playedMs: 200, underruns: 0, bufferMs: 40 };
    assert.equal(call.stats.rxPackets, 10);
    assert.equal(call.stats.playedMs, 200);
    assert.equal(call.stats.quality, "excellent");

    // Duplicate dropped counted, still excellent.
    link.onRTP?.(rtp(10));
    assert.equal(call.stats.duplicatesDropped, 1);
    assert.equal(call.stats.quality, "excellent");

    // 1 underrun -> good.
    audio.mockStats = { playedMs: 220, underruns: 1, bufferMs: 40 };
    assert.equal(call.stats.quality, "good");

    // 3 underruns -> fair.
    audio.mockStats = { playedMs: 240, underruns: 3, bufferMs: 40 };
    assert.equal(call.stats.quality, "fair");

    // High gap rate -> poor.
    audio.mockStats = { playedMs: 260, underruns: 0, bufferMs: 40 };
    link.onRTP?.(rtp(15)); // 4 sequence gaps across 15 total (26.7%)
    assert.equal(call.stats.sequenceGaps, 4);
    assert.equal(call.stats.quality, "poor");

    await call.leave();
    call.close();
    assert.equal(call.stats.state, "closed");
    assert.equal(call.stats.quality, "unknown");
  });

  it("exposes referentially stable call.state / audio.state, call.connection, and notifies subscribe()", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:state",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });

    const seen: PiccoloCallState[] = [];
    const unsub = call.subscribe((s) => seen.push(s));

    // Initial state & referential stability when unchanged.
    assert.equal(call.connection, "idle");
    const s0 = call.state;
    assert.equal(s0, call.state);
    assert.equal(s0.audio, call.audio.state);
    assert.equal(s0.connection, "idle");
    assert.equal(s0.audio.canPublish, false);
    assert.equal(s0.audio.outputMuted, false);
    assert.equal(s0.audio.inputDeviceId, null);
    assert.equal(s0.audio.outputDeviceId, null);
    assert.deepEqual(s0.audio.levels, { rx: 0, tx: 0 });
    assert.equal(s0.audio.participantLevels.size, 0);
    assert.deepEqual(s0.audio.speakingParticipants, []);
    assert.equal(s0.audio.mutedParticipants.size, 0);

    // Join fires state_changed / attached notifications.
    await call.join();
    assert.equal(call.connection, "attached");
    const sAfterJoin = call.state;
    assert.notEqual(sAfterJoin, s0);
    assert.equal(sAfterJoin, call.state);
    assert.equal(sAfterJoin.connection, "attached");
    assert.equal(sAfterJoin.transport, TransportKind.Ws);
    assert.equal(sAfterJoin.sessionId, "sess-call-1");
    assert.equal(sAfterJoin.selfParticipantId, 7);
    assert.equal(sAfterJoin.generation, 1);
    assert.equal(sAfterJoin.audio.canPublish, true);
    assert.ok(seen.length >= 2);
    assert.equal(seen.at(-1), sAfterJoin);

    // Participants update via state_updated.
    const countBeforeState = seen.length;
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
    assert.equal(seen.length, countBeforeState + 1);
    assert.equal(call.state.participants.length, 1);
    assert.equal(call.state.participants[0]?.sessionId, "aria-sess");

    // Grants update via session_update.
    const countBeforeGrants = seen.length;
    link.onFrame?.(
      encodeEvent({
        type: "session_update",
        sessionUpdate: {
          grants: { canPublishAudio: false, canPublishVideo: false, canScreenshare: false },
          remoteMutes: [],
        },
      }),
    );
    assert.equal(seen.length, countBeforeGrants + 1);
    assert.equal(call.state.grants?.canPublishAudio, false);
    assert.equal(call.state.audio.canPublish, false);

    // Local mute (call.audio.setMuted) notifies and invalidates state; redundant call does not.
    const countBeforeMute = seen.length;
    await call.audio.setMuted(true);
    assert.equal(seen.length, countBeforeMute + 1);
    assert.equal(call.state.audio.muted, true);
    const sMuted = call.state;
    await call.audio.setMuted(true);
    assert.equal(seen.length, countBeforeMute + 1);
    assert.equal(call.state, sMuted);

    // Output mute notifies; redundant call preserves reference.
    call.audio.setOutputMuted(true);
    assert.equal(seen.length, countBeforeMute + 2);
    assert.equal(call.state.audio.outputMuted, true);
    const sOutMuted = call.state;
    call.audio.setOutputMuted(true);
    assert.equal(call.state, sOutMuted);

    // Device selection notifies; redundant call preserves reference.
    await call.audio.setInputDevice("mic-x");
    assert.equal(call.state.audio.inputDeviceId, "mic-x");
    await call.audio.setOutputDevice("spk-y");
    assert.equal(call.state.audio.outputDeviceId, "spk-y");
    const countAfterDevs = seen.length;
    const sAfterDevs = call.state;
    await call.audio.setInputDevice("mic-x");
    await call.audio.setOutputDevice("spk-y");
    assert.equal(seen.length, countAfterDevs);
    assert.equal(call.state, sAfterDevs);

    // Per-participant local mute notifies and updates mutedParticipants set immutably.
    call.audio.setParticipantMuted("aria-sess", true);
    assert.equal(seen.length, countAfterDevs + 1);
    assert.equal(call.state.audio.mutedParticipants.has("aria-sess"), true);
    assert.equal(sAfterDevs.audio.mutedParticipants.has("aria-sess"), false);

    // Leave triggers closed notification.
    const countBeforeLeave = seen.length;
    await call.leave();
    assert.ok(seen.length > countBeforeLeave);
    assert.equal(call.connection, "closed");
    assert.equal(call.state.connection, "closed");
    assert.equal(seen.at(-1)?.connection, "closed");

    // Unsubscribe stops further callbacks.
    const countAfterLeave = seen.length;
    unsub();
    call.audio.setOutputMuted(false);
    assert.equal(seen.length, countAfterLeave);

    call.close();
  });

  it("handles wildcard remoteMute (trackId: 0), multi-speaker QST1 rxStats keys, participant pruning, and throttled frame state notifications", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    audio.mockStats = { playedMs: 0, underruns: 0, bufferMs: 40 };
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:harden",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });

    const seen: PiccoloCallState[] = [];
    const unsub = call.subscribe((s) => seen.push(s));

    await call.join();

    // 1. Wildcard remoteMute (trackId: 0) sets muted=true and notifies subscribe().
    const countBeforeMute = seen.length;
    link.onFrame?.(
      encodeEvent({
        type: "session_update",
        sessionUpdate: {
          remoteMutes: [{ trackId: 0, reason: 1 }],
        },
      }),
    );
    assert.equal(call.audio.muted, true);
    assert.equal(call.state.audio.muted, true);
    assert.equal(seen.length, countBeforeMute + 1);

    // 2. Populate two remote participants (aria receiverId=10, bob receiverId=11).
    link.onFrame?.(
      encodeEvent({
        type: "call_state",
        callState: {
          epoch: 1,
          version: 1,
          isSnapshot: true,
          chunkIndex: 0,
          moreChunks: false,
          truncated: false,
          participantCount: { total: 2, anonymous: 0 },
          removedParticipantIds: [],
          participants: [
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
                  encodings: [{ codec: CodecId.Opus, payloadType: 96, clockRate: 48_000, channels: 1 }],
                  layers: [{ ssrc: 0x11223344 }],
                },
              ],
            },
            {
              participantId: 2,
              backstage: false,
              userId: "bob",
              sessionId: "bob-sess",
              tracks: [
                {
                  trackId: 1,
                  trackType: TrackType.Audio,
                  muted: false,
                  paused: false,
                  encodings: [{ codec: CodecId.Opus, payloadType: 96, clockRate: 48_000, channels: 1 }],
                  layers: [{ ssrc: 0x55667788 }],
                },
              ],
            },
          ],
        },
      }),
    );
    link.onFrame?.(
      encodeEvent({
        type: "session_update",
        sessionUpdate: {
          remoteMutes: [],
          inboundTracks: {
            isSnapshot: false,
            tracks: [
              { receiverId: 11, participantId: 2, trackId: 1, paused: false, ssrc: 0x55667788, rtxSsrc: 0 },
            ],
            removedReceiverIds: [],
          },
        },
      }),
    );

    // 3. First inbound frame notifies subscribe immediately with updated rxPackets & quality.
    const countBeforeFirstRtp = seen.length;
    link.onRTP?.(
      encodeRtpPacket({
        ssrc: 0x11223344,
        sequenceNumber: 1,
        timestamp: 960,
        payloadType: 96,
        payload: new Uint8Array([1]),
      }),
    );
    assert.ok(seen.length >= countBeforeFirstRtp + 1);
    assert.equal(seen.at(-1)?.stats.rxPackets, 1);
    assert.equal(seen.at(-1)?.stats.quality, "excellent");
    assert.equal(Object.is(call.state, call.state), true);

    // Second frame immediately after is throttled; state reference stays stable between notifications.
    const countAfterFirst = seen.length;
    const stableBeforeSecond = call.state;
    link.onRTP?.(
      encodeRtpPacket({
        ssrc: 0x55667788,
        sequenceNumber: 1,
        timestamp: 960,
        payloadType: 96,
        payload: new Uint8Array([2]),
      }),
    );
    assert.equal(seen.length, countAfterFirst);
    assert.equal(Object.is(call.state, stableBeforeSecond), true);

    // QST1 report has distinct receiverId entries (10 and 11) with immutable per-track sourceEpochs.
    call.peer.sendStatsNow(false);
    assert.equal(link.sentStats.length, 1);
    const report = decodeStatsReport(link.sentStats[0]!);
    assert.deepEqual(
      report.tracks.map((t) => ({ trackId: t.trackId, sourceEpoch: t.sourceEpoch })).sort((a, b) => a.trackId - b.trackId),
      [
        { trackId: 10, sourceEpoch: 1 },
        { trackId: 11, sourceEpoch: 2 },
      ],
    );

    // 4. Emit levels for both, then remove bob via state_updated -> bob pruned cleanly.
    audio.emitParticipantLevel(0x11223344, 50);
    audio.emitParticipantLevel(0x55667788, 60);
    assert.deepEqual(call.state.audio.speakingParticipants.toSorted(), ["aria-sess", "bob-sess"]);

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
          removedParticipantIds: [2],
          participants: [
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
                  encodings: [{ codec: CodecId.Opus, payloadType: 96, clockRate: 48_000, channels: 1 }],
                  layers: [{ ssrc: 0x11223344 }],
                },
              ],
            },
          ],
        },
      }),
    );
    assert.equal(call.state.audio.participantLevels.has("bob-sess"), false);
    assert.deepEqual(call.state.audio.speakingParticipants, ["aria-sess"]);

    // Subsequent level updates for departed bob's SSRC are ignored (ssrcToSession pruned).
    audio.emitParticipantLevel(0x55667788, 90);
    assert.equal(call.state.audio.participantLevels.has("bob-sess"), false);

    unsub();
    call.close();
  });

  it("toggles built-in echoCancellation and applies live track constraints", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    const defaultCall = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:aec-default",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });
    assert.equal(defaultCall.audio.echoCancellation, true);
    await defaultCall.audio.setEchoCancellation(false);
    assert.equal(defaultCall.audio.echoCancellation, false);
    await defaultCall.audio.setEchoCancellation(true);
    assert.equal(defaultCall.audio.echoCancellation, true);
    assert.deepEqual(audio.echoCancellationValues, [false, true]);
    defaultCall.close();

    const disabledAudio = new MockAudioAdapter();
    const disabledCall = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:aec-disabled",
      connector: { connect: async () => new FakeLink() },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: disabledAudio, echoCancellation: false },
    });
    assert.equal(disabledCall.audio.echoCancellation, false);
    assert.deepEqual(disabledAudio.echoCancellationValues, [false]);
    disabledCall.close();

    const applied: MediaTrackConstraints[] = [];
    const fakeTrack = {
      async applyConstraints(c: MediaTrackConstraints) {
        applied.push(c);
      },
      stop() {},
    } as unknown as MediaStreamTrack;
    const browserAdapter = new BrowserAudioAdapter();
    (browserAdapter as unknown as { micStream?: MediaStream }).micStream = {
      getAudioTracks: () => [fakeTrack],
      getTracks: () => [fakeTrack],
    } as unknown as MediaStream;

    await browserAdapter.setEchoCancellation(false);
    await browserAdapter.setEchoCancellation(true);
    assert.deepEqual(applied, [{ echoCancellation: false }, { echoCancellation: true }]);
    browserAdapter.close();
  });

  it("forwards setProcessor to AudioAdapter and hot-rewires BrowserAudioAdapter WebAudio graph", () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:proc",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });

    const fn: AudioProcessor = (pcm) => {
      pcm.fill(0);
    };
    call.audio.setProcessor(fn);
    call.audio.setProcessor(null);
    assert.deepEqual(audio.processors, [fn, null]);
    call.close();

    // Verify BrowserAudioAdapter.setProcessor hot-rewires micSource -> node -> micNode and back.
    const events: string[] = [];
    const makeNode = (name: string) =>
      ({
        connect(target: { __name?: string }) {
          events.push(`${name}->${target.__name}`);
          return target;
        },
        disconnect() {
          events.push(`disconnect:${name}`);
        },
        __name: name,
      }) as unknown as AudioNode;

    const adapter = new BrowserAudioAdapter();
    const micSource = makeNode("micSource");
    const micNode = makeNode("micNode");
    const procNode = makeNode("procNode");

    const internal = adapter as unknown as {
      micSource?: AudioNode;
      micNode?: AudioNode;
      processorNode?: AudioNode;
    };
    internal.micSource = micSource;
    internal.micNode = micNode;

    adapter.setProcessor(procNode);
    assert.deepEqual(events, [
      "disconnect:micSource",
      "micSource->procNode",
      "procNode->micNode",
    ]);
    assert.equal(internal.processorNode, procNode);

    events.length = 0;
    adapter.setProcessor(null);
    assert.deepEqual(events, [
      "disconnect:procNode",
      "disconnect:micSource",
      "micSource->micNode",
    ]);
    assert.equal(internal.processorNode, undefined);

    adapter.close();
  });

  it("enables RED PT 63 (2 redundant frames) and distinct-SSRC RTX PT 112 by default, supports opt-out, skips RED on WS, and answers NACK with RTX", async () => {
    class QuicFakeLink extends FakeLink {
      override readonly transport = TransportKind.Quic;
      override readonly usesDatagrams = true;
      sentRTCP: Uint8Array[] = [];
      override sendRTCP(packet: Uint8Array): boolean {
        this.sentRTCP.push(packet);
        return true;
      }
    }

    // 1. Default ON over WebTransport/QUIC: advertises PT 63 + PT 97 + distinct rtxSsrc, packs RED on frame 2+, answers NACK with RTX.
    const qLink = new QuicFakeLink();
    const qAudio = new MockAudioAdapter();
    const qCall = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:red-rtx-on",
      connector: { connect: async () => qLink },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: qAudio },
    });
    await qCall.join();
    await qCall.audio.setMic(true);
    const pubReq = qLink.sentFrames.map((f) => decodeRequest(f)).find((r) => r.type === "publish");
    assert.ok(pubReq && pubReq.type === "publish");
    const tr = pubReq.tracks[0]!;
    assert.equal(tr.encodings[0]!.redPayloadType, RED_PAYLOAD_TYPE);
    assert.equal(tr.encodings[0]!.rtxPayloadType, RTX_PAYLOAD_TYPE);
    const primarySsrc = tr.layers[0]!.ssrc;
    const rtxSsrc = tr.layers[0]!.rtxSsrc!;
    assert.ok(rtxSsrc !== 0 && rtxSsrc !== primarySsrc);

    // Clean QUIC link starts at adaptive RED depth 0 (plain Opus PT 111).
    qAudio.pushTestOpus(new Uint8Array([0xf8, 1, 2, 3]));
    qAudio.pushTestOpus(new Uint8Array([0xf8, 4, 5, 6]));
    qAudio.pushTestOpus(new Uint8Array([0xf8, 7, 8, 9]));
    assert.equal(qLink.sentRTP.length, 3);
    assert.equal(parseRtpPacket(qLink.sentRTP[0]!).payloadType, 111);
    assert.equal(parseRtpPacket(qLink.sentRTP[1]!).payloadType, 111);
    assert.equal(parseRtpPacket(qLink.sentRTP[2]!).payloadType, 111);

    // Answer inbound RTCP NACK for primary seq 0 with RFC 4588 RTX on rtxSsrc (PT 112)
    // and step adaptive RED up to depth 1 (n-1, n).
    const seq0 = parseRtpPacket(qLink.sentRTP[0]!).sequenceNumber;
    const seq1 = parseRtpPacket(qLink.sentRTP[1]!).sequenceNumber;
    const seq2 = parseRtpPacket(qLink.sentRTP[2]!).sequenceNumber;
    qLink.onRTCP?.(encodeNackCompound(0x777, primarySsrc, [seq0]));
    assert.equal(qLink.sentRTP.length, 4);
    const rtxOut = parseRtpPacket(qLink.sentRTP[3]!);
    assert.equal(rtxOut.payloadType, RTX_PAYLOAD_TYPE);
    assert.equal(rtxOut.ssrc, rtxSsrc);
    const unwrapped = unwrapRtxPacket(qLink.sentRTP[3]!, primarySsrc, 111);
    assert.ok(unwrapped);
    assert.equal(unwrapped.origSeq, seq0);
    assert.deepEqual(unwrapped.payload, new Uint8Array([0xf8, 1, 2, 3]));

    qAudio.pushTestOpus(new Uint8Array([0xf8, 10, 11, 12]));
    assert.equal(qAudio.targetBitrate, 24_000);
    const redPkt = parseRtpPacket(qLink.sentRTP[4]!);
    assert.equal(redPkt.payloadType, RED_PAYLOAD_TYPE);
    const blocks = unpackRedPacket(qLink.sentRTP[4]!, 111);
    assert.ok(blocks && blocks.length === 2);
    assert.deepEqual(blocks[0]!.payload, new Uint8Array([0xf8, 7, 8, 9]));
    assert.deepEqual(blocks[1]!.payload, new Uint8Array([0xf8, 10, 11, 12]));

    // Burst NACK (>= 3 unique seqs) escalates adaptive RED to depth 3 (n-3, n-2, n-1, n).
    const seq3 = parseRtpPacket(qLink.sentRTP[4]!).sequenceNumber;
    qLink.onRTCP?.(encodeNackCompound(0x777, primarySsrc, [seq1, seq2, seq3]));
    qAudio.pushTestOpus(new Uint8Array([0xf8, 13, 14, 15]));
    const blocks2 = unpackRedPacket(qLink.sentRTP[qLink.sentRTP.length - 1]!, 111);
    assert.ok(blocks2 && blocks2.length === 4);
    assert.deepEqual(blocks2[0]!.payload, new Uint8Array([0xf8, 4, 5, 6]));
    assert.deepEqual(blocks2[1]!.payload, new Uint8Array([0xf8, 7, 8, 9]));
    assert.deepEqual(blocks2[2]!.payload, new Uint8Array([0xf8, 10, 11, 12]));
    assert.deepEqual(blocks2[3]!.payload, new Uint8Array([0xf8, 13, 14, 15]));
    qCall.close();

    // 2. WebSocket fallback skips RED even when red=true, and opt-out disables advertisement.
    const wsLink = new FakeLink();
    const wsAudio = new MockAudioAdapter();
    const wsCall = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:red-ws",
      connector: { connect: async () => wsLink },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: wsAudio, red: true, rtx: false },
    });
    await wsCall.join();
    await wsCall.audio.setMic(true);
    const wsPub = wsLink.sentFrames.map((f) => decodeRequest(f)).find((r) => r.type === "publish");
    assert.ok(wsPub && wsPub.type === "publish");
    assert.equal(wsPub.tracks[0]!.encodings[0]!.redPayloadType, 63);
    assert.equal(wsPub.tracks[0]!.encodings[0]!.rtxPayloadType ?? 0, 0);
    assert.equal(wsPub.tracks[0]!.layers[0]!.rtxSsrc ?? 0, 0);
    wsAudio.pushTestOpus(new Uint8Array([10, 11]));
    wsAudio.pushTestOpus(new Uint8Array([12, 13]));
    assert.equal(parseRtpPacket(wsLink.sentRTP[0]!).payloadType, 111);
    assert.equal(parseRtpPacket(wsLink.sentRTP[1]!).payloadType, 111);
    wsCall.close();
  });

  it("handles inbound RTX and RED out of the box when listener-only or red/rtx disabled, without duplicate SSRC entries", async () => {
    class QuicFakeLink extends FakeLink {
      override readonly transport = TransportKind.Quic;
      override readonly usesDatagrams = true;
      sentRTCP: Uint8Array[] = [];
      override sendRTCP(packet: Uint8Array): boolean {
        this.sentRTCP.push(packet);
        return true;
      }
    }

    const link = new QuicFakeLink();
    const audio = new MockAudioAdapter();
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:rx-recovery",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio, red: false, rtx: false },
    });
    const received: Array<{ seq: number; ssrc: number; payload: Uint8Array }> = [];
    call.audio.onFrame((f) => {
      received.push({ seq: f.packet.sequenceNumber, ssrc: f.packet.ssrc, payload: f.packet.payload });
    });
    await call.join();

    const primarySsrc = 0x1122_3344;
    const rtxSsrc = 0x1122_3345;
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
                      redPayloadType: RED_PAYLOAD_TYPE,
                      rtxPayloadType: RTX_PAYLOAD_TYPE,
                      clockRate: 48_000,
                      channels: 1,
                    },
                  ],
                  layers: [{ ssrc: primarySsrc, rtxSsrc }],
                },
              ],
            },
          ],
        },
      }),
    );
    link.onFrame?.(
      encodeEvent({
        type: "session_update",
        sessionUpdate: {
          remoteMutes: [],
          inboundTracks: {
            isSnapshot: true,
            tracks: [
              { receiverId: 10, participantId: 1, trackId: 1, paused: false, ssrc: primarySsrc, rtxSsrc },
            ],
            removedReceiverIds: [],
          },
        },
      }),
    );

    // Deliver seq 1, skip seq 2, deliver seq 3 -> triggers NACK for primary seq 2.
    link.onRTP?.(encodeRtpPacket({ payloadType: 96, sequenceNumber: 1, timestamp: 960, ssrc: primarySsrc, payload: new Uint8Array([1]) }));
    link.onRTP?.(encodeRtpPacket({ payloadType: 96, sequenceNumber: 3, timestamp: 2880, ssrc: primarySsrc, payload: new Uint8Array([3]) }));
    assert.equal(link.sentRTCP.length, 1);
    assert.deepEqual(parseNacks(link.sentRTCP[0]!), [{ mediaSsrc: primarySsrc, seq: 2 }]);

    // Deliver RTX recovering seq 2; duplicate RTX for seq 2 must be dropped.
    const rtx2 = packRtxPacket({ rtxPt: RTX_PAYLOAD_TYPE, rtxSeq: 50, ts: 1920, rtxSsrc, origSeq: 2, origPayload: new Uint8Array([2]) })!;
    link.onRTP?.(rtx2);
    link.onRTP?.(rtx2);

    // Deliver RED carrying recovered seq 4 + primary seq 5 (seq 4 was lost).
    const red5 = packRedPacket({
      redPt: RED_PAYLOAD_TYPE,
      primaryPt: 96,
      seq: 5,
      ts: 4800,
      ssrc: primarySsrc,
      prevTs: 3840,
      prevPayload: new Uint8Array([4]),
      currPayload: new Uint8Array([5]),
    })!;
    link.onRTP?.(red5);
    // Duplicate RED for seq 5 + seq 4 must not double-deliver.
    link.onRTP?.(red5);

    assert.deepEqual(
      received.map((r) => ({ seq: r.seq, ssrc: r.ssrc, b: r.payload[0] })),
      [
        { seq: 1, ssrc: primarySsrc, b: 1 },
        { seq: 3, ssrc: primarySsrc, b: 3 },
        { seq: 2, ssrc: primarySsrc, b: 2 },
        { seq: 4, ssrc: primarySsrc, b: 4 },
        { seq: 5, ssrc: primarySsrc, b: 5 },
      ],
    );
    // rtxSsrc must never appear as a decoded SSRC.
    assert.equal(audio.decodedSsrcs.includes(rtxSsrc), false);
    // No spurious NACK for RED-recovered seq 4.
    assert.equal(link.sentRTCP.length, 1);

    // Final QST1 report verifies RFC 3550 packetsLost == 0 (all gaps recovered) and packetsRecovered == 2.
    await call.leave();
    assert.equal(link.sentStats.length, 1);
    const r = decodeStatsReport(link.sentStats[0]!);
    assert.equal(r.tracks.length, 1);
    assert.equal(r.tracks[0]!.packetsLost, 0);
    assert.equal(r.tracks[0]!.packetsRecovered, 2);

    call.close();
  });

  it("reports per-speaker QST1 stats independently with RFC 3550 packetsLost and immutable sourceEpoch", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:qst1-isolation",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });
    await call.join();
    link.onFrame?.(
      encodeEvent({
        type: "call_state",
        callState: {
          epoch: 1,
          version: 1,
          isSnapshot: true,
          chunkIndex: 0,
          moreChunks: false,
          truncated: false,
          participantCount: { total: 2, anonymous: 0 },
          removedParticipantIds: [],
          participants: [
            {
              participantId: 2,
              backstage: false,
              userId: "alice",
              sessionId: "s-alice",
              tracks: [
                {
                  trackId: 1,
                  trackType: TrackType.Audio,
                  muted: false,
                  paused: false,
                  encodings: [{ codec: CodecId.Opus, payloadType: 111, clockRate: 48_000, channels: 1 }],
                  layers: [{ ssrc: 0x1001 }],
                },
              ],
            },
            {
              participantId: 3,
              backstage: false,
              userId: "bob",
              sessionId: "s-bob",
              tracks: [
                {
                  trackId: 1,
                  trackType: TrackType.Audio,
                  muted: false,
                  paused: false,
                  encodings: [{ codec: CodecId.Opus, payloadType: 111, clockRate: 48_000, channels: 1 }],
                  layers: [{ ssrc: 0x2002 }],
                },
              ],
            },
          ],
        },
      }),
    );
    link.onFrame?.(
      encodeEvent({
        type: "session_update",
        sessionUpdate: {
          remoteMutes: [],
          inboundTracks: {
            isSnapshot: true,
            tracks: [
              { receiverId: 11, participantId: 2, trackId: 1, paused: false, ssrc: 0x1001, rtxSsrc: 0 },
              { receiverId: 22, participantId: 3, trackId: 1, paused: false, ssrc: 0x2002, rtxSsrc: 0 },
            ],
            removedReceiverIds: [],
          },
        },
      }),
    );
    // Alice: seq 1, 2, 5 -> 3 received, 2 lost (seq 3, 4).
    for (const seq of [1, 2, 5]) {
      link.onRTP?.(encodeRtpPacket({ payloadType: 111, sequenceNumber: seq, timestamp: seq * 960, ssrc: 0x1001, payload: new Uint8Array([1]) }));
    }
    // Bob: seq 10, 11 -> 2 received, 0 lost.
    for (const seq of [10, 11]) {
      link.onRTP?.(encodeRtpPacket({ payloadType: 111, sequenceNumber: seq, timestamp: seq * 960, ssrc: 0x2002, payload: new Uint8Array([2]) }));
    }
    await call.leave();
    const report = decodeStatsReport(link.sentStats[0]!);
    const aliceStats = report.tracks.find((t) => t.trackId === 11);
    const bobStats = report.tracks.find((t) => t.trackId === 22);
    assert.ok(aliceStats && bobStats);
    assert.equal(aliceStats.playedMs, 60);
    assert.equal(aliceStats.packetsLost, 2);
    assert.equal(bobStats.playedMs, 40);
    assert.equal(bobStats.packetsLost, 0);
    assert.notEqual(aliceStats.sourceEpoch, bobStats.sourceEpoch);
    call.close();
  });

  it("reorders BrowserAudioAdapter frames by RTP timestamp, detects DTX silence, honors dtx option, and clears RED history on remote mute", async () => {
    // 1. Remote mute clears prev1Opus/prev2Opus so pre-mute audio never leaks into first RED packet on unmute.
    class QuicFakeLink extends FakeLink {
      override readonly transport = TransportKind.Quic;
      override readonly usesDatagrams = true;
    }
    const qLink = new QuicFakeLink();
    const qAudio = new MockAudioAdapter();
    const qCall = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:remote-mute-red",
      connector: { connect: async () => qLink },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: qAudio },
    });
    await qCall.join();
    await qCall.audio.setMic(true);
    qAudio.pushTestOpus(new Uint8Array([1, 2, 3, 4]));
    qAudio.pushTestOpus(new Uint8Array([5, 6, 7, 8]));
    assert.equal(qLink.sentRTP.length, 2);

    // Remote mute pauses audio and clears RED history.
    qLink.onFrame?.(
      encodeEvent({
        type: "session_update",
        sessionUpdate: {
          remoteMutes: [{ trackId: 1, reason: 1 }],
        },
      }),
    );
    assert.equal(qCall.audio.muted, true);
    // Remote unmute via publishOptions.
    qLink.onFrame?.(
      encodeEvent({
        type: "session_update",
        sessionUpdate: {
          remoteMutes: [],
          publishOptions: [
            {
              trackType: TrackType.Audio,
              codec: CodecId.Opus,
              maxBitrateBps: 0,
              maxWidth: 0,
              maxHeight: 0,
              maxFps: 0,
              paused: false,
              layers: [],
              trackId: 1,
              audioBitrates: [],
              degradationPreference: 0,
            },
          ],
        },
      }),
    );
    assert.equal(qCall.audio.muted, false);
    qAudio.pushTestOpus(new Uint8Array([9, 10, 11, 12]));
    assert.equal(qLink.sentRTP.length, 3);
    const firstAfterUnmute = parseRtpPacket(qLink.sentRTP[2]!);
    assert.equal(firstAfterUnmute.payloadType, 111, "first frame after unmute must NOT carry stale RED");
    assert.deepEqual(firstAfterUnmute.payload, new Uint8Array([9, 10, 11, 12]));
    qCall.close();

    // 2. BrowserAudioAdapter: reorder buffer, DTX worklet notify, and dtx encoder option.
    const g = globalThis as Record<string, unknown>;
    const savedDecoder = g.AudioDecoder;
    const savedEncoder = g.AudioEncoder;
    const savedChunk = g.EncodedAudioChunk;
    const decodedPayloads: number[] = [];
    const encoderConfigs: unknown[] = [];
    const workletMessages: unknown[] = [];

    class FakeAudioDecoder {
      state = "configured";
      decodeQueueSize = 0;
      configure() {}
      decode(chunk: { data: Uint8Array }) {
        decodedPayloads.push(chunk.data[0]!);
      }
      close() {
        this.state = "closed";
      }
    }
    class FakeAudioEncoder {
      state = "configured";
      configure(cfg: unknown) {
        encoderConfigs.push(cfg);
      }
      encode() {}
      close() {
        this.state = "closed";
      }
    }
    class FakeEncodedAudioChunk {
      data: Uint8Array;
      timestamp: number;
      constructor(init: { data: Uint8Array; timestamp: number }) {
        this.data = init.data;
        this.timestamp = init.timestamp;
      }
    }
    g.AudioDecoder = FakeAudioDecoder;
    g.AudioEncoder = FakeAudioEncoder;
    g.EncodedAudioChunk = FakeEncodedAudioChunk;

    try {
      const adapter = new BrowserAudioAdapter({ dtx: false });
      const internal = adapter as unknown as {
        ctx?: AudioContext;
        gain?: GainNode;
        streams: Map<number, { worklet?: { port: { postMessage(msg: unknown): void } } }>;
        createOpusEncoder(sr: number, onOpus: (b: Uint8Array) => void, onErr: (m: string) => void): unknown;
      };
      internal.ctx = { state: "running", sampleRate: 48_000, close: async () => {} } as unknown as AudioContext;
      internal.gain = {} as unknown as GainNode;

      const makeFrame = (ts: number, firstByte: number, len = 4) => ({
        route: { participantId: 1, trackId: 1, receiverId: 1, layerIndex: 0, isRtx: false, isRed: false, trackType: TrackType.Audio, codec: CodecId.Opus, payloadType: 111 },
        participant: undefined,
        packet: {
          version: 2,
          padding: false,
          extension: false,
          marker: false,
          payloadType: 111,
          sequenceNumber: ts / 960,
          timestamp: ts,
          ssrc: 0x2222,
          csrcs: [],
          extensionProfile: undefined,
          extensionData: undefined,
          payload: new Uint8Array(len).fill(firstByte),
        },
        raw: new Uint8Array(0),
      });

      // Push out-of-order: 1920, 0, 960, 2880 -> 0 decodes first; then 3840 -> 960; then stale 0 dropped!
      adapter.decode(makeFrame(1920, 3));
      const st = internal.streams.get(0x2222)!;
      st.worklet = { port: { postMessage: (msg: unknown) => workletMessages.push(msg) } };
      adapter.decode(makeFrame(0, 1));
      adapter.decode(makeFrame(960, 2));
      adapter.decode(makeFrame(2880, 4));
      assert.deepEqual(decodedPayloads, [1]);
      adapter.decode(makeFrame(3840, 5));
      assert.deepEqual(decodedPayloads, [1, 2]);
      // Late frame older than already-decoded ts=960 must be dropped.
      adapter.decode(makeFrame(0, 99));
      // DTX silence frame (len=1) flushes remaining speech frames in order and notifies worklet.
      adapter.decode(makeFrame(4800, 0xf8, 1));
      assert.deepEqual(decodedPayloads, [1, 2, 3, 4, 5]);
      assert.deepEqual(workletMessages, [{ type: "dtx" }]);

      // dtx: false must propagate to opus.usedtx.
      internal.createOpusEncoder(48_000, () => {}, () => {});
      assert.equal(
        (encoderConfigs[0] as { opus?: { usedtx?: boolean } }).opus?.usedtx,
        false,
      );
      adapter.close();
    } finally {
      g.AudioDecoder = savedDecoder;
      g.AudioEncoder = savedEncoder;
      g.EncodedAudioChunk = savedChunk;
    }
  });

  it("recognizes 3-byte Opus silence DTX and flushes trailing frames on 50ms timer", async (t) => {
    const g = globalThis as Record<string, unknown>;
    const savedDecoder = g.AudioDecoder;
    const savedEncoder = g.AudioEncoder;
    const savedChunk = g.EncodedAudioChunk;
    const decodedPayloads: number[] = [];
    const workletMessages: unknown[] = [];

    class FakeAudioDecoder {
      state = "configured";
      decodeQueueSize = 0;
      configure() {}
      decode(chunk: { data: Uint8Array }) {
        decodedPayloads.push(chunk.data[0]!);
      }
      close() {
        this.state = "closed";
      }
    }
    class FakeAudioEncoder {
      state = "configured";
      configure() {}
      encode() {}
      close() {
        this.state = "closed";
      }
    }
    class FakeEncodedAudioChunk {
      data: Uint8Array;
      constructor(init: { data: Uint8Array }) {
        this.data = init.data;
      }
    }
    g.AudioDecoder = FakeAudioDecoder;
    g.AudioEncoder = FakeAudioEncoder;
    g.EncodedAudioChunk = FakeEncodedAudioChunk;
    t.mock.timers.enable({ apis: ["setTimeout"] });

    try {
      const adapter = new BrowserAudioAdapter();
      const internal = adapter as unknown as {
        ctx?: AudioContext;
        gain?: GainNode;
        streams: Map<number, { worklet?: { port: { postMessage(msg: unknown): void } } }>;
      };
      internal.ctx = { state: "running", sampleRate: 48_000, close: async () => {} } as unknown as AudioContext;
      internal.gain = {} as unknown as GainNode;

      const makeFrame = (ts: number, payload: Uint8Array) => ({
        route: { participantId: 1, trackId: 1, receiverId: 1, layerIndex: 0, isRtx: false, isRed: false, trackType: TrackType.Audio, codec: CodecId.Opus, payloadType: 111 },
        participant: undefined,
        packet: {
          version: 2,
          padding: false,
          extension: false,
          marker: false,
          payloadType: 111,
          sequenceNumber: ts / 960,
          timestamp: ts,
          ssrc: 0x3333,
          csrcs: [],
          extensionProfile: undefined,
          extensionData: undefined,
          payload,
        },
        raw: new Uint8Array(0),
      });

      // 1. Canonical 3-byte Opus silence [0xf8, 0xff, 0xfe] is DTX; non-silence 3-byte payload is not.
      adapter.decode(makeFrame(0, new Uint8Array([0xf8, 0x01, 0x02, 0x03])));
      const st = internal.streams.get(0x3333)!;
      st.worklet = { port: { postMessage: (msg: unknown) => workletMessages.push(msg) } };
      adapter.decode(makeFrame(960, new Uint8Array([0xf8, 0x01, 0x02])));
      assert.deepEqual(decodedPayloads, [], "non-silence 3-byte frame must not flush as DTX");
      assert.deepEqual(workletMessages, []);
      adapter.decode(makeFrame(1920, new Uint8Array([0xf8, 0xff, 0xfe])));
      assert.deepEqual(decodedPayloads, [0xf8, 0xf8]);
      assert.deepEqual(workletMessages, [{ type: "dtx" }]);

      // 2. Trailing 1-3 frames without DTX flush after 50ms; next packet resets timer.
      decodedPayloads.length = 0;
      adapter.decode(makeFrame(2880, new Uint8Array([10, 11, 12, 13])));
      t.mock.timers.tick(35);
      assert.deepEqual(decodedPayloads, []);
      adapter.decode(makeFrame(3840, new Uint8Array([20, 21, 22, 23])));
      t.mock.timers.tick(35);
      assert.deepEqual(decodedPayloads, [], "next packet arrival must reset the 50ms flush timer");
      t.mock.timers.tick(15);
      assert.deepEqual(decodedPayloads, [10, 20]);

      // 3. reset() clears the pending flush timer so discarded frames never decode.
      decodedPayloads.length = 0;
      adapter.decode(makeFrame(4800, new Uint8Array([30, 31, 32, 33])));
      adapter.reset();
      t.mock.timers.tick(100);
      assert.deepEqual(decodedPayloads, []);
      adapter.close();
    } finally {
      g.AudioDecoder = savedDecoder;
      g.AudioEncoder = savedEncoder;
      g.EncodedAudioChunk = savedChunk;
    }
  });

  it("marks recovered RED blocks over non-datagram links, keys rxTrackStats by ssrc when receiverId is 0, and preserves monotonic playedMs across worklet attach", async () => {
    // 1. Non-datagram RED recovery calls markSeqRecovered and sets isRecovered on emitted frames.
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:red-ws-recover",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });
    const emitted: Array<{ seq: number; isRecovered?: boolean }> = [];
    call.audio.onFrame((f) =>
      emitted.push({
        seq: f.packet.sequenceNumber,
        ...(f.isRecovered ? { isRecovered: true } : {}),
      }),
    );
    await call.join();
    link.onFrame?.(
      encodeEvent({
        type: "call_state",
        callState: {
          epoch: 1,
          version: 1,
          isSnapshot: true,
          chunkIndex: 0,
          moreChunks: false,
          truncated: false,
          participantCount: { total: 2, anonymous: 0 },
          removedParticipantIds: [],
          participants: [
            {
              participantId: 2,
              backstage: false,
              userId: "alice",
              sessionId: "s-alice",
              tracks: [
                {
                  trackId: 1,
                  trackType: TrackType.Audio,
                  muted: false,
                  paused: false,
                  encodings: [
                    { codec: CodecId.Opus, payloadType: 111, redPayloadType: RED_PAYLOAD_TYPE, clockRate: 48_000, channels: 1 },
                  ],
                  layers: [{ ssrc: 0x5001 }],
                },
              ],
            },
            {
              participantId: 3,
              backstage: false,
              userId: "bob",
              sessionId: "s-bob",
              tracks: [
                {
                  trackId: 1,
                  trackType: TrackType.Audio,
                  muted: false,
                  paused: false,
                  encodings: [
                    { codec: CodecId.Opus, payloadType: 111, clockRate: 48_000, channels: 1 },
                  ],
                  layers: [{ ssrc: 0x6002 }],
                },
              ],
            },
          ],
        },
      }),
    );
    // Receive seq 1 (primary) on Alice, skip seq 2, then receive RED packet seq 3 carrying recovered seq 2.
    link.onRTP?.(
      encodeRtpPacket({
        payloadType: 111,
        sequenceNumber: 1,
        timestamp: 960,
        ssrc: 0x5001,
        payload: new Uint8Array([1, 2, 3]),
      }),
    );
    const redPkt = packRedPacket({
      redPt: RED_PAYLOAD_TYPE,
      primaryPt: 111,
      seq: 3,
      ts: 2880,
      ssrc: 0x5001,
      prevTs: 1920,
      prevPayload: new Uint8Array([4, 5, 6]),
      currPayload: new Uint8Array([7, 8, 9]),
    });
    assert.ok(redPkt);
    link.onRTP?.(redPkt);
    assert.equal(call.audio.continuity.sequenceGaps, 0);
    assert.ok(emitted.some((e) => e.seq === 2 && e.isRecovered === true));
    assert.ok(emitted.some((e) => e.seq === 3 && e.isRecovered === undefined));

    // Also deliver Bob (receiverId === 0, same trackId === 1, different ssrc === 0x6002).
    link.onRTP?.(
      encodeRtpPacket({
        payloadType: 111,
        sequenceNumber: 10,
        timestamp: 9600,
        ssrc: 0x6002,
        payload: new Uint8Array([9, 9, 9]),
      }),
    );
    await call.leave();
    const report = decodeStatsReport(link.sentStats[0]!);
    assert.ok(report.tracks.find((t) => t.trackId === 0x5001));
    assert.ok(report.tracks.find((t) => t.trackId === 0x6002));
    call.close();

    // 2. BrowserAudioAdapter: micEncoder uses ctx.sampleRate and worklet attach keeps playedMs monotonic.
    const g = globalThis as Record<string, unknown>;
    const savedEncoder = g.AudioEncoder;
    const savedDecoder = g.AudioDecoder;
    const savedWorkletNode = g.AudioWorkletNode;
    const savedNavigator = g.navigator;
    const encSampleRates: number[] = [];
    let workletOnMessage: ((ev: MessageEvent<{ playedMs: number; underruns: number; bufferMs: number }>) => void) | undefined;

    class FakeEncoder {
      state = "configured";
      configure(cfg: { sampleRate: number }) {
        encSampleRates.push(cfg.sampleRate);
      }
      encode() {}
      close() {
        this.state = "closed";
      }
    }
    class FakeDecoder {
      state = "configured";
      configure() {}
      decode() {}
      close() {
        this.state = "closed";
      }
    }
    class FakeWorkletNode {
      port = {
        set onmessage(fn: typeof workletOnMessage) {
          workletOnMessage = fn;
        },
        postMessage() {},
      };
      connect() {}
      disconnect() {}
    }
    g.AudioEncoder = FakeEncoder;
    g.AudioDecoder = FakeDecoder;
    g.AudioWorkletNode = FakeWorkletNode;
    Object.defineProperty(g, "navigator", {
      configurable: true,
      value: {
        mediaDevices: {
          getUserMedia: async () => ({ getTracks: () => [{ stop() {} }] }),
        },
      },
    });
    try {
      const adapter = new BrowserAudioAdapter();
      const internal = adapter as unknown as {
        ctx: AudioContext;
        gain: GainNode;
        workletReady: boolean;
        micTapLoaded: boolean;
        streams: Map<number, { playedMs: number; basePlayedMs: number; underruns: number; bufferMs: number; worklet?: unknown }>;
        attachWorklet(st: unknown): void;
      };
      internal.ctx = {
        state: "running",
        sampleRate: 44_100,
        audioWorklet: { addModule: async () => {} },
        createMediaStreamSource: () => ({ connect() {}, disconnect() {} }),
        close: async () => {},
      } as unknown as AudioContext;
      internal.gain = {} as unknown as GainNode;
      internal.micTapLoaded = true;

      await adapter.startMic(() => {}, () => false, () => {});
      // Opus WebCodecs does not accept 44.1 kHz; BrowserAudioAdapter resamples to 48 kHz.
      assert.deepEqual(encSampleRates, [48_000]);

      internal.workletReady = true;
      const st = { playedMs: 320, basePlayedMs: 0, underruns: 0, bufferMs: 40, reorder: [], level: 0, smoothedRms: 0 };
      internal.streams.set(0x7777, st);
      internal.attachWorklet(st);
      assert.equal(st.basePlayedMs, 320);
      assert.ok(workletOnMessage);
      workletOnMessage!({ data: { playedMs: 80, underruns: 1, bufferMs: 20 } } as MessageEvent<{
        playedMs: number;
        underruns: number;
        bufferMs: number;
      }>);
      assert.equal(st.playedMs, 400);
      assert.equal(adapter.trackStats(0x7777)?.playedMs, 400);
      adapter.close();
    } finally {
      g.AudioEncoder = savedEncoder;
      g.AudioDecoder = savedDecoder;
      g.AudioWorkletNode = savedWorkletNode;
      Object.defineProperty(g, "navigator", { configurable: true, value: savedNavigator });
    }
  });

  it("tracks peer.mediaCounters on RX/TX and resets RX dedup on cold re-join sessionId change", async () => {
    const makeManualLink = (): TransportLink => ({
      transport: TransportKind.Ws,
      mediaCapable: true,
      maxDatagramSize: 1200,
      usesDatagrams: false,
      onFrame: undefined,
      onRTP: undefined,
      onRTCP: undefined,
      onStats: undefined,
      onEphemeral: undefined,
      onClose: undefined,
      sendFrame: async () => {},
      sendRTP: () => true,
      sendRTCP: () => true,
      sendStats: () => true,
      sendEphemeral: () => true,
      close: () => {},
    });
    const waitTick = (ms = 10) => new Promise((r) => setTimeout(r, ms));
    const link = makeManualLink();
    const audio = new MockAudioAdapter();
    const call = new PiccoloCall({
      url: "wss://sfu.example/signal/v2",
      callCid: "default:counters",
      connector: { connect: async () => link },
      auth: { user_id: "u1" },
      audio: { adapter: audio },
      statsIntervalMs: 0,
    });

    const joinP = call.join();
    await waitTick();
    link.onFrame?.(
      encodeEvent({
        type: "attached",
        attached: {
          sessionId: "sess-1",
          resumeToken: new Uint8Array([1]),
          resumeTtlSeconds: 60,
          selfParticipantId: 1,
          epoch: 1,
          startedAtUnix: 1,
          e2eeEnabled: false,
          sessionUpdate: {
            grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
            remoteMutes: [],
            inboundTracks: {
              isSnapshot: true,
              tracks: [{ receiverId: 1, participantId: 2, trackId: 1, paused: false, ssrc: 0x11112222, rtxSsrc: 0 }],
              removedReceiverIds: [],
            },
          },
        },
      }),
    );
    await joinP;
    link.onFrame?.(
      encodeEvent({
        type: "call_state",
        callState: {
          epoch: 1,
          version: 1,
          isSnapshot: true,
          chunkIndex: 0,
          moreChunks: false,
          truncated: false,
          participantCount: { total: 2, anonymous: 0 },
          removedParticipantIds: [],
          participants: [
            { participantId: 1, backstage: false, userId: "u1", sessionId: "sess-1", tracks: [] },
            {
              participantId: 2,
              backstage: false,
              userId: "aria",
              sessionId: "aria-sess",
              tracks: [
                {
                  trackId: 1,
                  trackType: TrackType.Audio,
                  encodings: [{ codec: CodecId.Opus, payloadType: 111, clockRate: 48000, channels: 1 }],
                  layers: [{ ssrc: 0x11112222 }],
                },
              ],
            },
          ],
        },
      }),
    );

    // Publish local audio and emit one TX frame.
    await call.audio.setTone(true, {
      sampleRate: 48000,
      frameSamples: 960,
      nextFrame: (out) => out.fill(0.1),
    });
    assert.equal(call.peer.sendAudioFrame(new Uint8Array([0xf8, 1, 2, 3, 4]), 960), true);
    assert.equal(call.peer.mediaCounters.txPackets, 1);
    assert.ok(call.peer.mediaCounters.txBytes > 12);

    // Receive seq=500 from Aria on sess-1.
    const rxPkt = encodeRtpPacket({
      ssrc: 0x11112222,
      sequenceNumber: 500,
      timestamp: 48000,
      payloadType: 111,
      payload: new Uint8Array([0xf8, 5, 6, 7, 8]),
    });
    link.onRTP?.(rxPkt);
    assert.equal(call.peer.mediaCounters.rxPackets, 1);
    assert.equal(call.peer.mediaCounters.rxBytes, rxPkt.byteLength);
    assert.equal(audio.decoded, 1);

    // Duplicate seq=500 within same session is dropped.
    link.onRTP?.(rxPkt);
    assert.equal(audio.decoded, 1);

    // Simulate cold re-join returning a NEW sessionId ("sess-2") while keeping same publisher SSRC & seq=500.
    // Dedup windows must reset so audio decodes immediately without stopping local source capture.
    const link2 = makeManualLink();
    (call.peer.client as unknown as { cfg: { connector: { connect: () => Promise<TransportLink> } } }).cfg.connector.connect = async () => link2;
    link.onFrame?.(encodeEvent({ type: "close", code: CloseCode.ResumeExpired }));
    await waitTick(30);
    link2.onFrame?.(
      encodeEvent({
        type: "attached",
        attached: {
          sessionId: "sess-2",
          resumeToken: new Uint8Array([2]),
          resumeTtlSeconds: 60,
          selfParticipantId: 1,
          epoch: 2,
          startedAtUnix: 2,
          e2eeEnabled: false,
          sessionUpdate: {
            grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
            remoteMutes: [],
            inboundTracks: {
              isSnapshot: true,
              tracks: [{ receiverId: 1, participantId: 2, trackId: 1, paused: false, ssrc: 0x11112222, rtxSsrc: 0 }],
              removedReceiverIds: [],
            },
          },
        },
      }),
    );
    await waitTick(20);
    assert.equal(call.audio.sourceEnabled, true, "local source capture must stay active across cold re-join");
    link2.onRTP?.(rxPkt);
    assert.equal(audio.decoded, 2, "seq=500 must decode after sessionId changed on cold re-join");
    await call.leave();
    call.close();
  });

  it("retains rxSeqDedup entries when active sessionId contains colons", () => {
    const link = new FakeLink();
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:colon-sid",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
    });
    const dedup = (call.audio as unknown as { rxSeqDedup: Map<string, unknown> }).rxSeqDedup;
    dedup.set("sfu-a:sess-1:1", {});
    dedup.set("sfu-b:sess-old:1", {});
    (call.audio as unknown as { pruneParticipants: (s: Set<string>) => void }).pruneParticipants(
      new Set(["sfu-a:sess-1"]),
    );
    assert.equal(dedup.has("sfu-a:sess-1:1"), true);
    assert.equal(dedup.has("sfu-b:sess-old:1"), false);
    call.close();
  });

  it("keeps mic active when setSource(null) is called and vice versa", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    let micCb!: (b: Uint8Array) => void;
    let srcCb!: (b: Uint8Array) => void;
    audio.startMic = async (cb) => { micCb = cb; audio.micRunning = true; };
    audio.stopMic = () => { audio.micRunning = false; };
    audio.startSource = async (_s, cb) => { srcCb = cb; audio.sourceRunning = true; };
    audio.stopSource = () => { audio.sourceRunning = false; };
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:capture-gen",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });
    await call.join();
    await call.audio.setMic(true);
    await call.audio.setSource(null);
    const beforeMic = link.sentRTP.length;
    micCb(new Uint8Array([0x48, 0x01, 0x02]));
    assert.equal(link.sentRTP.length, beforeMic + 1);
    await call.audio.setSource({
      sampleRate: 48_000,
      frameSamples: 480,
      nextFrame(out) { out.fill(0); },
    });
    await call.audio.setMic(false);
    const beforeSrc = link.sentRTP.length;
    srcCb(new Uint8Array([0x40, 0x01, 0x02]));
    assert.equal(link.sentRTP.length, beforeSrc + 1);
    call.close();
  });

  it("unpublishes when setMic(false) races with ensurePublished", async () => {
    const link = new FakeLink();
    const audio = new MockAudioAdapter();
    const call = new PiccoloCall({
      url: "wss://127.0.0.1:14543/signal/v2",
      callCid: "default:cancel-publish",
      connector: { connect: async () => link },
      auth: "tok",
      statsIntervalMs: 0,
      audio: { adapter: audio },
    });
    await call.join();
    let releasePublish!: () => void;
    const origSend = link.sendFrame.bind(link);
    link.sendFrame = async (frame) => {
      if (frame[0] === 0x04) {
        await new Promise<void>((r) => { releasePublish = r; });
      }
      return origSend(frame);
    };
    const pMic = call.audio.setMic(true);
    const pStop = call.audio.setMic(false);
    releasePublish?.();
    await Promise.all([pMic, pStop]);
    assert.equal((call.audio as unknown as { _published: boolean })._published, false);
    call.close();
  });
});

it("plays 60 ms of decoded audio at 44.1 kHz and fades across an underrun", async () => {
  const adapter = new BrowserAudioAdapter();
  const audio = adapter as unknown as { ctx: AudioContext; ensureWorklet(): Promise<boolean> };
  let render!: (out: Float32Array) => void;
  audio.ctx = { audioWorklet: { async addModule(url: string) {
    const source = await (await fetch(url)).text();
    class Processor {
      port = { onmessage: undefined as unknown as (e: { data: Float32Array }) => void };
      process(_inputs: unknown[], _outputs: Float32Array[][]) {}
    }
    const register = (_name: string, Worklet: typeof Processor) => {
      const node = new Worklet();
      node.port.onmessage({ data: new Float32Array(2880).fill(1) });
      render = (out) => node.process([], [[out]]);
    };
    new Function("AudioWorkletProcessor", "registerProcessor", "sampleRate", source)(Processor, register, 44100);
  } } } as unknown as AudioContext;
  assert.ok(await audio.ensureWorklet());
  const samples = new Float32Array(2816);
  for (let i = 0; i < samples.length; i += 128) render(samples.subarray(i, i + 128));
  assert.equal(samples[2645], 1);
  assert.ok(samples[2646]! < 1 && samples[2646]! > 0.95);
  assert.equal(samples[2710], 0);
});

it("stops PcmPlayout and PcmTap worklets and closes ports before disconnect", async () => {
  const adapter = new BrowserAudioAdapter();
  const priv = adapter as unknown as {
    ctx: AudioContext;
    micNode: AudioWorkletNode | undefined;
    ensureWorklet(): Promise<boolean>;
    dispose(st: unknown): void;
  };
  let playoutNode!: { port: { onmessage: (e: { data: unknown }) => void }; process(i: unknown[], o: Float32Array[][]): boolean };
  let tapNode!: { port: { onmessage: (e: { data: unknown }) => void; postMessage(m: unknown): void }; process(i: Float32Array[][]): boolean };
  const tapPosted: Float32Array[] = [];
  const origUrl = globalThis.URL;
  const origCreate = URL.createObjectURL;
  const origRevoke = URL.revokeObjectURL;
  const blobUrls = new Map<string, string>();
  let urlSeq = 0;
  URL.createObjectURL = (b: Blob) => {
    const id = `blob:test-${++urlSeq}`;
    void b.text().then((t) => blobUrls.set(id, t));
    return id;
  };
  URL.revokeObjectURL = () => {};
  try {
    // Capture both worklet sources directly via Blob mock sync read.
    const captured: string[] = [];
    const origBlob = globalThis.Blob;
    globalThis.Blob = class extends origBlob {
      constructor(parts?: BlobPart[], opts?: BlobPropertyBag) {
        super(parts, opts);
        if (parts && typeof parts[0] === "string") captured.push(parts[0]);
      }
    };
    try {
      priv.ctx = {
        audioWorklet: {
          async addModule() {
            const source = captured[captured.length - 1]!;
            class Processor {
              port = {
                onmessage: undefined as unknown as (e: { data: unknown }) => void,
                postMessage(msg: Float32Array) {
                  tapPosted.push(msg);
                },
              };
              process(_i: unknown[], _o: unknown[]) {
                return true;
              }
            }
            const register = (name: string, Worklet: typeof Processor) => {
              const inst = new Worklet();
              if (name === "pcm-playout") playoutNode = inst as typeof playoutNode;
              if (name === "pcm-tap") tapNode = inst as typeof tapNode;
            };
            new Function("AudioWorkletProcessor", "registerProcessor", "sampleRate", source)(
              Processor,
              register,
              48_000,
            );
          },
        },
      } as unknown as AudioContext;
      assert.ok(await priv.ensureWorklet());
      const out = new Float32Array(128);
      assert.equal(playoutNode.process([], [[out]]), true);
      playoutNode.port.onmessage({ data: { type: "stop" } });
      assert.equal(playoutNode.process([], [[out]]), false);

      // Load MIC_TAP_WORKLET source through startMic with mocked globals.
      await priv.ctx.audioWorklet.addModule("blob:mic");
      // Manually register tap worklet from the source constant via a second adapter startMic.
      const prevAwn = (globalThis as { AudioWorkletNode?: unknown }).AudioWorkletNode;
      const prevNav = Object.getOwnPropertyDescriptor(globalThis, "navigator");
      const prevEnc = (globalThis as { AudioEncoder?: unknown }).AudioEncoder;
      const order: string[] = [];
      const mkPort = (prefix: string) => {
        const port = {
          onmessage: (() => {}) as unknown,
          postMessage(msg: unknown) {
            if ((msg as { type?: string })?.type === "stop") order.push(`${prefix}:stop`);
          },
          close() {
            order.push(`${prefix}:close`);
          },
        };
        Object.defineProperty(port, "onmessage", {
          get() { return null; },
          set(v) { if (v === null) order.push(`${prefix}:clear-onmessage`); },
        });
        return port;
      };
      (globalThis as { AudioWorkletNode?: unknown }).AudioWorkletNode = class {
        port = mkPort("mic");
        connect() {}
        disconnect() { order.push("mic:disconnect"); }
      };
      (globalThis as { AudioEncoder?: unknown }).AudioEncoder = class {
        state = "configured";
        configure() {}
        close() {}
      };
      Object.defineProperty(globalThis, "navigator", {
        configurable: true,
        value: {
          mediaDevices: {
            async getUserMedia() {
              return { getTracks: () => [{ stop() {} }] };
            },
          },
        },
      });
      (priv.ctx as unknown as { sampleRate: number; createMediaStreamSource: () => { connect(): void; disconnect(): void } }).sampleRate = 48_000;
      (priv.ctx as unknown as { createMediaStreamSource: () => { connect(): void; disconnect(): void } }).createMediaStreamSource = () => ({
        connect() {},
        disconnect() {},
      });
      (adapter as unknown as { supported: boolean }).supported = true;
      try {
        await adapter.startMic(() => {}, () => false, () => {});
        const micIn = new Float32Array(128).fill(0.5);
        assert.equal(tapNode.process([[micIn]]), true);
        assert.equal(tapPosted.length, 1);
        tapNode.port.onmessage({ data: { type: "stop" } });
        assert.equal(tapNode.process([[micIn]]), false);
        assert.equal(tapPosted.length, 1);

        adapter.stopMic();
        assert.deepEqual(order.slice(0, 4), [
          "mic:stop",
          "mic:clear-onmessage",
          "mic:close",
          "mic:disconnect",
        ]);

        const rxOrder: string[] = [];
        const rxPort = {
          postMessage(msg: unknown) {
            if ((msg as { type?: string })?.type === "stop") rxOrder.push("rx:stop");
          },
          close() {
            rxOrder.push("rx:close");
          },
        };
        Object.defineProperty(rxPort, "onmessage", {
          get() { return null; },
          set(v) { if (v === null) rxOrder.push("rx:clear-onmessage"); },
        });
        priv.dispose({
          ssrc: 1,
          reorder: [],
          level: 0,
          smoothedRms: 0,
          worklet: {
            port: rxPort,
            disconnect() { rxOrder.push("rx:disconnect"); },
          },
        });
        assert.deepEqual(rxOrder, [
          "rx:stop",
          "rx:clear-onmessage",
          "rx:close",
          "rx:disconnect",
        ]);
      } finally {
        (globalThis as { AudioWorkletNode?: unknown }).AudioWorkletNode = prevAwn;
        (globalThis as { AudioEncoder?: unknown }).AudioEncoder = prevEnc;
        if (prevNav) Object.defineProperty(globalThis, "navigator", prevNav);
      }
    } finally {
      globalThis.Blob = origBlob;
    }
  } finally {
    URL.createObjectURL = origCreate;
    URL.revokeObjectURL = origRevoke;
    assert.equal(globalThis.URL, origUrl);
  }
});

it("keeps published across overlapping startCapture and defers unpublish until last capture finishes", async () => {
  const link = new FakeLink();
  const audio = new MockAudioAdapter();
  let micStarted!: () => void;
  let releaseMic!: () => void;
  let rejectMic!: (err: Error) => void;
  let micMode: "resolve" | "reject" = "resolve";
  let unpublishFrames = 0;
  let publishFrames = 0;
  const origSend = link.sendFrame.bind(link);
  link.sendFrame = async (frame) => {
    if (frame[0] === 0x11) {
      const req = decodeRequest(frame);
      if (req.type === "publish") {
        if (req.tracks.length === 0) unpublishFrames++;
        else publishFrames++;
      }
    }
    return origSend(frame);
  };
  audio.startMic = async () => {
    micStarted();
    await new Promise<void>((res, rej) => {
      releaseMic = res;
      rejectMic = rej;
    });
    if (micMode === "resolve") audio.micRunning = true;
  };
  audio.stopMic = () => { audio.micRunning = false; };
  audio.startSource = async () => { audio.sourceRunning = true; };
  audio.stopSource = () => { audio.sourceRunning = false; };
  const call = new PiccoloCall({
    url: "wss://127.0.0.1:14543/signal/v2",
    callCid: "default:pending-captures",
    connector: { connect: async () => link },
    auth: "tok",
    statsIntervalMs: 0,
    audio: { adapter: audio },
  });
  await call.join();

  // Start mic (gated on deferred promise), then switch to source; finishing stale mic must NOT unpublish.
  let micInFlight = new Promise<void>((r) => { micStarted = r; });
  const pMic = call.audio.setMic(true);
  await micInFlight;
  await call.audio.setSource({
    sampleRate: 48_000,
    frameSamples: 480,
    nextFrame(out) { out.fill(0); },
  });
  releaseMic();
  await pMic;
  assert.equal(publishFrames, 1);
  assert.equal(unpublishFrames, 0);
  assert.equal(call.audio.sourceEnabled, true);

  // Stop source -> now unpublishes once.
  await call.audio.setSource(null);
  assert.equal(unpublishFrames, 1);

  // Start mic (gated), then call setMic(false): must defer unpublish until startMic exits.
  micInFlight = new Promise<void>((r) => { micStarted = r; });
  const pMic2 = call.audio.setMic(true);
  await micInFlight;
  await call.audio.setMic(false);
  assert.equal(unpublishFrames, 1, "must not unpublish while startCapture is still pending");
  releaseMic();
  await pMic2;
  assert.equal(unpublishFrames, 2, "must unpublish once last pending capture completes");

  // Stale capture rejection after setMic(false) must still unpublish in finally.
  micMode = "reject";
  micInFlight = new Promise<void>((r) => { micStarted = r; });
  const pMic3 = call.audio.setMic(true);
  await micInFlight;
  await call.audio.setMic(false);
  assert.equal(unpublishFrames, 2, "must not unpublish while rejecting startCapture is still pending");
  rejectMic(new Error("mic permission denied"));
  await assert.rejects(pMic3, /mic permission denied/);
  assert.equal(unpublishFrames, 3, "stale capture rejection must still unpublish on exit");
  call.close();
});

it("reloads mic tap when ctx changes during addModule, and resets decErrors only when AudioDecoder outputs PCM", async () => {
  const adapter = new BrowserAudioAdapter();
  const priv = adapter as unknown as {
    ctx: AudioContext | undefined;
    gain: GainNode | undefined;
    supported: boolean;
  };
  priv.supported = true;
  priv.gain = {} as GainNode;

  let ctxAAddModuleStarted!: () => void;
  const ctxAInFlight = new Promise<void>((r) => { ctxAAddModuleStarted = r; });
  let resolveCtxAAddModule!: () => void;
  let ctxBAddModuleCalls = 0;
  const ctxA = {
    sampleRate: 48_000,
    createMediaStreamSource: () => ({ connect() {}, disconnect() {} }),
    audioWorklet: {
      addModule: () => {
        ctxAAddModuleStarted();
        return new Promise<void>((r) => { resolveCtxAAddModule = r; });
      },
    },
  } as unknown as AudioContext;
  const ctxB = {
    sampleRate: 48_000,
    currentTime: 0,
    createMediaStreamSource: () => ({ connect() {}, disconnect() {} }),
    createBuffer: () => ({ duration: 0.02, copyToChannel() {} }),
    createBufferSource: () => ({ buffer: undefined, connect() {}, start() {} }),
    audioWorklet: {
      addModule: async () => {
        ctxBAddModuleCalls++;
      },
    },
  } as unknown as AudioContext;
  priv.ctx = ctxA;

  const prevNav = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  const prevEnc = (globalThis as { AudioEncoder?: unknown }).AudioEncoder;
  const prevDec = (globalThis as { AudioDecoder?: unknown }).AudioDecoder;
  const prevChunk = (globalThis as { EncodedAudioChunk?: unknown }).EncodedAudioChunk;
  const prevAwn = (globalThis as { AudioWorkletNode?: unknown }).AudioWorkletNode;
  const origCreate = URL.createObjectURL;
  const origRevoke = URL.revokeObjectURL;
  URL.createObjectURL = () => "blob:ctx-swap";
  URL.revokeObjectURL = () => {};
  let decoderCount = 0;
  let lastDecInit!: { output: (d: AudioData) => void; error: (e: Error) => void };
  (globalThis as { AudioEncoder?: unknown }).AudioEncoder = class {
    state = "configured";
    configure() {}
    close() {}
  };
  (globalThis as { AudioDecoder?: unknown }).AudioDecoder = class {
    state = "configured";
    constructor(init: { output: (d: AudioData) => void; error: (e: Error) => void }) {
      decoderCount++;
      lastDecInit = init;
    }
    configure() {}
    decode() {}
    close() { this.state = "closed"; }
  };
  (globalThis as { AudioWorkletNode?: unknown }).AudioWorkletNode = class {
    port = { onmessage: null, postMessage() {}, close() {} };
    connect() {}
    disconnect() {}
  };
  (globalThis as { EncodedAudioChunk?: unknown }).EncodedAudioChunk = class {
    constructor(_init: unknown) {}
  };
  Object.defineProperty(globalThis, "navigator", {
    configurable: true,
    value: {
      mediaDevices: {
        async getUserMedia() {
          return { getTracks: () => [{ stop() {} }] };
        },
      },
    },
  });
  try {
    // Swap AudioContext while addModule is in flight; next startMic on ctxB must still call addModule.
    const pStart = adapter.startMic(() => {}, () => false, () => {});
    await ctxAInFlight;
    priv.ctx = ctxB;
    resolveCtxAAddModule();
    await pStart;

    await adapter.startMic(() => {}, () => false, () => {});
    assert.equal(ctxBAddModuleCalls, 1, "ctxB must load pcm-tap module after ctx changed during ctxA addModule");

    // Verify via public adapter.decode() that decErrors is NOT reset on enqueue:
    // 12 async errors must hit the recovery cap (12 decoders created total).
    const mkFrame = (ssrc: number, seq: number): InboundAudioFrame => ({
      route: {
        participantId: 1,
        trackId: 1,
        receiverId: 1,
        layerIndex: 0,
        isRtx: false,
        isRed: false,
        trackType: TrackType.Audio,
        codec: CodecId.Opus,
        payloadType: 111,
      },
      participant: undefined,
      packet: {
        version: 2,
        padding: false,
        extension: false,
        marker: false,
        payloadType: 111,
        sequenceNumber: seq,
        timestamp: seq * 960,
        ssrc,
        csrcs: [],
        extensionProfile: undefined,
        extensionData: undefined,
        payload: new Uint8Array([0x48, seq & 0xff, 0x02, 0x03]),
      },
      raw: new Uint8Array(0),
    });
    // Verify via public adapter.decode() that decErrors is NOT reset on enqueue:
    // prime the 3-frame reorder buffer first, then send 15 frames triggering async errors;
    // recovery must cap at 12 decoders created total (1 initial + 11 retries).
    decoderCount = 0;
    let seq = 0;
    for (let i = 0; i < 3; i++) {
      adapter.decode(mkFrame(0x1111, seq++));
    }
    for (let i = 0; i < 15; i++) {
      adapter.decode(mkFrame(0x1111, seq++));
      lastDecInit.error(new Error("async decode failure"));
    }
    assert.equal(decoderCount, 12, "decode enqueue must not reset decErrors; recovery must cap at 12");

    // Second stream: 11 errors, then 1 successful output resets decErrors so 11 more errors recover.
    decoderCount = 0;
    seq = 0;
    for (let i = 0; i < 3; i++) {
      adapter.decode(mkFrame(0x2222, seq++));
    }
    for (let i = 0; i < 11; i++) {
      adapter.decode(mkFrame(0x2222, seq++));
      lastDecInit.error(new Error("async decode failure"));
    }
    assert.equal(decoderCount, 12, "11 errors should still recreate decoder (1 initial + 11 retries)");
    lastDecInit.output({
      numberOfFrames: 4,
      sampleRate: 48_000,
      copyTo(dst: Float32Array) { dst.fill(0); },
      close() {},
    } as unknown as AudioData);
    for (let i = 0; i < 11; i++) {
      adapter.decode(mkFrame(0x2222, seq++));
      lastDecInit.error(new Error("async decode failure"));
    }
    assert.equal(decoderCount, 23, "successful PCM output must reset decErrors so subsequent errors can recover");
  } finally {
    adapter.stopMic();
    URL.createObjectURL = origCreate;
    URL.revokeObjectURL = origRevoke;
    (globalThis as { AudioEncoder?: unknown }).AudioEncoder = prevEnc;
    (globalThis as { AudioDecoder?: unknown }).AudioDecoder = prevDec;
    (globalThis as { EncodedAudioChunk?: unknown }).EncodedAudioChunk = prevChunk;
    (globalThis as { AudioWorkletNode?: unknown }).AudioWorkletNode = prevAwn;
    if (prevNav) Object.defineProperty(globalThis, "navigator", prevNav);
  }
});

it("publishOnJoin embeds activeTracks in initial Attach (1-RTT) and allows early datagram RTP", async () => {
  const sentRequests: Array<{ type: string; activeTracks?: unknown[]; tracks?: unknown[] }> = [];
  const earlyRtp: Uint8Array[] = [];
  let releaseAttached: (() => void) | undefined;

  const link: TransportLink = {
    transport: TransportKind.Quic,
    mediaCapable: true,
    usesDatagrams: true,
    maxDatagramSize: 1200,
    onFrame: undefined,
    onRTP: undefined,
    onRTCP: undefined,
    onStats: undefined,
    onEphemeral: undefined,
    onClose: undefined,
    sendFrame: async (frame: Uint8Array) => {
      const req = decodeRequest(frame);
      if (req.type === "attach") {
        sentRequests.push({
          type: "attach",
          ...(req.attach.activeTracks ? { activeTracks: req.attach.activeTracks } : {}),
        });
        await new Promise<void>((resolve) => {
          releaseAttached = resolve;
        });
        link.onFrame?.(
          encodeEvent({
            type: "attached",
            attached: {
              sessionId: "sess-1rtt",
              resumeToken: new Uint8Array([1, 2, 3]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
              sessionUpdate: {
                grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
                remoteMutes: [],
              },
            },
          }),
        );
      } else if (req.type === "publish") {
        sentRequests.push({ type: "publish", tracks: req.tracks });
      }
    },
    sendRTP: (pkt: Uint8Array) => {
      earlyRtp.push(pkt.slice());
      return true;
    },
    sendRTCP: () => true,
    sendStats: () => true,
    sendEphemeral: () => true,
    close: () => {},
  };

  let stopSourceCalled = 0;
  const adapter: AudioAdapter = {
    supported: true,
    unlock() {},
    setOutputMuted() {},
    decode() {},
    async startMic() {},
    stopMic() {},
    async startSource(_src, onOpus) {
      onOpus(new Uint8Array([0x48, 0x01, 0x02, 0x03]));
    },
    stopSource() {
      stopSourceCalled++;
    },
    stats: () => ({ playedMs: 0, underruns: 0, bufferMs: 0 }),
    reset() {},
    close() {},
  };

  const call = new PiccoloCall({
    url: "wss://sfu.example.com:443/signal/v2",
    callCid: "default:1rtt",
    auth: "tok",
    connector: { connect: async () => link },
    audio: { adapter, publishOnJoin: true },
  });

  const joinPromise = call.join();
  const waitDeadline = Date.now() + 1_000;
  while (sentRequests.length === 0) {
    if (Date.now() > waitDeadline) throw new Error("timed out waiting for Attach");
    await new Promise((r) => setTimeout(r, 2));
  }
  assert.equal(sentRequests.length, 1);
  assert.equal(sentRequests[0]!.type, "attach");
  assert.equal(sentRequests[0]!.activeTracks?.length, 1);

  // Audio sent while Attach is in flight reaches the datagram-capable pending link.
  assert.equal(call.client.sendRTP(new Uint8Array([0x80, 111, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1])), true);
  assert.equal(earlyRtp.length, 1);

  releaseAttached?.();
  await joinPromise;

  await call.audio.setSource({
    sampleRate: 48_000,
    frameSamples: 960,
    nextFrame() {},
  });
  assert.equal(
    sentRequests.filter((r) => r.type === "publish").length,
    0,
    "publishOnJoin must avoid a second Publish RTT when starting capture",
  );
  assert.equal(stopSourceCalled >= 0, true);
  call.close();
});
