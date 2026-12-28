import type { PiccoloClient } from "./client.ts";
import { newSeqWindow, recordSeq, type SeqWindow } from "./seq-window.ts";
import { PiccoloPeer, type PiccoloPeerConfig, type PublishAudioOptions } from "./peer.ts";
import {
  encodeNackCompound,
  encodeRtpPacket,
  NackTracker,
  parseRtpPacket,
  unpackRedPacket,
  unwrapRtxPacket,
} from "./rtp.ts";
import {
  ClientState,
  DEFAULT_OPUS_PAYLOAD_TYPE,
  TrackType,
  type AttachedInfo,
  type CallEvent,
  type CallGrants,
  type CallSnapshot,
  type InboundAudioFrame,
  type ParticipantView,
  type RemoteMute,
  type TokenProvider,
  type TransportKind,
} from "./types.ts";

export interface AudioSource {
  readonly sampleRate: number;
  readonly frameSamples: number;
  nextFrame(out: Float32Array): void;
  reset?(): void;
}

export interface AudioLevels {
  rx: number;
  tx: number;
}

export interface AudioAdapterStats {
  playedMs: number;
  underruns: number;
  bufferMs: number;
}

export type ConnectionQuality = "excellent" | "good" | "fair" | "poor" | "unknown";

export interface CallStatsSnapshot {
  readonly state: ClientState;
  readonly transport: TransportKind | undefined;
  readonly generation: number;
  readonly playedMs: number;
  readonly underruns: number;
  readonly bufferMs: number;
  readonly rxPackets: number;
  readonly sequenceGaps: number;
  readonly duplicatesDropped: number;
  readonly quality: ConnectionQuality;
}

export type AudioRoute = "speaker" | "earpiece" | "bluetooth" | "wired" | "unknown";

export interface AudioDevice {
  readonly id: string;
  readonly name: string;
  readonly kind: "input" | "output";
  readonly route: AudioRoute;
}

export type AudioProcessorFn = (pcm: Float32Array, sampleRate: number) => void;
export type AudioProcessor = AudioProcessorFn | AudioNode;

export interface AudioAdapter {
  readonly supported: boolean;
  unlock(outputMuted?: boolean): void;
  setOutputMuted(muted: boolean): void;
  setTargetBitrate?(bps: number): void;
  listInputDevices?(): Promise<AudioDevice[]>;
  listOutputDevices?(): Promise<AudioDevice[]>;
  setInputDevice?(deviceId: string | null): Promise<void>;
  setOutputDevice?(deviceId: string | null): Promise<void>;
  setEchoCancellation?(enabled: boolean): Promise<void>;
  setProcessor?(processor: AudioProcessor | null): void;
  decode(frame: InboundAudioFrame): void;
  startMic(
    onOpus: (bytes: Uint8Array) => void,
    isMuted: () => boolean,
    onError: (msg: string) => void,
  ): Promise<void>;
  stopMic(): void;
  startSource(
    source: AudioSource,
    onOpus: (bytes: Uint8Array) => void,
    isMuted: () => boolean,
    onError: (msg: string) => void,
  ): Promise<void>;
  stopSource(): void;
  stats(): AudioAdapterStats;
  trackStats?(ssrc: number): AudioAdapterStats | undefined;
  onLevels?(handler: (levels: AudioLevels) => void): () => void;
  onParticipantLevel?(handler: (ssrc: number, level: number) => void): () => void;
  reset(): void;
  close(): void;
}

export interface AudioState {
  readonly supported: boolean;
  readonly canPublish: boolean;
  readonly micEnabled: boolean;
  readonly sourceEnabled: boolean;
  readonly muted: boolean;
  readonly outputMuted: boolean;
  readonly inputDeviceId: string | null;
  readonly outputDeviceId: string | null;
  readonly levels: AudioLevels;
  readonly participantLevels: ReadonlyMap<string, number>;
  readonly speakingParticipants: readonly string[];
  readonly mutedParticipants: ReadonlySet<string>;
}

export interface PiccoloCallState {
  readonly connection: ClientState;
  readonly transport: TransportKind | undefined;
  readonly sessionId: string;
  readonly selfParticipantId: number;
  readonly generation: number;
  readonly participants: readonly ParticipantView[];
  readonly grants: CallGrants | undefined;
  readonly stats: CallStatsSnapshot;
  readonly audio: AudioState;
}

export interface NetworkWatcherLike {
  start(): void;
  stop(): void;
}

export type AuthValue = string | Uint8Array | Record<string, unknown>;
export type AuthProvider = (signal: AbortSignal) => AuthValue | Promise<AuthValue>;
export type AuthInput = AuthValue | AuthProvider;

export type CustomEventPayload = Uint8Array | string | object;

export interface PiccoloCallAudioConfig {
  /** Audio adapter (browser defaults to `BrowserAudioAdapter` via `createBrowserCall`). */
  adapter?: AudioAdapter;
  /** Start the microphone on `join()`, or once publishing is granted (default `true`). */
  mic?: boolean;
  /** Default local output mute state (default `false`). */
  outputMuted?: boolean;
  /** Enable built-in browser echo cancellation (default `true`). */
  echoCancellation?: boolean;
  /** Enable Opus DTX when publishing audio (default `false`; see `BrowserAudioAdapterOptions.dtx`). */
  dtx?: boolean;
  /** Enable RFC 2198 RED PT 63 (2 redundant frames, matching WebRTC) over WebTransport/QUIC (default `true`). */
  red?: boolean;
  /** Enable separate-SSRC RFC 4588 RTX PT 112 retransmission (default `true`). */
  rtx?: boolean;
  /** Optional audio publish options forwarded to `peer.publishAudio`. */
  publishOptions?: PublishAudioOptions;
  /** Fallback synthetic source for `call.audio.setTone(true)`. */
  toneSource?: () => AudioSource;
  /** Optional callback for asynchronous capture/encoder errors. */
  onError?: (error: Error) => void;
}

export interface PiccoloCallConfig extends Omit<PiccoloPeerConfig, "tokens"> {
  /** Token string, raw bytes, JSON identity object, or async refresh callback. */
  auth: AuthInput;
  audio?: PiccoloCallAudioConfig;
  /** Optional network-change watcher wired to `call.client` lifecycle. */
  networkWatcher?: NetworkWatcherLike | ((client: PiccoloClient) => NetworkWatcherLike);
}

const textEnc = new TextEncoder();
const textDec = new TextDecoder();

function encodeAuthValue(value: AuthValue): string | Uint8Array {
  if (typeof value === "string" || value instanceof Uint8Array) return value;
  return textEnc.encode(JSON.stringify(value));
}

export function normalizeAuth(auth: AuthInput): TokenProvider {
  if (typeof auth === "function") {
    return async (signal) => encodeAuthValue(await auth(signal));
  }
  const encoded = encodeAuthValue(auth);
  return () => encoded;
}

function encodePayload(payload?: CustomEventPayload): Uint8Array {
  if (payload === undefined) return new Uint8Array(0);
  if (payload instanceof Uint8Array) return payload;
  if (typeof payload === "string") return textEnc.encode(payload);
  return textEnc.encode(JSON.stringify(payload));
}

function tryParseJson(data: Uint8Array): unknown {
  if (data.length === 0) return undefined;
  try {
    return JSON.parse(textDec.decode(data));
  } catch {
    return data;
  }
}

/**
 * Namespaced audio controller exposed at `call.audio`.
 * Structured so a future `call.video` controller drops in as an exact sibling.
 */
export class PiccoloAudioController {
  readonly adapter: AudioAdapter | undefined;

  private readonly peer: PiccoloPeer;
  private readonly cfg: PiccoloCallAudioConfig;
  private readonly onLocalError: ((error: Error) => void) | undefined;
  private readonly onChange: (() => void) | undefined;
  private _micEnabled = false;
  /** Whether the mic should be on whenever the call is joined and may publish. */
  private micWanted: boolean;
  private joined = false;
  private captureGen = 0;
  private pendingCapture: { kind: "mic" | "source"; done: Promise<void> } | undefined;
  private _sourceEnabled = false;
  private _outputMuted: boolean;
  private _echoCancellation: boolean;
  private _inputDeviceId: string | null = null;
  private _outputDeviceId: string | null = null;
  private _published = false;
  private _rxPackets = 0;
  private _packetsRecovered = 0;
  private _rxDuplicatesDropped = 0;
  private nextSourceEpoch = 1;
  private _levels: AudioLevels = { rx: 0, tx: 0 };
  private _stateCache: AudioState | undefined;
  private lastStatsNotifyAt = 0;
  private statsNotifyTimer: ReturnType<typeof setTimeout> | undefined;
  private readonly mutedParticipants = new Set<string>();
  private readonly ssrcToSession = new Map<number, string>();
  private readonly rxSeqDedup = new Map<string, SeqWindow>();
  private readonly rxTrackStats = new Map<
    number,
    {
      trackId: number;
      sourceEpoch: number;
      ssrc: number;
      sessionId: string;
      packetsReceived: number;
      packetsRecovered: number;
      hasSeq: boolean;
      baseExtSeq: number;
      maxExtSeq: number;
    }
  >();
  private readonly nackTrackers = new Map<number, NackTracker>();
  private readonly _participantLevels = new Map<string, number>();
  private readonly levelListeners = new Set<(levels: AudioLevels) => void>();
  private readonly frameListeners = new Set<(frame: InboundAudioFrame) => void>();
  private unsubAudioLevels: (() => void) | undefined;
  private unsubParticipantLevel: (() => void) | undefined;
  private readonly unsubFrame: () => void;
  private readonly unsubGrants: () => void;
  private readonly unsubClosed: () => void;

  constructor(
    peer: PiccoloPeer,
    config: PiccoloCallAudioConfig,
    onLocalError?: (error: Error) => void,
    onChange?: () => void,
  ) {
    this.peer = peer;
    this.cfg = config;
    this.onLocalError = onLocalError;
    this.onChange = onChange;
    this.adapter = config.adapter;
    this.micWanted = config.mic ?? true;
    this._outputMuted = config.outputMuted ?? false;
    this._echoCancellation = config.echoCancellation ?? true;
    if (config.echoCancellation !== undefined) {
      void this.adapter?.setEchoCancellation?.(this._echoCancellation);
    }

    if (this.adapter?.onLevels) {
      this.unsubAudioLevels = this.adapter.onLevels((levels) => {
        if (levels.rx !== this._levels.rx || levels.tx !== this._levels.tx) {
          this._levels = { rx: levels.rx, tx: levels.tx };
          this.emitChange();
        }
        for (const fn of this.levelListeners) fn(levels);
      });
    }

    if (this.adapter?.onParticipantLevel) {
      this.unsubParticipantLevel = this.adapter.onParticipantLevel((ssrc, level) => {
        const sid = this.ssrcToSession.get(ssrc >>> 0);
        if (!sid || this.mutedParticipants.has(sid)) return;
        if (level <= 0) {
          if (this._participantLevels.delete(sid)) this.emitChange();
        } else if (this._participantLevels.get(sid) !== level) {
          this._participantLevels.set(sid, level);
          this.emitChange();
        }
      });
    }

    this.unsubFrame = this.peer.onAudioFrame((frame) => {
      if (
        frame.route.trackType !== TrackType.Unspecified &&
        frame.route.trackType !== TrackType.Audio
      ) {
        return;
      }
      const sid = frame.participant?.sessionId;
      if (sid && this.mutedParticipants.has(sid)) {
        return;
      }
      const logicalKey = `${sid || `pid:${frame.route.participantId}`}:${frame.route.trackId}:${frame.route.receiverId}`;

      if (frame.route.isRtx) {
        const { primarySsrc, primaryPt } = this.resolvePrimaryMediaInfo(frame);
        if (primarySsrc === 0) return;
        const pt = primaryPt || DEFAULT_OPUS_PAYLOAD_TYPE;
        const unwrapped = unwrapRtxPacket(frame.raw, primarySsrc, pt);
        if (!unwrapped) return;
        if (!this.allowRxSeq(logicalKey, unwrapped.origSeq)) {
          this._rxDuplicatesDropped++;
          return;
        }
        this._packetsRecovered++;
        this.nackTrackers.get(primarySsrc >>> 0)?.markReceived(unwrapped.origSeq);
        this.peer.markSeqRecovered(primarySsrc, unwrapped.origSeq);
        let packet;
        try {
          packet = parseRtpPacket(unwrapped.rtp);
        } catch {
          return;
        }
        const recovered: InboundAudioFrame = {
          route: { ...frame.route, isRtx: false, isRed: false, payloadType: pt },
          participant: frame.participant,
          packet,
          raw: unwrapped.rtp,
        };
        this.deliverAudioFrame(recovered, primarySsrc, true);
        return;
      }

      if (frame.route.isRed) {
        const { primarySsrc, primaryPt } = this.resolvePrimaryMediaInfo(frame);
        const blocks = unpackRedPacket(frame.raw, primaryPt || undefined);
        if (!blocks) return;
        const ssrc = (primarySsrc || frame.packet.ssrc) >>> 0;
        // Record primary seq first, then mark redundant blocks received before emitting NACKs,
        // so single/double-frame drops already recovered by RED never emit wasted RTX requests.
        const primaryBlock = blocks.find((b) => !b.isRecovered);
        let tracker: NackTracker | undefined;
        if (this.peer.client.usesDatagrams && ssrc !== 0) {
          tracker = this.getOrCreateNackTracker(ssrc);
          if (primaryBlock) {
            // Advance maxSeq without emitting NACK yet by marking recovered blocks first via helper.
            this.recordRedNack(tracker, ssrc, primaryBlock.seq, blocks);
          }
        }
        for (const block of blocks) {
          if (!this.allowRxSeq(logicalKey, block.seq)) {
            continue;
          }
          if (block.isRecovered) {
            this._packetsRecovered++;
            this.peer.markSeqRecovered(ssrc, block.seq);
          }
          const marker = !block.isRecovered && frame.packet.marker;
          const rtp = encodeRtpPacket({
            payloadType: block.pt,
            sequenceNumber: block.seq,
            timestamp: block.ts,
            ssrc,
            marker,
            payload: block.payload,
          });
          let packet;
          try {
            packet = parseRtpPacket(rtp);
          } catch {
            continue;
          }
          const outFrame: InboundAudioFrame = {
            route: { ...frame.route, isRtx: false, isRed: false, payloadType: block.pt },
            participant: frame.participant,
            packet,
            raw: rtp,
          };
          this.deliverAudioFrame(outFrame, ssrc, block.isRecovered);
        }
        return;
      }

      const ssrc = frame.packet.ssrc >>> 0;
      if (!this.allowRxSeq(logicalKey, frame.packet.sequenceNumber)) {
        this._rxDuplicatesDropped++;
        return;
      }
      if (this.peer.client.usesDatagrams) {
        this.trackInboundGap(ssrc, frame.packet.sequenceNumber);
      }
      this.deliverAudioFrame(frame, ssrc, false);
    });

    this.unsubGrants = this.peer.onGrantsChanged((g) => {
      if (!g.canPublishAudio) {
        this._published = false;
        if (this._micEnabled || this._sourceEnabled || this.pendingCapture) {
          this.stopLocalState();
        }
      }
      this.invalidate();
      this.startWantedMic();
    });

    this.unsubClosed = this.peer.on("closed", () => {
      this.joined = false;
      this.stopLocalState();
      this.invalidate();
    });
  }

  get state(): AudioState {
    if (!this._stateCache) {
      const participantLevels = new Map(this._participantLevels);
      const speakingParticipants: string[] = [];
      for (const [sid, level] of participantLevels) {
        if (level > 5) speakingParticipants.push(sid);
      }
      this._stateCache = Object.freeze({
        supported: this.supported,
        canPublish: Boolean(this.peer.grants?.canPublishAudio),
        micEnabled: this._micEnabled,
        sourceEnabled: this._sourceEnabled,
        muted: this.peer.isMuted,
        outputMuted: this._outputMuted,
        inputDeviceId: this._inputDeviceId,
        outputDeviceId: this._outputDeviceId,
        levels: Object.freeze({ rx: this._levels.rx, tx: this._levels.tx }),
        participantLevels,
        speakingParticipants: Object.freeze(speakingParticipants),
        mutedParticipants: new Set(this.mutedParticipants),
      });
    }
    return this._stateCache;
  }

  get supported(): boolean {
    return Boolean(this.adapter?.supported);
  }

  get micEnabled(): boolean {
    return this._micEnabled;
  }

  get sourceEnabled(): boolean {
    return this._sourceEnabled;
  }

  get muted(): boolean {
    return this.peer.isMuted;
  }

  get outputMuted(): boolean {
    return this._outputMuted;
  }

  get echoCancellation(): boolean {
    return this._echoCancellation;
  }

  get inputDeviceId(): string | null {
    return this._inputDeviceId;
  }

  get outputDeviceId(): string | null {
    return this._outputDeviceId;
  }

  get participantLevels(): ReadonlyMap<string, number> {
    return this._participantLevels;
  }

  get speakingParticipants(): readonly string[] {
    return this.state.speakingParticipants;
  }

  get rxPackets(): number {
    return this._rxPackets;
  }

  get continuity(): { duplicatesDropped: number; sequenceGaps: number } {
    const base = this.peer.continuity;
    return {
      duplicatesDropped: base.duplicatesDropped + this._rxDuplicatesDropped,
      sequenceGaps: base.sequenceGaps,
    };
  }

  get stats(): AudioAdapterStats {
    return this.adapter?.stats() ?? { playedMs: 0, underruns: 0, bufferMs: 0 };
  }

  onLevels(handler: (levels: AudioLevels) => void): () => void {
    this.levelListeners.add(handler);
    return () => {
      this.levelListeners.delete(handler);
    };
  }

  onFrame(handler: (frame: InboundAudioFrame) => void): () => void {
    this.frameListeners.add(handler);
    return () => {
      this.frameListeners.delete(handler);
    };
  }

  async setMic(enabled: boolean): Promise<void> {
    this.micWanted = enabled;
    if (!enabled) {
      if (this.pendingCapture?.kind === "mic") this.cancelCapture();
      this.adapter?.stopMic();
      const changed = this._micEnabled;
      this._micEnabled = false;
      if (changed) this.emitChange();
      await this.maybeUnpublish();
      return;
    }
    if (this._micEnabled) return;
    if (this.pendingCapture?.kind === "mic") return this.pendingCapture.done;
    await this.startCapture("mic", 960);
  }

  /** Not awaited by `join()`, which would otherwise hang on the browser's permission prompt. */
  private startWantedMic(): void {
    if (!this.joined || !this.micWanted || !this.adapter) return;
    if (this._micEnabled || this._sourceEnabled || this.pendingCapture) return;
    if (this.peer.grants?.canPublishAudio === false) return;
    this.startCapture("mic", 960).catch((err: unknown) => {
      this.micWanted = false; // don't ask again on every grants update
      this.reportError(err instanceof Error ? err : new Error(String(err)));
    });
  }

  private reportError(err: Error): void {
    this.cfg.onError?.(err);
    this.onLocalError?.(err);
  }

  private cancelCapture(): void {
    this.captureGen++;
    this.pendingCapture = undefined;
  }

  async setMuted(muted: boolean): Promise<void> {
    const prev = this.peer.isMuted;
    await this.peer.setMuted(muted);
    if (prev !== this.peer.isMuted) this.emitChange();
  }

  setOutputMuted(muted: boolean): void {
    const changed = this._outputMuted !== muted;
    this._outputMuted = muted;
    this.adapter?.unlock(muted);
    this.adapter?.setOutputMuted(muted);
    if (changed) this.emitChange();
  }

  async listInputDevices(): Promise<AudioDevice[]> {
    return this.adapter?.listInputDevices ? await this.adapter.listInputDevices() : [];
  }

  async listOutputDevices(): Promise<AudioDevice[]> {
    return this.adapter?.listOutputDevices ? await this.adapter.listOutputDevices() : [];
  }

  async setInputDevice(deviceId: string | null): Promise<void> {
    if (this.adapter?.setInputDevice) {
      await this.adapter.setInputDevice(deviceId);
    }
    const changed = this._inputDeviceId !== deviceId;
    this._inputDeviceId = deviceId;
    if (changed) this.emitChange();
  }

  async setOutputDevice(deviceId: string | null): Promise<void> {
    if (this.adapter?.setOutputDevice) {
      await this.adapter.setOutputDevice(deviceId);
    }
    const changed = this._outputDeviceId !== deviceId;
    this._outputDeviceId = deviceId;
    if (changed) this.emitChange();
  }

  setParticipantMuted(sessionId: string, muted: boolean): void {
    if (muted) {
      const added = !this.mutedParticipants.has(sessionId);
      this.mutedParticipants.add(sessionId);
      const cleared = this._participantLevels.delete(sessionId);
      if (added || cleared) this.emitChange();
    } else {
      if (this.mutedParticipants.delete(sessionId)) this.emitChange();
    }
  }

  isParticipantMuted(sessionId: string): boolean {
    return this.mutedParticipants.has(sessionId);
  }

  async setEchoCancellation(enabled: boolean): Promise<void> {
    this._echoCancellation = enabled;
    await this.adapter?.setEchoCancellation?.(enabled);
  }

  setProcessor(processor: AudioProcessor | null): void {
    this.adapter?.setProcessor?.(processor);
  }

  async setSource(source: AudioSource | null): Promise<void> {
    if (!source) {
      if (this.pendingCapture?.kind === "source") this.cancelCapture();
      this.adapter?.stopSource();
      const changed = this._sourceEnabled;
      this._sourceEnabled = false;
      if (changed) this.emitChange();
      await this.maybeUnpublish();
      return;
    }
    this.micWanted = false;
    await this.startCapture("source", source.frameSamples, source);
  }

  private startCapture(kind: "mic" | "source", frameSamples: number, source?: AudioSource): Promise<void> {
    const gen = ++this.captureGen;
    const done = this.runCapture(gen, kind, frameSamples, source).finally(() => {
      if (gen === this.captureGen) this.pendingCapture = undefined;
    });
    // `runCapture` runs synchronously up to its first `await`, so this is set before it can finish.
    this.pendingCapture = { kind, done };
    return done;
  }

  /** A newer capture, `setMic(false)`, a lost grant or `leave()` bumps `captureGen` and wins. */
  private async runCapture(
    gen: number,
    kind: "mic" | "source",
    frameSamples: number,
    source?: AudioSource,
  ): Promise<void> {
    if (!this.adapter) throw new Error("No audio adapter configured");
    this.adapter.unlock(this._outputMuted);
    this.peer.pauseAudioClock();
    if (kind === "mic") {
      this.adapter.stopSource();
      if (this._sourceEnabled) {
        this._sourceEnabled = false;
        this.emitChange();
      }
    } else {
      this.adapter.stopMic();
      if (this._micEnabled) {
        this._micEnabled = false;
        this.emitChange();
      }
    }
    await this.ensurePublished();
    if (gen !== this.captureGen) return this.unpublishAbandoned();
    const onOpus = (frame: Uint8Array) => {
      this.peer.sendAudioFrame(frame, frameSamples);
    };
    const isMuted = () => this.peer.isMuted;
    const onError = (msg: string) => {
      this.reportError(new Error(msg));
    };
    try {
      if (kind === "mic") {
        await this.adapter.startMic(onOpus, isMuted, onError);
        if (gen !== this.captureGen) return await this.unpublishAbandoned();
        this._micEnabled = true;
      } else {
        await this.adapter.startSource(source!, onOpus, isMuted, onError);
        if (gen !== this.captureGen) return await this.unpublishAbandoned();
        this._sourceEnabled = true;
      }
      this.emitChange();
    } catch (err) {
      if (gen !== this.captureGen) return this.unpublishAbandoned();
      if (kind === "mic") {
        this.adapter.stopMic();
        this._micEnabled = false;
      } else {
        this.adapter.stopSource();
        this._sourceEnabled = false;
      }
      this.emitChange();
      await this.maybeUnpublish().catch(() => {});
      throw err;
    }
  }

  async setTone(enabled: boolean, source?: AudioSource): Promise<void> {
    if (!enabled) {
      await this.setSource(null);
      return;
    }
    const next = source ?? this.cfg.toneSource?.();
    if (!next) throw new Error("No tone source configured");
    await this.setSource(next);
  }

  /** @internal */
  invalidate(): void {
    this._stateCache = undefined;
  }

  /** @internal */
  pruneParticipants(activeSessions: ReadonlySet<string>): void {
    let changed = false;
    for (const sid of this._participantLevels.keys()) {
      if (!activeSessions.has(sid)) {
        this._participantLevels.delete(sid);
        changed = true;
      }
    }
    for (const [ssrc, sid] of this.ssrcToSession.entries()) {
      if (!activeSessions.has(sid)) {
        this.ssrcToSession.delete(ssrc);
        this.nackTrackers.delete(ssrc);
        changed = true;
      }
    }
    for (const k of [...this.rxSeqDedup.keys()]) {
      const firstColon = k.indexOf(":");
      const prefix = firstColon > 0 ? k.slice(0, firstColon) : k;
      if (prefix !== "pid" && !activeSessions.has(prefix)) {
        this.rxSeqDedup.delete(k);
      }
    }
    for (const [trackId, st] of this.rxTrackStats.entries()) {
      if (st.sessionId && !activeSessions.has(st.sessionId)) {
        this.rxTrackStats.delete(trackId);
        this.peer.removeRxStats(trackId);
      }
    }
    if (changed) this.invalidate();
  }

  /** @internal */
  resetRxForNewSession(): void {
    this.ssrcToSession.clear();
    this.rxSeqDedup.clear();
    this.rxTrackStats.clear();
    this.nackTrackers.clear();
    this._participantLevels.clear();
    this.adapter?.reset();
    this.invalidate();
  }

  /** @internal */
  prepareJoin(): void {
    this.clearStatsNotifyTimer();
    this.lastStatsNotifyAt = 0;
    this._rxPackets = 0;
    this._packetsRecovered = 0;
    this._rxDuplicatesDropped = 0;
    this.ssrcToSession.clear();
    this.rxSeqDedup.clear();
    this.rxTrackStats.clear();
    this.nackTrackers.clear();
    const changed = this._participantLevels.size > 0 || this._levels.rx !== 0 || this._levels.tx !== 0;
    this._participantLevels.clear();
    this._levels = { rx: 0, tx: 0 };
    this.adapter?.unlock(this._outputMuted);
    this.adapter?.setOutputMuted(this._outputMuted);
    this.adapter?.reset();
    if (changed) this.emitChange();
    else this.invalidate();
  }

  /** @internal */
  onJoined(): void {
    this.joined = true;
    this.startWantedMic();
  }

  /** @internal */
  stopLocal(): void {
    this.joined = false;
    if (this.stopLocalState()) this.emitChange();
  }

  /** @internal */
  dispose(): void {
    this.joined = false;
    this.clearStatsNotifyTimer();
    this.stopLocalState();
    this.unsubAudioLevels?.();
    this.unsubAudioLevels = undefined;
    this.unsubParticipantLevel?.();
    this.unsubParticipantLevel = undefined;
    this.unsubFrame();
    this.unsubGrants();
    this.unsubClosed();
    this.mutedParticipants.clear();
    this.levelListeners.clear();
    this.frameListeners.clear();
    this.invalidate();
    this.adapter?.close();
  }

  private scheduleStatsNotify(): void {
    const now = Date.now();
    if (this._rxPackets === 1 || now - this.lastStatsNotifyAt >= 250) {
      this.clearStatsNotifyTimer();
      this.lastStatsNotifyAt = now;
      this.emitChange();
      return;
    }
    if (this.statsNotifyTimer === undefined) {
      this.statsNotifyTimer = setTimeout(() => {
        this.statsNotifyTimer = undefined;
        this.lastStatsNotifyAt = Date.now();
        this.emitChange();
      }, 250);
    }
  }

  private clearStatsNotifyTimer(): void {
    if (this.statsNotifyTimer !== undefined) {
      clearTimeout(this.statsNotifyTimer);
      this.statsNotifyTimer = undefined;
    }
  }

  private emitChange(): void {
    this._stateCache = undefined;
    this.onChange?.();
  }

  private stopLocalState(): boolean {
    this.cancelCapture();
    this.clearStatsNotifyTimer();
    this.adapter?.stopMic();
    this.adapter?.stopSource();
    this.adapter?.reset();
    const changed =
      this._micEnabled ||
      this._sourceEnabled ||
      this._participantLevels.size > 0 ||
      this._levels.rx !== 0 ||
      this._levels.tx !== 0;
    this.ssrcToSession.clear();
    this.rxSeqDedup.clear();
    this.rxTrackStats.clear();
    this.nackTrackers.clear();
    this._packetsRecovered = 0;
    this._rxDuplicatesDropped = 0;
    this._participantLevels.clear();
    this._levels = { rx: 0, tx: 0 };
    this._micEnabled = false;
    this._sourceEnabled = false;
    this._published = false;
    if (changed) this.invalidate();
    return changed;
  }

  private resolvePrimaryMediaInfo(frame: InboundAudioFrame): {
    primarySsrc: number;
    primaryPt: number;
  } {
    let primarySsrc = 0;
    if (frame.route.receiverId !== 0) {
      const it = this.peer.inboundTracks().find((x) => x.receiverId === frame.route.receiverId);
      if (it?.ssrc) primarySsrc = it.ssrc >>> 0;
    }
    const track = frame.participant?.tracks?.find((t) => t.trackId === frame.route.trackId);
    if (primarySsrc === 0 && track) {
      const layer = track.layers[frame.route.layerIndex] ?? track.layers[0];
      if (layer?.ssrc) primarySsrc = layer.ssrc >>> 0;
    }
    let primaryPt = 0;
    if (track) {
      for (const enc of track.encodings) {
        if (enc.payloadType !== 0 && (enc.codec === frame.route.codec || primaryPt === 0)) {
          primaryPt = enc.payloadType & 0x7f;
          if (enc.codec === frame.route.codec) break;
        }
      }
    }
    return { primarySsrc, primaryPt };
  }

  private deliverAudioFrame(
    frame: InboundAudioFrame,
    primarySsrc: number,
    isRecovered: boolean,
  ): void {
    const sid = frame.participant?.sessionId;
    this._rxPackets++;
    const ssrc = primarySsrc >>> 0;
    if (sid) {
      this.ssrcToSession.set(ssrc, sid);
    }
    const trackId = frame.route.receiverId || ssrc || frame.route.trackId || 1;
    let st = this.rxTrackStats.get(trackId);
    if (!st) {
      if (this.rxTrackStats.size >= 64) {
        const oldest = this.rxTrackStats.keys().next().value;
        if (oldest !== undefined) {
          this.rxTrackStats.delete(oldest);
          this.peer.removeRxStats(oldest);
        }
      }
      st = {
        trackId,
        sourceEpoch: this.nextSourceEpoch++,
        ssrc,
        sessionId: sid ?? "",
        packetsReceived: 0,
        packetsRecovered: 0,
        hasSeq: false,
        baseExtSeq: 0,
        maxExtSeq: 0,
      };
      this.rxTrackStats.set(trackId, st);
    } else if (sid && !st.sessionId) {
      st.sessionId = sid;
    }
    st.ssrc = ssrc;
    const seq = frame.packet.sequenceNumber & 0xffff;
    if (!st.hasSeq) {
      st.hasSeq = true;
      st.baseExtSeq = seq;
      st.maxExtSeq = seq;
      st.packetsReceived = 1;
      st.packetsRecovered = isRecovered ? 1 : 0;
    } else {
      const curLow = st.maxExtSeq & 0xffff;
      let delta = (seq - curLow) | 0;
      if (delta > 32767) delta -= 65536;
      else if (delta < -32768) delta += 65536;
      if (delta > 3000 || delta < -3000) {
        st.baseExtSeq = seq;
        st.maxExtSeq = seq;
        st.packetsReceived = 1;
        st.packetsRecovered = isRecovered ? 1 : 0;
      } else {
        const ext = st.maxExtSeq + delta;
        if (ext > st.maxExtSeq) st.maxExtSeq = ext;
        if (ext < st.baseExtSeq) st.baseExtSeq = ext;
        st.packetsReceived++;
        if (isRecovered) st.packetsRecovered++;
      }
    }
    const expected = st.maxExtSeq - st.baseExtSeq + 1;
    const packetsLost = Math.max(0, expected - st.packetsReceived);
    const hasPerTrackStats = typeof this.adapter?.trackStats === "function";
    if (!hasPerTrackStats && this.rxTrackStats.size === 2) {
      // Second speaker appeared on an adapter without per-SSRC trackStats():
      // switch prior speaker away from aggregate stats() so speakers stay independent.
      for (const prev of this.rxTrackStats.values()) {
        if (prev.trackId !== st.trackId) {
          const prevExp = prev.maxExtSeq - prev.baseExtSeq + 1;
          this.peer.recordRxStats({
            trackId: prev.trackId,
            sourceEpoch: prev.sourceEpoch,
            playedMs: prev.packetsReceived * 20,
            concealedMs: 0,
            underruns: 0,
            bufferMs: 60,
            packetsLost: Math.max(0, prevExp - prev.packetsReceived),
            packetsRecovered: prev.packetsRecovered,
          });
        }
      }
    }
    const s = hasPerTrackStats
      ? this.adapter!.trackStats!(ssrc)
      : this.rxTrackStats.size === 1
        ? this.adapter?.stats()
        : undefined;
    const playedMs = s ? s.playedMs : st.packetsReceived * 20;
    const underruns = s?.underruns ?? 0;
    const bufferMs = s?.bufferMs ?? 60;
    const concealedMs = Math.min(playedMs, underruns * 3);
    this.peer.recordRxStats({
      trackId: st.trackId,
      sourceEpoch: st.sourceEpoch,
      playedMs,
      concealedMs,
      underruns,
      bufferMs,
      packetsLost,
      packetsRecovered: st.packetsRecovered,
    });
    this.adapter?.decode(frame);
    this.scheduleStatsNotify();
    const outFrame: InboundAudioFrame = isRecovered ? { ...frame, isRecovered: true } : frame;
    for (const fn of this.frameListeners) fn(outFrame);
  }

  private getOrCreateNackTracker(ssrc: number): NackTracker {
    let tracker = this.nackTrackers.get(ssrc);
    if (!tracker) {
      if (this.nackTrackers.size >= 64) {
        const oldest = this.nackTrackers.keys().next().value;
        if (oldest !== undefined) this.nackTrackers.delete(oldest);
      }
      tracker = new NackTracker();
      this.nackTrackers.set(ssrc, tracker);
    }
    return tracker;
  }

  private recordRedNack(
    tracker: NackTracker,
    ssrc: number,
    primarySeq: number,
    blocks: readonly { seq: number; isRecovered: boolean }[],
  ): void {
    tracker.recordSeq(primarySeq);
    for (const b of blocks) {
      if (b.isRecovered) {
        tracker.markReceived(b.seq & 0xffff);
        this.peer.markSeqRecovered(ssrc, b.seq);
      }
    }
    const missing = tracker.collect();
    if (missing.length === 0) return;
    const compound = encodeNackCompound(this.peer.audioSsrc, ssrc, missing);
    if (compound.length > 0) {
      this.peer.client.sendRTCP(compound);
    }
  }

  private trackInboundGap(primarySsrc: number, seq: number): void {
    const ssrc = primarySsrc >>> 0;
    if (ssrc === 0) return;
    const tracker = this.getOrCreateNackTracker(ssrc);
    const missing = tracker.record(seq);
    if (missing.length === 0) return;
    const compound = encodeNackCompound(this.peer.audioSsrc, ssrc, missing);
    if (compound.length > 0) {
      this.peer.client.sendRTCP(compound);
    }
  }

  private allowRxSeq(key: string, seq: number): boolean {
    const st = this.rxSeqDedup.get(key);
    if (!st) {
      if (this.rxSeqDedup.size >= 256) {
        const oldest = this.rxSeqDedup.keys().next().value;
        if (oldest !== undefined) this.rxSeqDedup.delete(oldest);
      }
      this.rxSeqDedup.set(key, newSeqWindow(seq));
      return true;
    }
    return recordSeq(st, seq) !== undefined;
  }

  private async ensurePublished(): Promise<void> {
    if (this._published) return;
    await this.peer.publishAudio({
      dtx: this.cfg.dtx ?? false,
      red: this.cfg.red ?? true,
      rtx: this.cfg.rtx ?? true,
      ...this.cfg.publishOptions,
    });
    this._published = true;
  }

  private async unpublishAbandoned(): Promise<void> {
    if (this.pendingCapture || this._micEnabled || this._sourceEnabled) return;
    this.adapter?.stopMic();
    this.adapter?.stopSource();
    await this.maybeUnpublish().catch(() => {});
  }

  private async maybeUnpublish(): Promise<void> {
    if (!this._published || this._micEnabled || this._sourceEnabled) return;
    this._published = false;
    await this.peer.unpublishAudio();
  }
}

function deriveQuality(
  state: ClientState,
  rxPackets: number,
  sequenceGaps: number,
  underruns: number,
): ConnectionQuality {
  if (state === ClientState.Handover || state === ClientState.Reconnecting) {
    return "poor";
  }
  if (state !== ClientState.Attached || rxPackets === 0) {
    return "unknown";
  }
  const gapRate = sequenceGaps / (rxPackets + sequenceGaps);
  if (gapRate >= 0.08 || underruns >= 10) return "poor";
  if (gapRate >= 0.03 || underruns >= 3) return "fair";
  if (gapRate >= 0.01 || underruns >= 1) return "good";
  return "excellent";
}

/**
 * High-level, audio-first, video-ready call facade over `PiccoloPeer` and `PiccoloClient`.
 *
 * Keeps call lifecycle, identity/state, unified custom signaling (`send`, `onEvent`, `on`),
 * and `networkChanged()` on `PiccoloCall`, while scoping all audio controls to `call.audio`.
 * Full low-level access remains available via `call.peer`, `call.client`, and `call.audio.adapter`.
 */
export class PiccoloCall {
  readonly peer: PiccoloPeer;
  readonly audio: PiccoloAudioController;

  private readonly watcherFactory?: (client: PiccoloClient) => NetworkWatcherLike;
  private watcher: NetworkWatcherLike | undefined;
  private _transport: TransportKind | undefined;
  private lastSessionId = "";
  private _stateCache: PiccoloCallState | undefined;
  private qualityBaselineUnderruns = 0;
  private readonly qualityWindow: Array<{ at: number; underruns: number }> = [];
  private readonly stateListeners = new Set<(state: PiccoloCallState) => void>();
  private readonly errorListeners = new Set<(ev: { type: "error"; error: Error }) => void>();
  private readonly customHandlers = new Map<string, Set<(payload: unknown, raw: Uint8Array, reliable: boolean) => void>>();
  private readonly unsubStateChanged: () => void;
  private readonly unsubAttached: () => void;
  private readonly unsubStateUpdated: () => void;
  private readonly unsubSessionUpdate: () => void;
  private readonly unsubCustomEvent: () => void;
  private readonly unsubClosed: () => void;

  constructor(config: PiccoloCallConfig) {
    const { auth, audio, networkWatcher, ...peerCfg } = config;
    this.peer = new PiccoloPeer({
      ...peerCfg,
      tokens: normalizeAuth(auth),
      onTargetBitrate: (bps) => {
        audio?.adapter?.setTargetBitrate?.(bps);
        peerCfg.onTargetBitrate?.(bps);
      },
    });
    audio?.adapter?.setTargetBitrate?.(this.peer.recommendedBitrateBps);
    this.audio = new PiccoloAudioController(
      this.peer,
      audio ?? {},
      (error) => {
        const ev = { type: "error" as const, error };
        for (const fn of this.errorListeners) fn(ev);
      },
      () => this.notifyState(),
    );

    if (networkWatcher) {
      this.watcherFactory =
        typeof networkWatcher === "function" ? networkWatcher : () => networkWatcher;
    }

    this.unsubStateChanged = this.peer.on("state_changed", () => {
      this.notifyState();
    });

    this.unsubAttached = this.peer.on("attached", (ev) => {
      if (this.lastSessionId !== "" && ev.info.sessionId !== this.lastSessionId) {
        this.audio.resetRxForNewSession();
      }
      this.lastSessionId = ev.info.sessionId;
      this._transport = ev.info.transport;
      this.audio.invalidate();
      this.notifyState();
    });

    this.unsubStateUpdated = this.peer.on("state_updated", (ev) => {
      const active = new Set<string>();
      for (const p of ev.snapshot.participants) {
        if (p.sessionId) active.add(p.sessionId);
      }
      this.audio.pruneParticipants(active);
      this.notifyState();
    });

    this.unsubSessionUpdate = this.peer.on("session_update", () => {
      this.audio.invalidate();
      this.notifyState();
    });

    this.unsubCustomEvent = this.peer.on("custom_event", (ev) => {
      const set = this.customHandlers.get(ev.event.name);
      if (!set || set.size === 0) return;
      const parsed = tryParseJson(ev.event.data);
      for (const fn of set) fn(parsed, ev.event.data, ev.reliable);
    });

    this.unsubClosed = this.peer.on("closed", () => {
      this.watcher?.stop();
      this.watcher = undefined;
      this.audio.invalidate();
      this.notifyState();
    });
  }

  get client(): PiccoloClient {
    return this.peer.client;
  }

  get connection(): ClientState {
    return this.peer.state;
  }

  get state(): PiccoloCallState {
    if (!this._stateCache) {
      this._stateCache = Object.freeze({
        connection: this.peer.state,
        transport: this._transport,
        sessionId: this.peer.sessionId,
        selfParticipantId: this.peer.selfParticipantId,
        generation: this.peer.generation,
        participants: this.peer.snapshot().participants,
        grants: this.peer.grants ? Object.freeze({ ...this.peer.grants }) : undefined,
        stats: Object.freeze(this.stats),
        audio: this.audio.state,
      });
    }
    return this._stateCache;
  }

  subscribe(listener: (state: PiccoloCallState) => void): () => void {
    this.stateListeners.add(listener);
    return () => {
      this.stateListeners.delete(listener);
    };
  }

  private notifyState(): void {
    this._stateCache = undefined;
    if (this.stateListeners.size === 0) return;
    const next = this.state;
    for (const fn of this.stateListeners) fn(next);
  }

  get sessionId(): string {
    return this.peer.sessionId;
  }

  get selfParticipantId(): number {
    return this.peer.selfParticipantId;
  }

  get generation(): number {
    return this.peer.generation;
  }

  get grants(): CallGrants | undefined {
    return this.peer.grants;
  }

  get participants(): readonly ParticipantView[] {
    return this.peer.snapshot().participants;
  }

  private windowedUnderruns(total: number, now = Date.now()): number {
    const last = this.qualityWindow[this.qualityWindow.length - 1];
    if (total < this.qualityBaselineUnderruns || (last && total < last.underruns)) {
      this.qualityWindow.length = 0;
      this.qualityBaselineUnderruns = 0;
    }
    if (this.qualityWindow.length === 0) {
      this.qualityWindow.push({ at: now, underruns: total });
    } else if (total !== this.qualityWindow[this.qualityWindow.length - 1]!.underruns) {
      this.qualityWindow.push({ at: now, underruns: total });
      if (this.qualityWindow.length > 128) {
        this.qualityBaselineUnderruns = this.qualityWindow.shift()!.underruns;
      }
    }
    const cutoff = now - 10_000;
    while (this.qualityWindow.length > 0 && this.qualityWindow[0]!.at < cutoff) {
      this.qualityBaselineUnderruns = this.qualityWindow.shift()!.underruns;
    }
    return Math.max(0, total - this.qualityBaselineUnderruns);
  }

  get stats(): CallStatsSnapshot {
    const state = this.peer.state;
    const rxPackets = this.audio.rxPackets;
    const { sequenceGaps, duplicatesDropped } = this.audio.continuity;
    const { playedMs, underruns, bufferMs } = this.audio.stats;
    return {
      state,
      transport: this._transport,
      generation: this.peer.generation,
      playedMs,
      underruns,
      bufferMs,
      rxPackets,
      sequenceGaps,
      duplicatesDropped,
      quality: deriveQuality(state, rxPackets, sequenceGaps, this.windowedUnderruns(underruns)),
    };
  }

  snapshot(): CallSnapshot {
    return this.peer.snapshot();
  }

  on(type: "participants", handler: (list: readonly ParticipantView[]) => void): () => void;
  on<K extends CallEvent["type"]>(
    type: K,
    handler: (ev: Extract<CallEvent, { type: K }>) => void,
  ): () => void;
  on(
    type: CallEvent["type"] | "participants",
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    handler: (arg: any) => void,
  ): () => void {
    if (type === "participants") {
      return this.peer.on("state_updated", (ev) => handler(ev.snapshot.participants));
    }
    if (type === "error") {
      const fn = handler as (ev: { type: "error"; error: Error }) => void;
      this.errorListeners.add(fn);
      const unsubPeer = this.peer.on("error", fn);
      return () => {
        this.errorListeners.delete(fn);
        unsubPeer();
      };
    }
    return this.peer.on(type, handler);
  }

  onEvent<T = unknown>(
    name: string,
    handler: (payload: T, raw: Uint8Array, reliable: boolean) => void,
  ): () => void {
    let set = this.customHandlers.get(name);
    if (!set) {
      set = new Set();
      this.customHandlers.set(name, set);
    }
    const wrapped = handler as (payload: unknown, raw: Uint8Array, reliable: boolean) => void;
    set.add(wrapped);
    return () => {
      set.delete(wrapped);
      if (set.size === 0) this.customHandlers.delete(name);
    };
  }

  onGrantsChanged(handler: (grants: CallGrants) => void): () => void {
    return this.peer.onGrantsChanged(handler);
  }

  onRemoteMute(handler: (mute: RemoteMute) => void): () => void {
    return this.peer.onRemoteMute(handler);
  }

  send(name: string, payload?: CustomEventPayload, opts?: { reliable?: true }): Promise<void>;
  send(name: string, payload: CustomEventPayload | undefined, opts: { reliable: false }): boolean;
  send(
    name: string,
    payload?: CustomEventPayload,
    opts?: { reliable?: boolean },
  ): Promise<void> | boolean {
    const bytes = encodePayload(payload);
    if (opts?.reliable === false) {
      return this.peer.sendUnreliableEvent(name, bytes);
    }
    return this.peer.sendEvent(name, bytes);
  }

  async join(): Promise<AttachedInfo> {
    this.qualityWindow.length = 0;
    this.qualityBaselineUnderruns = 0;
    this.lastSessionId = "";
    this.audio.prepareJoin();
    if (this.watcherFactory && !this.watcher) {
      this.watcher = this.watcherFactory(this.peer.client);
      this.watcher.start();
    }
    try {
      const info = await this.peer.join();
      this.audio.onJoined();
      return info;
    } catch (err) {
      this.watcher?.stop();
      this.watcher = undefined;
      throw err;
    }
  }

  networkChanged(): Promise<void> {
    return this.peer.networkChanged();
  }

  async leave(): Promise<void> {
    this.qualityWindow.length = 0;
    this.qualityBaselineUnderruns = 0;
    this.lastSessionId = "";
    this.audio.stopLocal();
    this.watcher?.stop();
    this.watcher = undefined;
    await this.peer.leave();
  }

  close(): void {
    this.watcher?.stop();
    this.watcher = undefined;
    this.lastSessionId = "";
    this.unsubStateChanged();
    this.unsubAttached();
    this.unsubStateUpdated();
    this.unsubSessionUpdate();
    this.unsubCustomEvent();
    this.unsubClosed();
    this.customHandlers.clear();
    this.errorListeners.clear();
    this.stateListeners.clear();
    this.audio.dispose();
    this.peer.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.leave();
    this.close();
  }
}
