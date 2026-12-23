import type { PiccoloClient } from "./client.ts";
import { PiccoloPeer, type PiccoloPeerConfig, type PublishAudioOptions } from "./peer.ts";
import {
  ClientState,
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

export interface AudioAdapter {
  readonly supported: boolean;
  unlock(outputMuted?: boolean): void;
  setOutputMuted(muted: boolean): void;
  listInputDevices?(): Promise<AudioDevice[]>;
  listOutputDevices?(): Promise<AudioDevice[]>;
  setInputDevice?(deviceId: string | null): Promise<void>;
  setOutputDevice?(deviceId: string | null): Promise<void>;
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
  onLevels?(handler: (levels: AudioLevels) => void): () => void;
  onParticipantLevel?(handler: (ssrc: number, level: number) => void): () => void;
  reset(): void;
  close(): void;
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
  /** Default local output mute state (default `false`). */
  outputMuted?: boolean;
  /** Enable Opus DTX when publishing audio (default `true`). */
  dtx?: boolean;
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
  private _micEnabled = false;
  private _sourceEnabled = false;
  private _outputMuted: boolean;
  private _inputDeviceId: string | null = null;
  private _outputDeviceId: string | null = null;
  private _published = false;
  private _rxPackets = 0;
  private readonly mutedParticipants = new Set<string>();
  private readonly ssrcToSession = new Map<number, string>();
  private readonly _participantLevels = new Map<string, number>();
  private readonly levelListeners = new Set<(levels: AudioLevels) => void>();
  private readonly frameListeners = new Set<(frame: InboundAudioFrame) => void>();
  private unsubAudioLevels?: () => void;
  private unsubParticipantLevel?: () => void;
  private readonly unsubFrame: () => void;
  private readonly unsubGrants: () => void;
  private readonly unsubClosed: () => void;

  constructor(
    peer: PiccoloPeer,
    config: PiccoloCallAudioConfig,
    onLocalError?: (error: Error) => void,
  ) {
    this.peer = peer;
    this.cfg = config;
    this.onLocalError = onLocalError;
    this.adapter = config.adapter;
    this._outputMuted = config.outputMuted ?? false;

    if (this.adapter?.onLevels) {
      this.unsubAudioLevels = this.adapter.onLevels((levels) => {
        for (const fn of this.levelListeners) fn(levels);
      });
    }

    if (this.adapter?.onParticipantLevel) {
      this.unsubParticipantLevel = this.adapter.onParticipantLevel((ssrc, level) => {
        const sid = this.ssrcToSession.get(ssrc >>> 0);
        if (!sid || this.mutedParticipants.has(sid)) return;
        if (level <= 0) {
          this._participantLevels.delete(sid);
        } else {
          this._participantLevels.set(sid, level);
        }
      });
    }

    this.unsubFrame = this.peer.onAudioFrame((frame) => {
      const sid = frame.participant?.sessionId;
      if (sid && this.mutedParticipants.has(sid)) {
        return;
      }
      this._rxPackets++;
      if (sid) {
        this.ssrcToSession.set(frame.packet.ssrc >>> 0, sid);
      }
      const s = this.adapter?.stats();
      this.peer.recordRxStats({
        trackId: frame.route.trackId || 1,
        sourceEpoch: 1,
        playedMs: s?.playedMs || this._rxPackets * 20,
        concealedMs: 0,
        underruns: s?.underruns ?? 0,
        bufferMs: s?.bufferMs ?? 60,
        packetsLost: 0,
        packetsRecovered: 0,
      });
      this.adapter?.decode(frame);
      for (const fn of this.frameListeners) fn(frame);
    });

    this.unsubGrants = this.peer.onGrantsChanged((g) => {
      if (!g.canPublishAudio && (this._micEnabled || this._sourceEnabled)) {
        this.stopLocal();
      }
    });

    this.unsubClosed = this.peer.on("closed", () => {
      this.stopLocal();
    });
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
    const out: string[] = [];
    for (const [sid, level] of this._participantLevels) {
      if (level > 5) out.push(sid);
    }
    return out;
  }

  get rxPackets(): number {
    return this._rxPackets;
  }

  get continuity(): { duplicatesDropped: number; sequenceGaps: number } {
    return this.peer.continuity;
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
    if (!enabled) {
      this.adapter?.stopMic();
      this._micEnabled = false;
      await this.maybeUnpublish();
      return;
    }
    await this.startCapture("mic", 960);
  }

  async setMuted(muted: boolean): Promise<void> {
    await this.peer.setMuted(muted);
  }

  setOutputMuted(muted: boolean): void {
    this._outputMuted = muted;
    this.adapter?.unlock(muted);
    this.adapter?.setOutputMuted(muted);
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
    this._inputDeviceId = deviceId;
  }

  async setOutputDevice(deviceId: string | null): Promise<void> {
    if (this.adapter?.setOutputDevice) {
      await this.adapter.setOutputDevice(deviceId);
    }
    this._outputDeviceId = deviceId;
  }

  setParticipantMuted(sessionId: string, muted: boolean): void {
    if (muted) {
      this.mutedParticipants.add(sessionId);
      this._participantLevels.delete(sessionId);
    } else {
      this.mutedParticipants.delete(sessionId);
    }
  }

  isParticipantMuted(sessionId: string): boolean {
    return this.mutedParticipants.has(sessionId);
  }

  async setSource(source: AudioSource | null): Promise<void> {
    if (!source) {
      this.adapter?.stopSource();
      this._sourceEnabled = false;
      await this.maybeUnpublish();
      return;
    }
    await this.startCapture("source", source.frameSamples, source);
  }

  private async startCapture(
    kind: "mic" | "source",
    frameSamples: number,
    source?: AudioSource,
  ): Promise<void> {
    if (!this.adapter) throw new Error("No audio adapter configured");
    this.adapter.unlock(this._outputMuted);
    if (kind === "mic") {
      this.adapter.stopSource();
      this._sourceEnabled = false;
    } else {
      this.adapter.stopMic();
      this._micEnabled = false;
    }
    await this.ensurePublished();
    const onOpus = (frame: Uint8Array) => {
      this.peer.sendAudioFrame(frame, frameSamples);
    };
    const isMuted = () => this.peer.isMuted;
    const onError = (msg: string) => {
      const err = new Error(msg);
      this.cfg.onError?.(err);
      this.onLocalError?.(err);
    };
    try {
      if (kind === "mic") {
        await this.adapter.startMic(onOpus, isMuted, onError);
        this._micEnabled = true;
      } else {
        await this.adapter.startSource(source!, onOpus, isMuted, onError);
        this._sourceEnabled = true;
      }
    } catch (err) {
      if (kind === "mic") {
        this.adapter.stopMic();
        this._micEnabled = false;
      } else {
        this.adapter.stopSource();
        this._sourceEnabled = false;
      }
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
  prepareJoin(): void {
    this._rxPackets = 0;
    this.ssrcToSession.clear();
    this._participantLevels.clear();
    this.adapter?.unlock(this._outputMuted);
    this.adapter?.setOutputMuted(this._outputMuted);
    this.adapter?.reset();
  }

  /** @internal */
  stopLocal(): void {
    this.adapter?.stopMic();
    this.adapter?.stopSource();
    this.adapter?.reset();
    this.ssrcToSession.clear();
    this._participantLevels.clear();
    this._micEnabled = false;
    this._sourceEnabled = false;
    this._published = false;
  }

  /** @internal */
  dispose(): void {
    this.stopLocal();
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
    this.adapter?.close();
  }

  private async ensurePublished(): Promise<void> {
    if (this._published) return;
    await this.peer.publishAudio({
      dtx: this.cfg.dtx ?? true,
      ...this.cfg.publishOptions,
    });
    this._published = true;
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
  private watcher?: NetworkWatcherLike;
  private _transport: TransportKind | undefined;
  private readonly errorListeners = new Set<(ev: { type: "error"; error: Error }) => void>();
  private readonly customHandlers = new Map<string, Set<(payload: unknown, raw: Uint8Array, reliable: boolean) => void>>();
  private readonly unsubAttached: () => void;
  private readonly unsubCustomEvent: () => void;
  private readonly unsubClosed: () => void;

  constructor(config: PiccoloCallConfig) {
    const { auth, audio, networkWatcher, ...peerCfg } = config;
    this.peer = new PiccoloPeer({
      ...peerCfg,
      tokens: normalizeAuth(auth),
    });
    this.audio = new PiccoloAudioController(this.peer, audio ?? {}, (error) => {
      const ev = { type: "error" as const, error };
      for (const fn of this.errorListeners) fn(ev);
    });

    if (networkWatcher) {
      this.watcherFactory =
        typeof networkWatcher === "function" ? networkWatcher : () => networkWatcher;
    }

    this.unsubAttached = this.peer.on("attached", (ev) => {
      this._transport = ev.info.transport;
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
    });
  }

  get client(): PiccoloClient {
    return this.peer.client;
  }

  get state() {
    return this.peer.state;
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
      quality: deriveQuality(state, rxPackets, sequenceGaps, underruns),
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
    this.audio.prepareJoin();
    if (this.watcherFactory && !this.watcher) {
      this.watcher = this.watcherFactory(this.peer.client);
      this.watcher.start();
    }
    try {
      return await this.peer.join();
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
    this.audio.stopLocal();
    this.watcher?.stop();
    this.watcher = undefined;
    await this.peer.leave();
  }

  close(): void {
    this.watcher?.stop();
    this.watcher = undefined;
    this.unsubAttached();
    this.unsubCustomEvent();
    this.unsubClosed();
    this.customHandlers.clear();
    this.errorListeners.clear();
    this.audio.dispose();
    this.peer.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.leave();
    this.close();
  }
}
