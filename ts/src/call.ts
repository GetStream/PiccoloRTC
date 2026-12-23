import type { PiccoloClient } from "./client.ts";
import { PiccoloPeer, type PiccoloPeerConfig, type PublishAudioOptions } from "./peer.ts";
import type {
  AttachedInfo,
  CallEvent,
  CallGrants,
  CallSnapshot,
  InboundAudioFrame,
  ParticipantView,
  RemoteMute,
  TokenProvider,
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

export interface AudioAdapter {
  readonly supported: boolean;
  unlock(speakerEnabled?: boolean): void;
  setSpeaker(enabled: boolean): void;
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
  /** Default speaker output state (default `true`). */
  speaker?: boolean;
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
  private _micEnabled = false;
  private _sourceEnabled = false;
  private _speakerEnabled: boolean;
  private _published = false;
  private _rxPackets = 0;
  private readonly levelListeners = new Set<(levels: AudioLevels) => void>();
  private readonly frameListeners = new Set<(frame: InboundAudioFrame) => void>();
  private unsubAudioLevels?: () => void;
  private readonly unsubFrame: () => void;
  private readonly unsubGrants: () => void;
  private readonly unsubClosed: () => void;

  constructor(peer: PiccoloPeer, config: PiccoloCallAudioConfig) {
    this.peer = peer;
    this.cfg = config;
    this.adapter = config.adapter;
    this._speakerEnabled = config.speaker ?? true;

    if (this.adapter?.onLevels) {
      this.unsubAudioLevels = this.adapter.onLevels((levels) => {
        for (const fn of this.levelListeners) fn(levels);
      });
    }

    this.unsubFrame = this.peer.onAudioFrame((frame) => {
      this._rxPackets++;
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

  get speakerEnabled(): boolean {
    return this._speakerEnabled;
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

  setSpeaker(enabled: boolean): void {
    this._speakerEnabled = enabled;
    this.adapter?.unlock(enabled);
    this.adapter?.setSpeaker(enabled);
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
    this.adapter.unlock(this._speakerEnabled);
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
      this.cfg.onError?.(new Error(msg));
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
    this.adapter?.unlock(this._speakerEnabled);
    this.adapter?.setSpeaker(this._speakerEnabled);
    this.adapter?.reset();
  }

  /** @internal */
  stopLocal(): void {
    this.adapter?.stopMic();
    this.adapter?.stopSource();
    this.adapter?.reset();
    this._micEnabled = false;
    this._sourceEnabled = false;
    this._published = false;
  }

  /** @internal */
  dispose(): void {
    this.stopLocal();
    this.unsubAudioLevels?.();
    this.unsubAudioLevels = undefined;
    this.unsubFrame();
    this.unsubGrants();
    this.unsubClosed();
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
  private readonly customHandlers = new Map<string, Set<(payload: unknown, raw: Uint8Array, reliable: boolean) => void>>();
  private readonly unsubCustomEvent: () => void;
  private readonly unsubClosed: () => void;

  constructor(config: PiccoloCallConfig) {
    const { auth, audio, networkWatcher, ...peerCfg } = config;
    this.peer = new PiccoloPeer({
      ...peerCfg,
      tokens: normalizeAuth(auth),
    });
    this.audio = new PiccoloAudioController(this.peer, audio ?? {});

    if (networkWatcher) {
      this.watcherFactory =
        typeof networkWatcher === "function" ? networkWatcher : () => networkWatcher;
    }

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
    this.unsubCustomEvent();
    this.unsubClosed();
    this.customHandlers.clear();
    this.audio.dispose();
    this.peer.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.leave();
    this.close();
  }
}
