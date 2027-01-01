import { PiccoloError } from "./errors.ts";
import { sameHost } from "./policy.ts";
import {
  loadCoreWasm,
  WasmSignalEngine,
  type CoreWasmExports,
  type WasmSignalCommand,
  type WasmSignalEvent,
} from "./wasm-core.ts";
import { decodeBase64, loadRawWasmInstance, type WasmSource } from "./wasm-media.ts";
import {
  ClientState,
  CloseCode,
  CodecId,
  FLOW_EPHEMERAL,
  FLOW_RTCP,
  FLOW_RTP,
  FLOW_STATS,
  MAX_PENDING_EVENTS,
  MAX_TUNNEL_MEDIA_FRAME,
  TrackType,
  TransportKind,
  TransportMode,
  type AttachedInfo,
  type CallEvent,
  type CallGrants,
  type CallSnapshot,
  type CallStateDelta,
  type ClientDetails,
  type Connector,
  type InboundTrack,
  type MediaSink,
  type ParticipantView,
  type ResolvedMediaRoute,
  type SessionUpdate,
  type StatsReport,
  type TokenProvider,
  type Track,
  type TrackRoute,
  type TrackSubscription,
  type TransportLink,
} from "./types.ts";
import { decodeUvarint } from "./wire.ts";

export interface PiccoloClientConfig {
  url: string;
  callCid: string;
  connector: Connector;
  tokens: TokenProvider;
  unifiedSessionId?: string;
  clientDetails?: ClientDetails;
  codecs?: CodecId[];
  includeMetadata?: boolean;
  e2ee?: boolean;
  allowCrossHostMigrate?: boolean;
  allowMigrate?: (url: string) => boolean;
  attachTimeoutMs?: number;
  reconnectBackoffMs?: number;
  maxBackoffMs?: number;
  maxRetries?: number;
  /** Bounded overlap keeping the previous media-capable link open during same-session handover (default 200ms, 0 disables, max 500ms). */
  handoverOverlapMs?: number;
  /** Optional custom `media-web` WASM source (`BufferSource`, `Module`, or streaming `Response`). */
  wasm?: WasmSource;
}

type EventType = CallEvent["type"];
type EventHandler<K extends EventType> = (event: Extract<CallEvent, { type: K }>) => void;

const textEncoder = new TextEncoder();

function toBytes(v: Uint8Array | string): Uint8Array {
  return typeof v === "string" ? textEncoder.encode(v) : v;
}

function nowMs(): number {
  return Math.floor(performance.now());
}

function randomSeed64(): bigint {
  const arr = new Uint32Array(2);
  crypto.getRandomValues(arr);
  return (BigInt(arr[0]!) | (BigInt(arr[1]!) << 32n)) || 1n;
}

function parseState(s: unknown): ClientState {
  switch (s) {
    case "connecting":
      return ClientState.Connecting;
    case "attached":
      return ClientState.Attached;
    case "handover":
      return ClientState.Handover;
    case "reconnecting":
      return ClientState.Reconnecting;
    case "closed":
      return ClientState.Closed;
    default:
      return ClientState.Idle;
  }
}

function parseTransportKind(s: unknown): TransportKind {
  if (s === "quic") return TransportKind.Quic;
  if (s === "tcp") return TransportKind.Tcp;
  return TransportKind.Ws;
}

function parseParticipant(raw: Record<string, unknown>): ParticipantView {
  const tracksRaw = Array.isArray(raw.tracks) ? raw.tracks : undefined;
  const tracks: Track[] | undefined = tracksRaw?.map((rt) => {
    const tr = rt as Record<string, unknown>;
    return {
      trackId: Number(tr.track_id ?? 0),
      trackType: Number(tr.track_type ?? 0) as TrackType,
      muted: Boolean(tr.muted),
      paused: Boolean(tr.paused),
      encodings: (Array.isArray(tr.encodings) ? tr.encodings : []).map((re) => {
        const e = re as Record<string, unknown>;
        return {
          codec: Number(e.codec ?? 0) as CodecId,
          payloadType: Number(e.payload_type ?? 0),
          rtxPayloadType: Number(e.rtx_payload_type ?? 0),
          redPayloadType: Number(e.red_payload_type ?? 0),
          clockRate: Number(e.clock_rate ?? 0),
          channels: Number(e.channels ?? 0),
          dtx: Boolean(e.dtx),
          ...(typeof e.fmtp === "string" ? { fmtp: e.fmtp } : {}),
        };
      }),
      layers: (Array.isArray(tr.layers) ? tr.layers : []).map((rl) => {
        const l = rl as Record<string, unknown>;
        return {
          ssrc: Number(l.ssrc ?? 0) >>> 0,
          rtxSsrc: Number(l.rtx_ssrc ?? 0) >>> 0,
          ...(typeof l.rid === "string" ? { rid: l.rid } : {}),
          width: Number(l.width ?? 0),
          height: Number(l.height ?? 0),
          fps: Number(l.fps ?? 0),
          maxBitrateBps: Number(l.max_bitrate_bps ?? 0),
          inactive: Boolean(l.inactive),
        };
      }),
    };
  });
  const mdRaw = raw.metadata as Record<string, unknown> | undefined;
  const metadata = mdRaw
    ? {
        name: String(mdRaw.name ?? ""),
        image: String(mdRaw.image ?? ""),
        roles: Array.isArray(mdRaw.roles) ? mdRaw.roles.map(String) : [],
        joinedAtOffsetSeconds: Number(mdRaw.joined_at_offset_seconds ?? 0),
        custom:
          typeof mdRaw.custom === "string"
            ? textEncoder.encode(mdRaw.custom)
            : typeof mdRaw.custom_b64 === "string"
              ? decodeBase64(mdRaw.custom_b64)
              : new Uint8Array(0),
      }
    : undefined;
  return {
    participantId: Number(raw.participant_id ?? 0),
    backstage: Boolean(raw.backstage),
    userId: String(raw.user_id ?? ""),
    sessionId: String(raw.session_id ?? ""),
    tracks,
    metadata,
  };
}

function isDroppable(ev: CallEvent): boolean {
  return ev.type === "custom_event" || ev.type === "state_updated";
}

function isWsTarget(url: string): boolean {
  return url.startsWith("ws://") || url.startsWith("wss://");
}

/**
 * Thin zero-dependency Signal v2 client backed by the unified `#![no_std]` Rust
 * `media-web` WASM `SignalEngine`. Preserves the full public `PiccoloClient` API
 * across browsers, Web Workers, and Node.js.
 */
export class PiccoloClient {
  private readonly cfg: PiccoloClientConfig;
  private wasmPromise: Promise<CoreWasmExports> | undefined;
  private eng: WasmSignalEngine | undefined;
  private readonly links = new Map<number, TransportLink>();
  private readonly dialAborts = new Map<number, AbortController>();
  private readonly tokenAborts = new Map<string, AbortController>();
  private readonly listeners = new Map<EventType, Set<(ev: never) => void>>();
  private readonly anyListeners = new Set<(ev: CallEvent) => void>();
  private readonly eventQueue: CallEvent[] = [];
  private readonly eventWaiters: Array<() => void> = [];
  private timer: ReturnType<typeof setTimeout> | undefined;
  private sink: MediaSink | undefined;

  private _state: ClientState = ClientState.Idle;
  private _sessionId = "";
  private _selfParticipantId = 0;
  private _closed = false;
  private _fullyClosed = false;
  private _snapshot: CallSnapshot = {
    epoch: 0,
    version: 0,
    truncated: false,
    total: 0,
    anonymous: 0,
    pins: [],
    participants: [],
  };
  private _inboundTracks = new Map<number, InboundTrack>();
  private readonly participantsById = new Map<number, ParticipantView>();
  private readonly ssrcToSession = new Map<number, string>();
  private readonly routeCache = new Map<number, ResolvedMediaRoute | null>();
  private _activeLinkId = 0;
  private drainingSessions = new Map<number, string>();
  private drainingSsrcSessions = new Map<number, string>();
  private lastErrorCode = "";
  private activeMediaSendOk: boolean | undefined;
  private pendingPublish: Track[] | undefined;
  private pendingSubscribe: TrackSubscription[] | undefined;
  private pendingHandoverPublish: Track[] | undefined;
  private pendingHandoverSubscribe: TrackSubscription[] | undefined;
  private pendingPath: { online: boolean; network: string } | undefined;
  private lastHandoverTarget = "";

  private joinWaiter:
    | { resolve: (info: AttachedInfo) => void; reject: (err: Error) => void }
    | undefined;
  private joining = false;
  private joinTimer: ReturnType<typeof setTimeout> | undefined;
  private closedEmitted = false;

  constructor(config: PiccoloClientConfig) {
    if (config.e2ee) {
      throw new PiccoloError("e2ee_unsupported", "SFrame E2EE is not supported by PiccoloClient");
    }
    this.cfg = config;
    void loadRawWasmInstance(config.wasm);
  }

  get state(): ClientState {
    return this._state;
  }
  get generation(): number {
    return this.eng?.generation ?? 0;
  }
  get sessionId(): string {
    return this._sessionId;
  }
  get selfParticipantId(): number {
    return this._selfParticipantId;
  }
  get mediaCapable(): boolean {
    const lnk = this.activeLink();
    return lnk ? lnk.mediaCapable : (this.eng?.mediaCapable ?? false);
  }
  get transport(): TransportKind | undefined {
    return this.activeLink()?.transport ?? this.eng?.activeTransport;
  }
  get usesDatagrams(): boolean {
    return this.activeLink()?.usesDatagrams ?? false;
  }
  get maxDatagramSize(): number {
    return this.activeLink()?.maxDatagramSize ?? 0;
  }
  get url(): string {
    return this.eng?.url || this.cfg.url;
  }

  cursor(): { epoch: number; version: number } {
    return { epoch: this._snapshot.epoch, version: this._snapshot.version };
  }

  setMediaSink(sink: MediaSink | undefined): void {
    this.sink = sink;
  }

  on<K extends EventType>(type: K, handler: EventHandler<K>): () => void {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(handler as (ev: never) => void);
    return () => {
      set?.delete(handler as (ev: never) => void);
    };
  }

  onAny(handler: (ev: CallEvent) => void): () => void {
    this.anyListeners.add(handler);
    return () => {
      this.anyListeners.delete(handler);
    };
  }

  events(): AsyncIterable<CallEvent> {
    const self = this;
    return {
      [Symbol.asyncIterator](): AsyncIterator<CallEvent> {
        return {
          async next(): Promise<IteratorResult<CallEvent>> {
            while (self.eventQueue.length === 0) {
              if (self._closed) return { done: true, value: undefined };
              await new Promise<void>((r) => self.eventWaiters.push(r));
            }
            return { done: false, value: self.eventQueue.shift()! };
          },
        };
      },
    };
  }

  private activeLink(): TransportLink | undefined {
    return this._activeLinkId ? this.links.get(this._activeLinkId) : undefined;
  }

  async ensureCoreWasm(): Promise<CoreWasmExports> {
    if (!this.wasmPromise) this.wasmPromise = loadCoreWasm(this.cfg.wasm);
    return this.wasmPromise;
  }

  private async ensureEngine(): Promise<WasmSignalEngine> {
    if (this._closed) throw new PiccoloError("closed", "client is closed");
    if (this.eng) return this.eng;
    const ex = await this.ensureCoreWasm();
    if (this._closed) throw new PiccoloError("closed", "client is closed");
    if (this.eng) return this.eng;

    const eng = new WasmSignalEngine(ex, {
      url: this.cfg.url,
      callCid: this.cfg.callCid,
      ...(this.cfg.unifiedSessionId ? { unifiedSessionId: this.cfg.unifiedSessionId } : {}),
      transportMode: isWsTarget(this.cfg.url) ? TransportMode.Ws : TransportMode.Auto,
      includeMetadata: this.cfg.includeMetadata ?? true,
      e2ee: false,
      allowCrossHostMigrate:
        Boolean(this.cfg.allowCrossHostMigrate) || Boolean(this.cfg.allowMigrate),
      hasTokenProvider: true,
      wantsStateSnapshots: false,
      wantsStateDeltas: true,
      reconnectBackoffMs: this.cfg.reconnectBackoffMs ?? 100,
      maxBackoffMs: this.cfg.maxBackoffMs ?? 5_000,
      maxRetries: this.cfg.maxRetries ?? 10,
      attachTimeoutMs: this.cfg.attachTimeoutMs ?? 10_000,
      tokenTimeoutMs: 10_000,
      handoverOverlapMs: Math.min(500, Math.max(0, this.cfg.handoverOverlapMs ?? 200)),
      jitterSeed: randomSeed64(),
      hostSelectsTransport: true,
      codecs: this.cfg.codecs ?? [CodecId.Opus],
    });
    this.eng = eng;
    if (this.pendingPath) {
      eng.networkPath(this.pendingPath.online, this.pendingPath.network, nowMs());
      this.pendingPath = undefined;
    }
    if (this.pendingPublish) {
      eng.publish(this.pendingPublish);
      this.pendingPublish = undefined;
    }
    if (this.pendingSubscribe) {
      eng.subscribe(this.pendingSubscribe);
      this.pendingSubscribe = undefined;
    }
    return eng;
  }

  async join(): Promise<AttachedInfo> {
    if (this._closed) {
      throw new PiccoloError("closed", "client is closed");
    }
    if (this._state !== ClientState.Idle || this.joining) {
      throw new PiccoloError("invalid_state", "client not idle");
    }
    this.joining = true;
    let eng: WasmSignalEngine;
    try {
      eng = await this.ensureEngine();
    } catch (err) {
      this.joining = false;
      throw err;
    }
    if (this._closed) {
      this.joining = false;
      throw new PiccoloError("closed", "client is closed");
    }
    return new Promise<AttachedInfo>((resolve, reject) => {
      this.joinWaiter = { resolve, reject };
      const timeoutMs = (this.cfg.attachTimeoutMs ?? 0) > 0 ? this.cfg.attachTimeoutMs! : 10_000;
      this.joinTimer = setTimeout(() => {
        this.joinTimer = undefined;
        if (!this.joinWaiter) return;
        const w = this.joinWaiter;
        this.joinWaiter = undefined;
        this.joining = false;
        this._fullyClosed = true;
        this.teardownResources(true);
        this.emitClosedOnce(CloseCode.Unavailable);
        w.reject(new PiccoloError("timeout", "attach timed out"));
      }, timeoutMs);
      const rc = eng.join(undefined, nowMs());
      if (rc !== 0) {
        this.clearJoinTimer();
        this.joining = false;
        this.joinWaiter = undefined;
        reject(
          rc === -2
            ? new PiccoloError("closed", "client is closed")
            : new PiccoloError("invalid_state", "join failed"),
        );
        return;
      }
      this.drainAll();
    });
  }

  async publish(tracks: Track[] | undefined): Promise<void> {
    const list = tracks ?? [];
    if (!this.eng) {
      this.pendingPublish = list;
      return;
    }
    if (this._state === ClientState.Handover || this.eng.state === ClientState.Handover) {
      this.pendingHandoverPublish = list;
      return;
    }
    if (this.eng.publish(list) !== 0) {
      throw new PiccoloError("invalid_argument", "invalid publish track list");
    }
    this.drainAll();
  }

  async subscribe(subscriptions: TrackSubscription[]): Promise<void> {
    if (!this.eng) {
      this.pendingSubscribe = subscriptions;
      return;
    }
    if (this._state === ClientState.Handover || this.eng.state === ClientState.Handover) {
      this.pendingHandoverSubscribe = subscriptions;
      return;
    }
    if (this.eng.subscribe(subscriptions) !== 0) {
      throw new PiccoloError("invalid_argument", "invalid subscription list");
    }
    this.drainAll();
  }

  async sendEvent(name: string, data: Uint8Array): Promise<void> {
    if (!this.eng) throw new PiccoloError("invalid_state", "client not joined");
    if (this.eng.sendEvent(name, data, true) !== 0) {
      throw new PiccoloError("invalid_argument", "sendEvent rejected");
    }
    this.drainAll();
  }

  sendUnreliableEvent(name: string, data: Uint8Array): boolean {
    if (!this.eng) return false;
    const ok = this.eng.sendEvent(name, data, false) === 0;
    if (!ok) return false;
    this.activeMediaSendOk = false;
    this.drainCommands();
    const sent = this.activeMediaSendOk;
    this.activeMediaSendOk = undefined;
    return sent;
  }

  sendRTP(packet: Uint8Array): boolean {
    if (this._state === ClientState.Attached && this.links.size === 1) {
      const link = this.activeLink();
      if (!link || !link.mediaCapable || packet.byteLength === 0) return false;
      if (!link.usesDatagrams && packet.byteLength > MAX_TUNNEL_MEDIA_FRAME) return false;
      return link.sendRTP(packet);
    }
    if (!this.eng) return false;
    const ok = this.eng.sendRtp(packet);
    if (!ok) return false;
    this.activeMediaSendOk = false;
    this.drainCommands();
    const sent = this.activeMediaSendOk;
    this.activeMediaSendOk = undefined;
    return sent;
  }

  sendRTCP(packet: Uint8Array): boolean {
    if (this._state === ClientState.Attached && this.links.size === 1) {
      const link = this.activeLink();
      if (!link || !link.mediaCapable || packet.byteLength === 0) return false;
      if (!link.usesDatagrams && packet.byteLength > MAX_TUNNEL_MEDIA_FRAME) return false;
      return link.sendRTCP(packet);
    }
    if (!this.eng) return false;
    const ok = this.eng.sendRtcp(packet);
    if (!ok) return false;
    this.activeMediaSendOk = false;
    this.drainCommands();
    const sent = this.activeMediaSendOk;
    this.activeMediaSendOk = undefined;
    return sent;
  }

  sendStats(report: StatsReport): boolean {
    if (!this.eng) return false;
    const rc = this.eng.sendStats(report);
    if (rc !== 0) return false;
    this.activeMediaSendOk = false;
    this.drainCommands();
    const sent = this.activeMediaSendOk;
    this.activeMediaSendOk = undefined;
    return sent;
  }

  async networkChanged(): Promise<void> {
    if (!this.eng) return;
    this.eng.networkChanged(nowMs());
    this.drainAll();
  }

  networkPath(online: boolean, network = ""): void {
    if (!this.eng) {
      this.pendingPath = { online, network };
      return;
    }
    this.eng.networkPath(online, network, nowMs());
    this.drainAll();
  }

  async leave(finalStats?: StatsReport): Promise<void> {
    if (finalStats && this.eng) {
      this.eng.sendStats(finalStats);
      this.drainCommands();
    }
    if (this.eng && this._state !== ClientState.Closed) {
      this.eng.leave();
      this.drainAll();
    }
    this.close();
  }

  close(): void {
    if (this._fullyClosed) return;
    this._fullyClosed = true;
    this.teardownResources(true);
    this.emitClosedOnce(CloseCode.Leave);
  }

  private clearJoinTimer(): void {
    if (this.joinTimer !== undefined) {
      clearTimeout(this.joinTimer);
      this.joinTimer = undefined;
    }
  }

  private emitClosedOnce(code: CloseCode): void {
    if (this.closedEmitted) return;
    this.closedEmitted = true;
    this.dispatchEvent({ type: "closed", code });
  }

  private teardownResources(clearSnapshots: boolean): void {
    this._closed = true;
    this._state = ClientState.Closed;
    this.clearTimer();
    this.clearJoinTimer();
    this.joining = false;
    for (const ac of this.dialAborts.values()) ac.abort();
    this.dialAborts.clear();
    for (const ac of this.tokenAborts.values()) ac.abort();
    this.tokenAborts.clear();
    for (const l of this.links.values()) l.close();
    this.links.clear();
    if (this.joinWaiter) {
      const w = this.joinWaiter;
      this.joinWaiter = undefined;
      w.reject(new PiccoloError("closed", "client closed"));
    }
    this.eng?.dispose();
    this.eng = undefined;
    this._activeLinkId = 0;
    this.clearDrainingSessions();
    this.routeCache.clear();
    if (clearSnapshots) {
      this.participantsById.clear();
      this.ssrcToSession.clear();
    }
    this.wakeWaiters();
  }

  snapshot(): CallSnapshot {
    return this._snapshot;
  }

  participantById(pid: number): ParticipantView | undefined {
    return this.participantsById.get(pid);
  }

  participantBySession(sessionId: string): ParticipantView | undefined {
    return this._snapshot.participants.find((p) => p.sessionId === sessionId);
  }

  inboundTrack(receiverId: number): InboundTrack | undefined {
    return this._inboundTracks.get(receiverId);
  }

  inboundTracks(): InboundTrack[] {
    return [...this._inboundTracks.values()];
  }

  resolveSSRC(ssrc: number): TrackRoute | undefined {
    return this.eng?.resolveSsrcBasic(ssrc);
  }

  resolveSSRCMedia(ssrc: number, payloadType: number): ResolvedMediaRoute | undefined {
    if (!this.eng) return undefined;
    const s = ssrc >>> 0;
    const pt = payloadType & 0x7f;
    const key = s * 128 + pt;
    const cached = this.routeCache.get(key);
    if (cached !== undefined) return cached ?? undefined;
    const resolved = this.eng.resolveSsrc(s, pt);
    if (this.routeCache.size >= 1024) this.routeCache.clear();
    this.routeCache.set(key, resolved ?? null);
    return resolved;
  }

  publisherSessionFor(participantId: number, ssrc?: number): string | undefined {
    if (ssrc !== undefined) {
      const s = ssrc >>> 0;
      const activeSid = this.ssrcToSession.get(s);
      if (activeSid !== undefined) return activeSid || undefined;
      const drainingSid = this.drainingSsrcSessions.get(s);
      if (drainingSid !== undefined) return drainingSid || undefined;
      return (
        this.drainingSessions.get(participantId) ||
        this.participantsById.get(participantId)?.sessionId ||
        undefined
      );
    }
    return this.participantsById.get(participantId)?.sessionId || this.drainingSessions.get(participantId);
  }

  private rebuildParticipantIndexes(): void {
    this.participantsById.clear();
    this.ssrcToSession.clear();
    this.routeCache.clear();
    for (const p of this._snapshot.participants) {
      this.participantsById.set(p.participantId, p);
      if (!p.sessionId) continue;
      for (const tr of p.tracks ?? []) {
        for (const l of tr.layers) {
          if (l.ssrc) this.ssrcToSession.set(l.ssrc >>> 0, p.sessionId);
          if (l.rtxSsrc) this.ssrcToSession.set(l.rtxSsrc >>> 0, p.sessionId);
        }
      }
    }
    const inboundSorted = [...this._inboundTracks.values()].sort(
      (a, b) => a.receiverId - b.receiverId,
    );
    for (const it of inboundSorted) {
      const sid = this.participantsById.get(it.participantId)?.sessionId ?? "";
      if (it.ssrc) this.ssrcToSession.set(it.ssrc >>> 0, sid);
      if (it.rtxSsrc) this.ssrcToSession.set(it.rtxSsrc >>> 0, sid);
    }
  }

  private allowFreshJwt(targetUrl: string): boolean {
    return this.cfg.allowMigrate
      ? this.cfg.allowMigrate(targetUrl)
      : sameHost(this.cfg.url, targetUrl);
  }

  private clearDrainingSessions(): void {
    this.drainingSessions.clear();
    this.drainingSsrcSessions.clear();
  }

  private sendFlowToLink(link: TransportLink, linkId: number, flow: number, body: Uint8Array): void {
    let ok = false;
    if (flow === FLOW_RTP) ok = link.sendRTP(body);
    else if (flow === FLOW_RTCP) ok = link.sendRTCP(body);
    else if (flow === FLOW_STATS) ok = link.sendStats(body);
    else if (flow === FLOW_EPHEMERAL) ok = link.sendEphemeral(body);
    if (linkId === this.eng?.activeLinkId) {
      this.activeMediaSendOk = this.activeMediaSendOk === undefined ? ok : this.activeMediaSendOk || ok;
    }
  }

  private snapshotDrainingSessions(): void {
    this.clearDrainingSessions();
    for (const p of this._snapshot.participants) {
      if (!p.sessionId) continue;
      this.drainingSessions.set(p.participantId, p.sessionId);
      for (const tr of p.tracks ?? []) {
        for (const l of tr.layers) {
          if (l.ssrc) this.drainingSsrcSessions.set(l.ssrc >>> 0, p.sessionId);
          if (l.rtxSsrc) this.drainingSsrcSessions.set(l.rtxSsrc >>> 0, p.sessionId);
        }
      }
    }
    const inboundSorted = [...this._inboundTracks.values()].sort(
      (a, b) => a.receiverId - b.receiverId,
    );
    for (const it of inboundSorted) {
      const sid = this.drainingSessions.get(it.participantId) ?? "";
      if (it.ssrc) this.drainingSsrcSessions.set(it.ssrc >>> 0, sid);
      if (it.rtxSsrc) this.drainingSsrcSessions.set(it.rtxSsrc >>> 0, sid);
    }
  }

  private clearTimer(): void {
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
  }

  private scheduleTimer(): void {
    this.clearTimer();
    if (!this.eng || this._closed) return;
    const dl = this.eng.nextDeadlineMs();
    if (dl === undefined) return;
    const delay = Math.max(0, Math.min(60_000, dl - nowMs()));
    this.timer = setTimeout(() => {
      this.timer = undefined;
      if (!this.eng || this._closed) return;
      this.eng.pollTimers(nowMs());
      this.drainAll();
    }, delay);
  }

  private drainAll(): void {
    this.drainCommands();
    this.drainEvents();
    this._activeLinkId = this.eng?.activeLinkId ?? 0;
    this.scheduleTimer();
  }

  private drainCommands(): void {
    const eng = this.eng;
    if (!eng) return;
    for (;;) {
      const cmd = eng.pollCommand();
      if (!cmd) break;
      this.handleCommand(cmd);
    }
    this._activeLinkId = eng.activeLinkId;
  }

  private handleCommand(cmd: WasmSignalCommand): void {
    switch (cmd.kind) {
      case "dial": {
        if (this.eng?.state === ClientState.Handover) {
          this.lastHandoverTarget = cmd.url;
        }
        if (
          this.cfg.allowMigrate &&
          !sameHost(cmd.url, this.cfg.url) &&
          !this.cfg.allowMigrate(cmd.url)
        ) {
          this.eng?.onLinkFailed(cmd.linkId, CloseCode.Forbidden, nowMs());
          return;
        }
        const ac = new AbortController();
        this.dialAborts.set(cmd.linkId, ac);
        this.cfg.connector.connect(cmd.url, ac.signal).then(
          (link) => {
            this.dialAborts.delete(cmd.linkId);
            if (ac.signal.aborted || this._closed || !this.eng) {
              link.close();
              return;
            }
            this.links.set(cmd.linkId, link);
            link.onFrame = (frame) => {
              if (!this.eng || this._closed) return;
              this.eng.onLinkMessage(cmd.linkId, frame, nowMs());
              this.drainAll();
            };
            link.onUniFrame = (frame) => {
              if (!this.eng || this._closed) return;
              this.eng.onLinkUniFrame(cmd.linkId, frame, nowMs());
              this.drainAll();
            };
            link.onRTP = (pkt) => {
              if (this._closed) return;
              if (
                this._state === ClientState.Attached &&
                cmd.linkId === this._activeLinkId &&
                this.links.size === 1 &&
                this.drainingSessions.size === 0 &&
                this.timer === undefined
              ) {
                if (
                  !link.mediaCapable ||
                  pkt.byteLength < 12 ||
                  (pkt[0]! >> 6) !== 2 ||
                  (!link.usesDatagrams && pkt.byteLength > MAX_TUNNEL_MEDIA_FRAME)
                ) {
                  return;
                }
                this.sink?.onRTP?.(pkt);
                return;
              }
              if (!this.eng) return;
              const res = this.eng.onFlow(cmd.linkId, FLOW_RTP, pkt, nowMs());
              this.drainAll();
              if (res.kind === 1) this.sink?.onRTP?.(pkt);
            };
            link.onRTCP = (pkt) => {
              if (this._closed || cmd.linkId !== this._activeLinkId || !link.mediaCapable) return;
              if (this.eng && (this._state !== ClientState.Attached || this.timer !== undefined)) {
                const res = this.eng.onFlow(cmd.linkId, FLOW_RTCP, pkt, nowMs());
                this.drainAll();
                if (res.kind === 2) this.sink?.onRTCP?.(pkt);
                return;
              }
              if (pkt.byteLength < 8 || (pkt[0]! >> 6) !== 2) return;
              this.sink?.onRTCP?.(pkt);
            };
            link.onStats = (frame) => {
              if (this._closed || cmd.linkId !== this._activeLinkId || !this.eng) return;
              const res = this.eng.onFlow(cmd.linkId, FLOW_STATS, frame, nowMs());
              this.drainAll();
              if (res.stats) this.sink?.onStats?.(res.stats);
            };
            link.onEphemeral = (frame) => {
              if (this._closed || cmd.linkId !== this._activeLinkId || !this.eng) return;
              this.sink?.onEphemeral?.(frame);
              const res = this.eng.onFlow(cmd.linkId, FLOW_EPHEMERAL, frame, nowMs());
              if (res.event) {
                this.dispatchEvent({
                  type: "custom_event",
                  event: res.event,
                  reliable: false,
                });
              }
              this.drainAll();
            };
            link.onClose = () => {
              this.links.delete(cmd.linkId);
              if (cmd.linkId !== this.eng?.activeLinkId) {
                this.clearDrainingSessions();
                this.routeCache.clear();
              }
              if (!this.eng || this._closed) return;
              this.eng.onLinkFailed(cmd.linkId, CloseCode.Unavailable, nowMs());
              this.drainAll();
            };
            this.eng.onLinkConnectedWithTransport(cmd.linkId, link.transport, nowMs());
            this.drainAll();
          },
          () => {
            this.dialAborts.delete(cmd.linkId);
            if (ac.signal.aborted || this._closed || !this.eng) return;
            this.eng.onLinkFailed(cmd.linkId, CloseCode.Unavailable, nowMs());
            this.drainAll();
          },
        );
        return;
      }
      case "send_stream": {
        const link = this.links.get(cmd.linkId);
        if (!link) return;
        let payload = cmd.bytes;
        if (cmd.transport !== TransportKind.Ws) {
          const dec = decodeUvarint(payload, 0);
          if (dec.kind === "complete") {
            const len = Number(dec.value);
            if (dec.consumed + len <= payload.length) {
              payload = payload.subarray(dec.consumed, dec.consumed + len);
            }
          }
        }
        if (payload.byteLength > 0 && payload[0]! < 0x08) {
          this.sendFlowToLink(link, cmd.linkId, payload[0]!, payload.subarray(1));
          return;
        }
        void link.sendFrame(payload).catch(() => {});
        return;
      }
      case "send_uni_stream": {
        const link = this.links.get(cmd.linkId);
        if (!link) return;
        if (link.sendUniFrame) {
          void link.sendUniFrame(cmd.bytes).catch(() => {});
        } else {
          void link.sendFrame(cmd.bytes).catch(() => {});
        }
        return;
      }
      case "send_datagram": {
        const link = this.links.get(cmd.linkId);
        if (!link || cmd.bytes.byteLength === 0) return;
        this.sendFlowToLink(link, cmd.linkId, cmd.bytes[0]!, cmd.bytes.subarray(1));
        return;
      }
      case "close_link": {
        const ac = this.dialAborts.get(cmd.linkId);
        if (ac) {
          this.dialAborts.delete(cmd.linkId);
          ac.abort();
        }
        const link = this.links.get(cmd.linkId);
        if (link) {
          this.links.delete(cmd.linkId);
          this.routeCache.clear();
          if (cmd.linkId !== this.eng?.activeLinkId) {
            this.clearDrainingSessions();
          }
          link.onClose = undefined;
          link.close();
        }
        return;
      }
      case "request_token": {
        if (
          cmd.reason === "handover_join" &&
          this.lastHandoverTarget &&
          !this.allowFreshJwt(this.lastHandoverTarget)
        ) {
          this.eng?.failToken(cmd.reqLo, cmd.reqHi, nowMs());
          return;
        }
        const key = `${cmd.reqHi}:${cmd.reqLo}`;
        const ac = new AbortController();
        this.tokenAborts.set(key, ac);
        Promise.resolve()
          .then(() => this.cfg.tokens(ac.signal))
          .then(
            (tok) => {
              this.tokenAborts.delete(key);
              if (ac.signal.aborted || this._closed || !this.eng) return;
              this.eng.supplyToken(cmd.reqLo, cmd.reqHi, toBytes(tok), nowMs());
              this.drainAll();
            },
            (err) => {
              this.tokenAborts.delete(key);
              if (ac.signal.aborted || this._closed || !this.eng) return;
              this.dispatchEvent({
                type: "error",
                error:
                  err instanceof Error
                    ? err
                    : new PiccoloError("transport", "token provider failed"),
              });
              this.eng.failToken(cmd.reqLo, cmd.reqHi, nowMs());
              this.drainAll();
            },
          );
        return;
      }
    }
  }

  private drainEvents(): void {
    const eng = this.eng;
    if (!eng) return;
    for (;;) {
      const raw = eng.pollEvent();
      if (!raw) break;
      const ev = this.convertEvent(raw);
      if (ev) this.dispatchEvent(ev);
    }
    if (this._closed && this.eng) {
      this.teardownResources(false);
    }
  }

  private convertEvent(raw: WasmSignalEvent): CallEvent | undefined {
    if (raw.kind === "custom_event") {
      return {
        type: "custom_event",
        event: { name: raw.name, data: raw.data },
        reliable: true,
      };
    }
    const p = raw.payload;
    switch (p.type) {
      case "state_changed": {
        const from = parseState(p.from);
        const to = parseState(p.to);
        this._state = to;
        if (from === ClientState.Handover && to !== ClientState.Handover) {
          this.lastHandoverTarget = "";
        }
        if (to === ClientState.Attached) {
          this.flushPendingHandoverMutations();
        }
        return { type: "state_changed", from, to };
      }
      case "attached": {
        const nextSid = String(p.session_id ?? "");
        const nextEpoch = Number(p.epoch ?? 0);
        const epochChanged =
          nextEpoch !== 0 && this._snapshot.epoch !== 0 && nextEpoch !== this._snapshot.epoch;
        const sessionChanged =
          this._sessionId !== "" && nextSid !== "" && nextSid !== this._sessionId;
        if (this._sessionId && nextSid === this._sessionId) {
          this.snapshotDrainingSessions();
        } else {
          this.clearDrainingSessions();
        }
        if (epochChanged) {
          this._snapshot = {
            epoch: nextEpoch,
            version: 0,
            truncated: false,
            total: 0,
            anonymous: 0,
            pins: [],
            participants: [],
          };
          this._inboundTracks.clear();
          this.rebuildParticipantIndexes();
        } else if (sessionChanged) {
          this._snapshot = {
            ...this._snapshot,
            ...(this._snapshot.epoch === 0 && nextEpoch !== 0 ? { epoch: nextEpoch } : {}),
            version: 0,
          };
          this._inboundTracks.clear();
          this.rebuildParticipantIndexes();
        } else {
          if (this._snapshot.epoch === 0 && nextEpoch !== 0) {
            this._snapshot = { ...this._snapshot, epoch: nextEpoch };
          }
          this.routeCache.clear();
        }
        this._sessionId = nextSid;
        this._selfParticipantId = Number(p.self_participant_id ?? 0);
        const suRaw = p.session_update as Record<string, unknown> | undefined;
        const info: AttachedInfo = {
          sessionId: this._sessionId,
          selfParticipantId: this._selfParticipantId,
          epoch: Number(p.epoch ?? 0),
          startedAtUnix: Number(p.started_at_unix ?? 0),
          e2eeEnabled: Boolean(p.e2ee_enabled),
          generation: Number(p.generation ?? 0),
          url: String(p.url ?? this.cfg.url),
          transport: parseTransportKind(p.transport),
          mediaCapable: Boolean(p.media_capable),
          sessionUpdate: suRaw ? this.parseSessionUpdate(suRaw, true) : undefined,
        };
        if (this.joinWaiter) {
          this.clearJoinTimer();
          this.joining = false;
          const w = this.joinWaiter;
          this.joinWaiter = undefined;
          w.resolve(info);
        }
        return { type: "attached", info };
      }
      case "state_snapshot":
      case "state_delta": {
        const isSnapshot = p.type === "state_snapshot" || Boolean(p.is_snapshot);
        const upsertedRaw = Array.isArray(p.participants)
          ? p.participants
          : Array.isArray(p.upserted)
            ? p.upserted
            : [];
        const upserted = upsertedRaw.map((x) => parseParticipant(x as Record<string, unknown>));
        const removed = Array.isArray(p.removed) ? p.removed.map(Number) : [];
        const pins = Array.isArray(p.pins) ? p.pins.map(Number) : [...this._snapshot.pins];
        const delta: CallStateDelta = {
          epoch: Number(p.epoch ?? 0),
          version: Number(p.version ?? 0),
          isSnapshot,
          truncated: Boolean(p.truncated),
          total: Number(p.total ?? 0),
          anonymous: Number(p.anonymous ?? 0),
          pinsChanged: Boolean(p.pins_changed ?? isSnapshot),
          pins,
          upserted,
          removed,
        };
        if (isSnapshot) {
          this._snapshot = {
            epoch: delta.epoch,
            version: delta.version,
            truncated: delta.truncated,
            total: delta.total,
            anonymous: delta.anonymous,
            pins: [...pins],
            participants: upserted,
          };
        } else {
          const byId = new Map<number, ParticipantView>();
          for (const pv of this._snapshot.participants) byId.set(pv.participantId, pv);
          for (const pid of removed) byId.delete(pid);
          for (const pv of upserted) byId.set(pv.participantId, pv);
          this._snapshot = {
            epoch: delta.epoch,
            version: delta.version,
            truncated: delta.truncated,
            total: delta.total,
            anonymous: delta.anonymous,
            pins: delta.pinsChanged ? [...pins] : this._snapshot.pins,
            participants: [...byId.values()],
          };
        }
        this.rebuildParticipantIndexes();
        return { type: "state_updated", delta, snapshot: this._snapshot };
      }
      case "session_update": {
        const update = this.parseSessionUpdate(p, true);
        return { type: "session_update", update };
      }
      case "closed": {
        const code = Number(p.code ?? 0) as CloseCode;
        this._state = ClientState.Closed;
        this._closed = true;
        this.clearTimer();
        if (this.joinWaiter) {
          this.clearJoinTimer();
          this.joining = false;
          const w = this.joinWaiter;
          this.joinWaiter = undefined;
          const isE2ee =
            code === CloseCode.E2eeRequired || this.lastErrorCode === "e2ee_unsupported";
          w.reject(
            new PiccoloError(
              isE2ee ? "e2ee_unsupported" : "closed",
              isE2ee
                ? "server requires e2ee which this client does not support"
                : `attach rejected with close code ${code}`,
              { closeCode: code },
            ),
          );
        }
        this.wakeWaiters();
        if (this.closedEmitted) return undefined;
        this.closedEmitted = true;
        return { type: "closed", code };
      }
      case "error": {
        const code = String(p.code ?? "transport");
        this.lastErrorCode = code;
        const msg = String(p.message ?? "signal error");
        return {
          type: "error",
          error: new PiccoloError(
            code === "e2ee_unsupported" ? "e2ee_unsupported" : "transport",
            msg,
          ),
        };
      }
      default:
        return undefined;
    }
  }

  private parseSessionUpdate(p: Record<string, unknown>, mutateInbound: boolean): SessionUpdate {
    const gRaw = p.grants as Record<string, unknown> | undefined;
    const grants: CallGrants | undefined = gRaw
      ? {
          canPublishAudio: Boolean(gRaw.can_publish_audio),
          canPublishVideo: Boolean(gRaw.can_publish_video),
          canScreenshare: Boolean(gRaw.can_screenshare),
        }
      : undefined;
    const publishOptions = Array.isArray(p.publish_options)
      ? p.publish_options.map((ro) => {
          const o = ro as Record<string, unknown>;
          return {
            trackId: Number(o.track_id ?? 0),
            trackType: Number(o.track_type ?? 0) as TrackType,
            codec: Number(o.codec ?? 0) as CodecId,
            maxBitrateBps: Number(o.max_bitrate_bps ?? 0),
            maxWidth: Number(o.max_width ?? 0),
            maxHeight: Number(o.max_height ?? 0),
            maxFps: Number(o.max_fps ?? 0),
            paused: Boolean(o.paused),
            layers: Array.isArray(o.layers)
              ? o.layers.map((rl) => {
                  const l = rl as Record<string, unknown>;
                  return {
                    rid: String(l.rid ?? ""),
                    active: Boolean(l.active),
                    maxBitrateBps: Number(l.max_bitrate_bps ?? 0),
                    scaleResolutionDownByBits: Number(l.scale_resolution_down_by_bits ?? 0),
                    scalabilityMode: String(l.scalability_mode ?? ""),
                  };
                })
              : [],
            degradationPreference: Number(o.degradation_preference ?? 0),
            audioBitrates: Array.isArray(o.audio_bitrates)
              ? o.audio_bitrates.map((ra) => {
                  const a = ra as Record<string, unknown>;
                  return {
                    profile: Number(a.profile ?? 0),
                    maxBitrateBps: Number(a.max_bitrate_bps ?? 0),
                  };
                })
              : [],
          };
        })
      : [];
    const mutes = Array.isArray(p.remote_mutes)
      ? p.remote_mutes.map((rm) => {
          const m = rm as Record<string, unknown>;
          return { trackId: Number(m.track_id ?? 0), reason: Number(m.reason ?? 0) };
        })
      : [];
    const itRaw = p.inbound_tracks as Record<string, unknown> | undefined;
    let inboundTracks: SessionUpdate["inboundTracks"];
    if (itRaw) {
      const parsedTracks: InboundTrack[] = [];
      const removedReceiverIds = Array.isArray(itRaw.removed_receiver_ids)
        ? itRaw.removed_receiver_ids.map(Number)
        : [];
      if (mutateInbound) {
        if (itRaw.is_snapshot) this._inboundTracks.clear();
        for (const id of removedReceiverIds) this._inboundTracks.delete(id);
      }
      if (Array.isArray(itRaw.tracks)) {
        for (const rt of itRaw.tracks) {
          const tr = rt as Record<string, unknown>;
          const receiverId = Number(tr.receiver_id ?? 0);
          if (receiverId === 0) continue;
          const participantId = Number(tr.participant_id ?? 0);
          const trackId = Number(tr.track_id ?? 0);
          if (participantId === 0 || trackId === 0) {
            if (mutateInbound) this._inboundTracks.delete(receiverId);
            continue;
          }
          const t: InboundTrack = {
            receiverId,
            participantId,
            trackId,
            paused: Boolean(tr.paused),
            ssrc: Number(tr.ssrc ?? 0) >>> 0,
            rtxSsrc: Number(tr.rtx_ssrc ?? 0) >>> 0,
          };
          parsedTracks.push(t);
          if (mutateInbound) this._inboundTracks.set(receiverId, t);
        }
      }
      if (mutateInbound) {
        this.rebuildParticipantIndexes();
      }
      inboundTracks = {
        isSnapshot: Boolean(itRaw.is_snapshot),
        tracks: parsedTracks,
        removedReceiverIds,
      };
    }
    const resumeTtlSeconds = Number(p.resume_ttl_seconds ?? 0);
    return {
      ...(grants ? { grants } : {}),
      publishOptions,
      remoteMutes: mutes,
      ...(inboundTracks ? { inboundTracks } : {}),
      ...(resumeTtlSeconds > 0 ? { resumeTtlSeconds } : {}),
    };
  }

  private dispatchEvent(ev: CallEvent): void {
    const set = this.listeners.get(ev.type);
    if (set) {
      for (const h of [...set]) (h as (e: CallEvent) => void)(ev);
    }
    for (const h of [...this.anyListeners]) h(ev);
    if (this.eventQueue.length >= MAX_PENDING_EVENTS) {
      if (isDroppable(ev)) return;
      const idx = this.eventQueue.findIndex(isDroppable);
      if (idx >= 0) this.eventQueue.splice(idx, 1);
      else this.eventQueue.shift();
    }
    this.eventQueue.push(ev);
    this.wakeWaiters();
  }

  private flushPendingHandoverMutations(): void {
    const pub = this.pendingHandoverPublish;
    const sub = this.pendingHandoverSubscribe;
    this.pendingHandoverPublish = undefined;
    this.pendingHandoverSubscribe = undefined;
    if (!this.eng || this._closed) return;
    if (pub !== undefined) {
      this.eng.publish(pub);
    }
    if (sub !== undefined) {
      this.eng.subscribe(sub);
    }
    if (pub !== undefined || sub !== undefined) {
      this.drainCommands();
    }
  }

  private wakeWaiters(): void {
    while (this.eventWaiters.length > 0) {
      this.eventWaiters.shift()!();
    }
  }
}
