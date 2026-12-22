import { actionForCloseCode, CloseAction, PiccoloError } from "./errors.ts";
import {
  isValidMigrateUrl,
  sameHost,
  SubscriptionTracker,
  validatePublishTracks,
} from "./policy.ts";
import { decodeEvent, encodeRequest } from "./proto.ts";
import { decodeStatsReport, encodeStatsReport } from "./qst1.ts";
import { CallStateStore, validateAttached } from "./state.ts";
import {
  ClientState,
  CloseCode,
  CodecId,
  FRAME_CLIENT_EVENT,
  FRAME_FRAGMENT,
  FRAME_SERVER_EVENT,
  MAX_CUSTOM_EVENT_SINGLE_DATA,
  MAX_PENDING_EVENTS,
  MAX_TUNNEL_FRAGMENT_PAYLOAD,
  MAX_UNI_STREAM_MESSAGE_BYTES,
  type Attached,
  type AttachedInfo,
  type CallEvent,
  type CallSnapshot,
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
import {
  decodeCustomEvent,
  encodeCustomEventFrame,
  encodeCustomEventPayload,
  splitWireFragments,
  WireFragmentAssembler,
} from "./wire.ts";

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
}

type EventType = CallEvent["type"];
type EventHandler<K extends EventType> = (event: Extract<CallEvent, { type: K }>) => void;

const DEFAULT_MIGRATE_DEADLINE_MS = 10_000;
const MAX_MIGRATE_DEADLINE_MS = 30_000;
const MIGRATE_RETRY_BASE_MS = 150;
const MIGRATE_RETRY_MAX_MS = 1_200;

const textEncoder = new TextEncoder();

function toBytes(v: Uint8Array | string): Uint8Array {
  return typeof v === "string" ? textEncoder.encode(v) : v;
}

function isDroppable(ev: CallEvent): boolean {
  return ev.type === "custom_event" || ev.type === "state_updated";
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted || ms <= 0) return Promise.resolve();
  return new Promise((resolve) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

interface PendingAttach {
  link: TransportLink;
  assembler: WireFragmentAssembler;
  generation: number;
  url: string;
  isResume: boolean;
  sentTracksRev: number;
  sentSubsRev: number;
  sentSubs: TrackSubscription[] | undefined;
  resolve: (info: AttachedInfo) => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

/**
 * Piccolo signaling + media client with a 6-state FSM, monotonic generation
 * fencing, 1-RTT Join/Resume, make-before-break Migrate/network handover,
 * 256 KiB reliable CustomEvents (uni-stream or `0x30` fragmentation), and
 * bounded event delivery.
 */
export class PiccoloClient {
  private readonly cfg: Required<
    Pick<
      PiccoloClientConfig,
      | "url"
      | "callCid"
      | "connector"
      | "tokens"
      | "includeMetadata"
      | "e2ee"
      | "allowCrossHostMigrate"
      | "attachTimeoutMs"
      | "reconnectBackoffMs"
      | "maxBackoffMs"
      | "maxRetries"
    >
  > &
    Pick<PiccoloClientConfig, "unifiedSessionId" | "clientDetails" | "allowMigrate"> & {
      codecs: CodecId[];
    };

  private readonly store = new CallStateStore();
  private readonly subs = new SubscriptionTracker();
  private readonly listeners = new Map<EventType, Set<(ev: CallEvent) => void>>();
  private readonly anyListeners = new Set<(ev: CallEvent) => void>();
  private readonly eventQueue: CallEvent[] = [];
  private readonly eventWaiters: Array<(res: IteratorResult<CallEvent>) => void> = [];
  private readonly lifeAbort = new AbortController();

  private _state: ClientState = ClientState.Idle;
  private activeUrl: string;
  private activeLink: TransportLink | undefined;
  private activeAssembler = new WireFragmentAssembler(MAX_UNI_STREAM_MESSAGE_BYTES, FRAME_SERVER_EVENT);
  private sink: MediaSink | undefined;
  private _generation = 0;
  private nextAttemptGen = 0;
  private resumeToken: Uint8Array | undefined;
  private localTracks: Track[] | undefined;
  private tracksSet = false;
  private tracksRev = 0;
  private subsRev = 0;
  private customMsgSeq = 0;
  private pendingAttach: PendingAttach | undefined;
  private handoverPromise: Promise<void> | undefined;
  private reconnecting = false;
  private lastNetworkChangedAt = 0;
  private terminalClosed = false;
  private fragChain: Promise<void> = Promise.resolve();

  constructor(config: PiccoloClientConfig) {
    if (config.e2ee) {
      throw new PiccoloError("e2ee_unsupported", "SFrame E2EE is not supported by PiccoloClient");
    }
    this.cfg = {
      url: config.url,
      callCid: config.callCid,
      connector: config.connector,
      tokens: config.tokens,
      unifiedSessionId: config.unifiedSessionId,
      clientDetails: config.clientDetails,
      codecs: config.codecs ?? [CodecId.Opus],
      includeMetadata: config.includeMetadata ?? true,
      e2ee: false,
      allowCrossHostMigrate: config.allowCrossHostMigrate ?? true,
      allowMigrate: config.allowMigrate,
      attachTimeoutMs: config.attachTimeoutMs ?? 10_000,
      reconnectBackoffMs: config.reconnectBackoffMs ?? 100,
      maxBackoffMs: config.maxBackoffMs ?? 5_000,
      maxRetries: config.maxRetries ?? 10,
    };
    this.activeUrl = config.url;
  }

  get state(): ClientState {
    return this._state;
  }

  get generation(): number {
    return this._generation;
  }

  get sessionId(): string {
    return this.store.sessionId;
  }

  get selfParticipantId(): number {
    return this.store.selfParticipantId;
  }

  get mediaCapable(): boolean {
    return this.activeLink?.mediaCapable === true && this._state !== ClientState.Closed;
  }

  get maxDatagramSize(): number {
    return this.activeLink?.maxDatagramSize ?? 0;
  }

  get url(): string {
    return this.activeUrl;
  }

  cursor(): { epoch: number; version: number } {
    return this.store.cursor();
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
    const fn = handler as (ev: CallEvent) => void;
    set.add(fn);
    return () => set.delete(fn);
  }

  onAny(handler: (ev: CallEvent) => void): () => void {
    this.anyListeners.add(handler);
    return () => this.anyListeners.delete(handler);
  }

  /** Bounded `AsyncIterable` of call events; drops oldest custom/state events under pressure. */
  events(): AsyncIterable<CallEvent> {
    return {
      [Symbol.asyncIterator]: (): AsyncIterator<CallEvent> => ({
        next: (): Promise<IteratorResult<CallEvent>> => {
          const queued = this.eventQueue.shift();
          if (queued) return Promise.resolve({ value: queued, done: false });
          if (this.terminalClosed) return Promise.resolve({ value: undefined, done: true });
          return new Promise((resolve) => this.eventWaiters.push(resolve));
        },
      }),
    };
  }

  async join(): Promise<AttachedInfo> {
    if (this._state !== ClientState.Idle) {
      throw new PiccoloError("invalid_state", `cannot join from state "${this._state}"`);
    }
    this.transition(ClientState.Connecting);
    try {
      const token = toBytes(await this.cfg.tokens(this.lifeAbort.signal));
      return await this.dialAndAttach({
        targetUrl: this.activeUrl,
        isResume: false,
        token,
        isHandover: false,
      });
    } catch (err) {
      if (this._state !== ClientState.Closed) {
        const code = err instanceof PiccoloError && err.closeCode !== undefined
          ? err.closeCode
          : CloseCode.Unavailable;
        this.finishClosed(code);
      }
      throw err;
    }
  }

  async publish(tracks: Track[] | undefined): Promise<void> {
    this.ensureMutableState();
    const list = tracks ?? [];
    validatePublishTracks(list);
    this.localTracks = list.map((t) => ({ ...t }));
    this.tracksSet = true;
    this.tracksRev++;
    const link = this.activeLink;
    if (!link || this._state === ClientState.Handover || this._state === ClientState.Reconnecting) {
      return;
    }
    await link.sendFrame(encodeRequest({ type: "publish", tracks: this.localTracks }));
  }

  async subscribe(subscriptions: TrackSubscription[]): Promise<void> {
    this.ensureMutableState();
    this.subs.set(subscriptions);
    this.subsRev++;
    const link = this.activeLink;
    if (!link || this._state === ClientState.Handover || this._state === ClientState.Reconnecting) {
      return;
    }
    const resolved = this.subs.resolveForAttach(this.store) ?? [];
    this.subs.markSent(resolved);
    await link.sendFrame(encodeRequest({ type: "subscribe", subscriptions: resolved }));
  }

  /** Send a reliable `CustomEvent` (single frame <= 4 KiB, uni-stream on QUIC, `0x30` fragments on TCP/WSS). */
  async sendEvent(name: string, data: Uint8Array): Promise<void> {
    this.ensureAttachedOrHandover();
    const link = this.activeLink;
    if (!link) throw new PiccoloError("invalid_state", "no active link");
    const raw = encodeCustomEventFrame(FRAME_CLIENT_EVENT, name, data);
    if (data.length <= MAX_CUSTOM_EVENT_SINGLE_DATA) {
      await link.sendFrame(raw);
      return;
    }
    if (link.usesDatagrams && link.sendUniFrame) {
      await link.sendUniFrame(raw);
      return;
    }
    // Serialize `0x30` fragment sequences per link so chunks stay ordered.
    const sendTask = this.fragChain.then(async () => {
      if (this.activeLink !== link || this._state === ClientState.Closed) {
        throw new PiccoloError("closed", "link changed during fragmented send");
      }
      const frags = splitWireFragments(raw, () => {
        this.customMsgSeq = (this.customMsgSeq + 1) >>> 0;
        if (this.customMsgSeq === 0) this.customMsgSeq = 1;
        return this.customMsgSeq;
      }, MAX_TUNNEL_FRAGMENT_PAYLOAD);
      for (const f of frags) {
        await link.sendFrame(f);
      }
    });
    this.fragChain = sendTask.catch(() => {});
    await sendTask;
  }

  /** Send an unreliable `CustomEvent` (<= 1100 B, no chunking). */
  sendUnreliableEvent(name: string, data: Uint8Array): boolean {
    const link = this.activeLink;
    if (!link || this._state === ClientState.Closed) return false;
    try {
      const payload = encodeCustomEventPayload(name, data, false);
      return link.sendEphemeral(payload);
    } catch {
      return false;
    }
  }

  sendRTP(packet: Uint8Array): boolean {
    return this.activeLink?.sendRTP(packet) ?? false;
  }

  sendRTCP(packet: Uint8Array): boolean {
    return this.activeLink?.sendRTCP(packet) ?? false;
  }

  sendStats(report: StatsReport): void {
    const link = this.activeLink;
    if (!link || this._state === ClientState.Closed) {
      throw new PiccoloError("closed", "client closed");
    }
    const frame = encodeStatsReport(report);
    if (!link.sendStats(frame)) {
      throw new PiccoloError("transport", "stats frame dropped");
    }
  }

  /** Trigger a coalesced make-before-break handover (e.g. Wi-Fi <-> cellular switch). */
  async networkChanged(): Promise<void> {
    if (this._state === ClientState.Closed || this._state === ClientState.Idle) return;
    const now = Date.now();
    if (now - this.lastNetworkChangedAt < 200) return;
    this.lastNetworkChangedAt = now;
    if (this._state === ClientState.Attached && this.resumeToken) {
      await this.performHandover(this.activeUrl, this.resumeToken, DEFAULT_MIGRATE_DEADLINE_MS, true);
    }
  }

  async leave(finalStats?: StatsReport): Promise<void> {
    if (this._state === ClientState.Closed) return;
    const link = this.activeLink;
    if (link && finalStats) {
      try {
        link.sendStats(encodeStatsReport({ ...finalStats, isFinal: true }));
      } catch {
        // best-effort final stats
      }
    }
    if (link) {
      try {
        await link.sendFrame(encodeRequest({ type: "close", code: CloseCode.Leave }));
      } catch {
        // ignore write failure during close
      }
    }
    this.finishClosed(CloseCode.Leave);
  }

  close(): void {
    this.finishClosed(CloseCode.Leave);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.leave();
  }

  snapshot(): CallSnapshot {
    return this.store.snapshot();
  }

  participantById(pid: number): ParticipantView | undefined {
    return this.store.participantById(pid);
  }

  participantBySession(sessionId: string): ParticipantView | undefined {
    return this.store.participantBySession(sessionId);
  }

  inboundTrack(receiverId: number): InboundTrack | undefined {
    return this.store.inboundTrack(receiverId);
  }

  inboundTracks(): InboundTrack[] {
    return this.store.inboundTracks();
  }

  resolveSSRC(ssrc: number): TrackRoute | undefined {
    return this.store.resolveSSRC(ssrc);
  }

  resolveSSRCMedia(ssrc: number, payloadType: number): ResolvedMediaRoute | undefined {
    return this.store.resolveSSRCMedia(ssrc, payloadType);
  }

  private ensureMutableState(): void {
    if (this._state === ClientState.Closed) {
      throw new PiccoloError("closed", "client is closed");
    }
    if (this._state === ClientState.Idle) {
      throw new PiccoloError("invalid_state", "client has not joined");
    }
  }

  private ensureAttachedOrHandover(): void {
    this.ensureMutableState();
    if (
      this._state !== ClientState.Attached &&
      this._state !== ClientState.Handover &&
      this._state !== ClientState.Reconnecting
    ) {
      throw new PiccoloError("invalid_state", `operation invalid in state "${this._state}"`);
    }
  }

  private async dialAndAttach(opts: {
    targetUrl: string;
    isResume: boolean;
    token: Uint8Array;
    isHandover: boolean;
  }): Promise<AttachedInfo> {
    // Guard against u32 generation wrap by starting a fresh cold Join session.
    let isResume = opts.isResume;
    let token = opts.token;
    if (Math.max(this._generation, this.nextAttemptGen) >= 0xffff_ffff) {
      if (isResume) {
        token = toBytes(await this.cfg.tokens(this.lifeAbort.signal));
        isResume = false;
      }
      this._generation = 0;
      this.nextAttemptGen = 0;
    }

    const link = await this.cfg.connector.connect(opts.targetUrl, this.lifeAbort.signal);
    const attemptGen = Math.max(this._generation, this.nextAttemptGen) + 1;
    this.nextAttemptGen = attemptGen;

    const assembler = new WireFragmentAssembler(MAX_UNI_STREAM_MESSAGE_BYTES, FRAME_SERVER_EVENT);
    this.wireLinkCallbacks(link, assembler, attemptGen);

    const sentTracksRev = this.tracksRev;
    const sentSubsRev = this.subsRev;
    const sentSubs = this.subs.resolveForAttach(this.store);
    const cur = isResume ? this.store.cursor() : { epoch: 0, version: 0 };

    const attachedPromise = new Promise<AttachedInfo>((resolve, reject) => {
      const timer = setTimeout(() => {
        if (this.pendingAttach?.link === link) {
          this.pendingAttach = undefined;
        }
        link.close();
        reject(new PiccoloError("timeout", "attach timed out"));
      }, this.cfg.attachTimeoutMs);
      this.pendingAttach = {
        link,
        assembler,
        generation: attemptGen,
        url: opts.targetUrl,
        isResume,
        sentTracksRev,
        sentSubsRev,
        sentSubs,
        resolve,
        reject,
        timer,
      };
    });

    const attachFrame = encodeRequest({
      type: "attach",
      attach: {
        ...(isResume
          ? {
              resume: {
                token,
                epoch: cur.epoch,
                stateVersion: cur.version,
              },
            }
          : {
              join: {
                token,
                callCid: this.cfg.callCid,
                ...(this.cfg.unifiedSessionId ? { unifiedSessionId: this.cfg.unifiedSessionId } : {}),
                ...(this.cfg.clientDetails ? { clientDetails: this.cfg.clientDetails } : {}),
              },
            }),
        generation: attemptGen,
        includeMetadata: this.cfg.includeMetadata,
        e2ee: false,
        codecs: this.cfg.codecs,
        ...(this.tracksSet ? { activeTracks: this.localTracks ?? [] } : {}),
        ...(sentSubs !== undefined ? { subscribe: sentSubs } : {}),
      },
    });

    try {
      await link.sendFrame(attachFrame);
      return await attachedPromise;
    } catch (err) {
      if (this.pendingAttach?.link === link) {
        clearTimeout(this.pendingAttach.timer);
        this.pendingAttach = undefined;
      }
      if (this.activeLink !== link) {
        link.close();
      }
      throw err;
    }
  }

  /**
   * Synchronously commits `Attached` inside `handleFrame` so any `CallState` or
   * `CustomEvent` coalesced in the exact same TCP/WS chunk is dispatched on the
   * newly committed link instead of dropped.
   */
  private commitAttachedLink(pending: PendingAttach, att: Attached): void {
    clearTimeout(pending.timer);
    this.pendingAttach = undefined;
    try {
      validateAttached(att);
    } catch (err) {
      const e = err instanceof Error ? err : new PiccoloError("protocol", String(err));
      pending.link.close();
      pending.reject(e);
      return;
    }

    if (att.e2eeEnabled) {
      const err = new PiccoloError("e2ee_unsupported", "SFU requires E2EE which is not supported");
      this.emit({ type: "error", error: err });
      pending.link.close();
      this.finishClosed(CloseCode.E2eeRequired);
      pending.reject(err);
      return;
    }

    const oldLink = this.activeLink;
    const oldGen = this._generation;
    this.activeLink = pending.link;
    this.activeAssembler = pending.assembler;
    this.activeUrl = pending.url;
    this._generation = pending.generation;
    if (att.resumeToken.length > 0) this.resumeToken = att.resumeToken;

    this.store.applyAttachedSession(
      att.epoch,
      att.sessionId,
      att.selfParticipantId,
      att.sessionUpdate?.inboundTracks,
    );
    if (pending.sentSubs !== undefined) {
      this.subs.markSent(pending.sentSubs);
    }

    const info: AttachedInfo = {
      sessionId: att.sessionId,
      selfParticipantId: att.selfParticipantId,
      epoch: att.epoch,
      startedAtUnix: att.startedAtUnix,
      e2eeEnabled: att.e2eeEnabled,
      generation: pending.generation,
      url: pending.url,
      transport: pending.link.transport,
      mediaCapable: pending.link.mediaCapable,
      sessionUpdate: att.sessionUpdate,
    };
    this.transition(ClientState.Attached);
    this.emit({ type: "attached", info });

    // Retire superseded incumbent link outside the commit transition.
    if (oldLink && oldLink !== pending.link && oldGen < pending.generation) {
      const closeCode = pending.isResume ? CloseCode.Replaced : CloseCode.Leave;
      void oldLink
        .sendFrame(encodeRequest({ type: "close", code: closeCode }))
        .catch(() => {})
        .finally(() => oldLink.close());
    }

    // Reconcile any publish() / subscribe() mutations made while Attach was in flight.
    if (this.tracksRev > pending.sentTracksRev && this.tracksSet) {
      void pending.link
        .sendFrame(encodeRequest({ type: "publish", tracks: this.localTracks ?? [] }))
        .catch(() => {});
    }
    if (this.subsRev > pending.sentSubsRev) {
      const resolved = this.subs.resolveForAttach(this.store) ?? [];
      this.subs.markSent(resolved);
      void pending.link
        .sendFrame(encodeRequest({ type: "subscribe", subscriptions: resolved }))
        .catch(() => {});
    }

    pending.resolve(info);
  }

  private wireLinkCallbacks(
    link: TransportLink,
    assembler: WireFragmentAssembler,
    linkGen: number,
  ): void {
    link.onFrame = (frame) => this.handleFrame(link, assembler, linkGen, frame);
    link.onUniFrame = (frame) => this.handleUniFrame(link, linkGen, frame);
    link.onRTP = (pkt) => {
      if (this.activeLink === link && this._state !== ClientState.Closed) {
        this.sink?.onRTP?.(pkt);
      }
    };
    link.onRTCP = (pkt) => {
      if (this.activeLink === link && this._state !== ClientState.Closed) {
        this.sink?.onRTCP?.(pkt);
      }
    };
    link.onStats = (frame) => {
      if (this.activeLink !== link || this._state === ClientState.Closed) return;
      try {
        this.sink?.onStats?.(decodeStatsReport(frame));
      } catch {
        // ignore malformed QST1 frame
      }
    };
    link.onEphemeral = (frame) => {
      if (this.activeLink !== link || this._state === ClientState.Closed) return;
      this.sink?.onEphemeral?.(frame);
      try {
        const ev = decodeCustomEvent(frame, false);
        this.emit({ type: "custom_event", event: ev, reliable: false });
      } catch {
        // ignore malformed unreliable event
      }
    };
    link.onClose = (err) => this.handleLinkClose(link, err);
  }

  private rejectProtocolAndClose(link: TransportLink, message: string): void {
    this.emit({ type: "error", error: new PiccoloError("protocol", message) });
    void link
      .sendFrame(encodeRequest({ type: "close", code: CloseCode.Invalid }))
      .catch(() => {})
      .finally(() => link.close());
  }

  private handleUniFrame(link: TransportLink, linkGen: number, frame: Uint8Array): void {
    if (this.activeLink !== link || linkGen !== this._generation || frame.length === 0) return;
    if (frame[0] !== FRAME_SERVER_EVENT) return;
    try {
      const ev = decodeCustomEvent(frame.subarray(1), true);
      this.emit({ type: "custom_event", event: ev, reliable: true });
    } catch (err) {
      this.emit({ type: "error", error: err instanceof Error ? err : new PiccoloError("protocol", String(err)) });
    }
  }

  private handleFrame(
    link: TransportLink,
    assembler: WireFragmentAssembler,
    linkGen: number,
    frame: Uint8Array,
  ): void {
    if (this._state === ClientState.Closed || frame.length === 0) return;
    const tag = frame[0]!;
    if (tag === FRAME_SERVER_EVENT) {
      if (this.activeLink !== link || linkGen !== this._generation) return;
      if (frame.length - 1 > 1 + 64 + MAX_CUSTOM_EVENT_SINGLE_DATA) {
        this.rejectProtocolAndClose(link, "Stream 0 CustomEvent exceeds 4 KiB single-frame cap");
        return;
      }
      try {
        const ev = decodeCustomEvent(frame.subarray(1), true);
        if (ev.data.length > MAX_CUSTOM_EVENT_SINGLE_DATA) {
          this.rejectProtocolAndClose(link, "Stream 0 CustomEvent exceeds 4 KiB single-frame cap");
          return;
        }
        this.emit({ type: "custom_event", event: ev, reliable: true });
      } catch (err) {
        this.rejectProtocolAndClose(link, err instanceof Error ? err.message : String(err));
      }
      return;
    }
    if (tag === FRAME_FRAGMENT) {
      if (this.activeLink !== link || linkGen !== this._generation || link.usesDatagrams) return;
      try {
        const full = assembler.push(frame.subarray(1));
        if (full && full[0] === FRAME_SERVER_EVENT) {
          const ev = decodeCustomEvent(full.subarray(1), true);
          this.emit({ type: "custom_event", event: ev, reliable: true });
        }
      } catch (err) {
        this.rejectProtocolAndClose(link, err instanceof Error ? err.message : String(err));
      }
      return;
    }

    let ev;
    try {
      ev = decodeEvent(frame);
    } catch (err) {
      this.rejectProtocolAndClose(link, err instanceof Error ? err.message : String(err));
      return;
    }

    if (ev.type === "attached") {
      const pending = this.pendingAttach;
      if (pending && pending.link === link) {
        this.commitAttachedLink(pending, ev.attached);
      }
      return;
    }

    // Handle Close arriving while Attach is still in flight immediately instead of timing out.
    if (ev.type === "close" && this.pendingAttach?.link === link) {
      const pending = this.pendingAttach;
      this.pendingAttach = undefined;
      clearTimeout(pending.timer);
      link.close();
      pending.reject(
        new PiccoloError("closed", `attach rejected with close code ${ev.code}`, {
          closeCode: ev.code,
        }),
      );
      return;
    }

    if (this.activeLink !== link || linkGen !== this._generation) return;

    switch (ev.type) {
      case "call_state": {
        const res = this.store.apply(ev.callState);
        if (res.outcome === "committed") {
          this.subs.captureSessionIds(this.store);
          this.emit({ type: "state_updated", delta: res.delta, snapshot: res.snapshot });
          const rebind = this.subs.reconcileAfterCommit(this.store, res.epochChanged);
          if (rebind) {
            this.subs.markSent(rebind);
            void link
              .sendFrame(encodeRequest({ type: "subscribe", subscriptions: rebind }))
              .catch(() => {});
          }
        } else if (res.outcome === "resync_needed") {
          this.store.markNeedsResync();
          if (this.resumeToken && !this.handoverPromise) {
            void this.performHandover(this.activeUrl, this.resumeToken, DEFAULT_MIGRATE_DEADLINE_MS, true);
          } else if (!this.handoverPromise) {
            const old = this.activeLink;
            this.activeLink = undefined;
            old?.close();
            void this.reconnectLoop(true);
          }
        }
        break;
      }
      case "session_update": {
        const u: SessionUpdate = ev.sessionUpdate;
        if (u.resumeToken && u.resumeToken.length > 0) this.resumeToken = u.resumeToken;
        if (u.inboundTracks) this.store.applyInboundTracks(this.store.epoch, u.inboundTracks);
        this.emit({ type: "session_update", update: u });
        break;
      }
      case "migrate": {
        const target = ev.migrate.url || this.activeUrl;
        if (!isValidMigrateUrl(this.activeUrl, target)) {
          this.emit({
            type: "error",
            error: new PiccoloError("protocol", `rejected invalid migrate url "${target}"`),
          });
          return;
        }
        if (!this.cfg.allowCrossHostMigrate && !sameHost(this.activeUrl, target)) return;
        if (this.cfg.allowMigrate && !this.cfg.allowMigrate(target)) return;
        const tok = ev.migrate.resumeToken.length > 0 ? ev.migrate.resumeToken : this.resumeToken;
        if (!tok) return;
        const deadlineMs = Math.min(
          ev.migrate.deadlineMs || DEFAULT_MIGRATE_DEADLINE_MS,
          MAX_MIGRATE_DEADLINE_MS,
        );
        void this.performHandover(target, tok, deadlineMs, false);
        break;
      }
      case "close": {
        const action = actionForCloseCode(ev.code);
        // During handover, the SFU often sends Close(REPLACED) (or Drain/Unavailable)
        // on the incumbent link before Attached arrives on the candidate link.
        if (this.handoverPromise && (action !== CloseAction.Terminal || ev.code === CloseCode.Replaced)) {
          this.activeLink = undefined;
          this.activeAssembler.reset();
          link.close();
          return;
        }
        if (action === CloseAction.Terminal) {
          this.finishClosed(ev.code);
        } else {
          const old = this.activeLink;
          this.activeLink = undefined;
          old?.close();
          void this.reconnectLoop(action === CloseAction.RefreshToken);
        }
        break;
      }
    }
  }

  private handleLinkClose(link: TransportLink, err?: Error): void {
    const pending = this.pendingAttach;
    if (pending && pending.link === link) {
      clearTimeout(pending.timer);
      this.pendingAttach = undefined;
      pending.reject(err ?? new PiccoloError("closed", "link closed during attach"));
      return;
    }
    if (this._state === ClientState.Closed || this.activeLink !== link) return;
    this.activeLink = undefined;
    this.activeAssembler.reset();
    if (!this.handoverPromise) {
      void this.reconnectLoop(false);
    }
  }

  private async performHandover(
    targetUrl: string,
    resumeToken: Uint8Array,
    deadlineMs: number,
    fallbackJoin: boolean,
  ): Promise<void> {
    if (this.handoverPromise || this._state !== ClientState.Attached) return;
    this.transition(ClientState.Handover);
    const deadline = Date.now() + Math.min(Math.max(deadlineMs, 250), MAX_MIGRATE_DEADLINE_MS);
    let backoff = MIGRATE_RETRY_BASE_MS;
    let isResume = true;
    let token = resumeToken;

    const p = (async () => {
      try {
        while (this._state !== ClientState.Closed && !this.lifeAbort.signal.aborted) {
          try {
            await this.dialAndAttach({
              targetUrl,
              isResume,
              token,
              isHandover: true,
            });
            return;
          } catch (err) {
            if (this._state === ClientState.Closed || this.lifeAbort.signal.aborted) return;
            const closeCode = err instanceof PiccoloError ? err.closeCode : undefined;
            if (
              isResume &&
              (closeCode === CloseCode.ResumeExpired || closeCode === CloseCode.Unauthorized)
            ) {
              // Candidate rejected resume token -> refresh and fall back to cold Join.
              token = toBytes(await this.cfg.tokens(this.lifeAbort.signal));
              isResume = false;
              continue;
            }
            if (closeCode !== undefined && actionForCloseCode(closeCode) === CloseAction.Terminal) {
              this.emit({ type: "error", error: err instanceof Error ? err : new PiccoloError("transport", String(err)) });
              break;
            }
            this.emit({ type: "error", error: err instanceof Error ? err : new PiccoloError("transport", String(err)) });
            const rem = deadline - Date.now();
            if (rem <= 0) break;
            await sleep(Math.min(backoff, rem), this.lifeAbort.signal);
            backoff = Math.min(MIGRATE_RETRY_MAX_MS, backoff * 2);
          }
        }
        if (this._state === ClientState.Closed) return;
        if (this.activeLink) {
          // Incumbent survived candidate failure -> roll back cleanly.
          this.transition(ClientState.Attached);
        } else {
          void this.reconnectLoop(fallbackJoin || !isResume);
        }
      } finally {
        this.handoverPromise = undefined;
      }
    })();
    this.handoverPromise = p;
    await p;
  }

  private async reconnectLoop(forceFreshJoin: boolean): Promise<void> {
    if (this.reconnecting || this._state === ClientState.Closed) return;
    this.reconnecting = true;
    this.transition(ClientState.Reconnecting);
    let backoff = this.cfg.reconnectBackoffMs;
    let useFresh = forceFreshJoin || !this.resumeToken;
    try {
      for (let attempt = 0; attempt < this.cfg.maxRetries; attempt++) {
        if (this._state === ClientState.Closed || this.lifeAbort.signal.aborted) return;
        if (attempt > 0) {
          const jitter = Math.floor(Math.random() * Math.max(1, backoff / 4));
          await sleep(backoff + jitter, this.lifeAbort.signal);
          backoff = Math.min(this.cfg.maxBackoffMs, backoff * 2);
        }
        if (this._state === ClientState.Closed || this.lifeAbort.signal.aborted) return;
        try {
          const token = useFresh
            ? toBytes(await this.cfg.tokens(this.lifeAbort.signal))
            : this.resumeToken!;
          await this.dialAndAttach({
            targetUrl: this.activeUrl,
            isResume: !useFresh,
            token,
            isHandover: false,
          });
          return;
        } catch (err) {
          if (this._state === ClientState.Closed) return;
          if (!useFresh) useFresh = true;
          this.emit({ type: "error", error: err instanceof Error ? err : new PiccoloError("transport", String(err)) });
        }
      }
      this.finishClosed(CloseCode.Unavailable);
    } finally {
      this.reconnecting = false;
    }
  }

  private transition(to: ClientState): void {
    const from = this._state;
    if (from === to || from === ClientState.Closed) return;
    this._state = to;
    this.emit({ type: "state_changed", from, to });
  }

  private finishClosed(code: CloseCode): void {
    if (this._state === ClientState.Closed) return;
    this._state = ClientState.Closed;
    this.lifeAbort.abort();
    if (this.pendingAttach) {
      clearTimeout(this.pendingAttach.timer);
      this.pendingAttach.reject(new PiccoloError("closed", "client closed", { closeCode: code }));
      this.pendingAttach = undefined;
    }
    const link = this.activeLink;
    this.activeLink = undefined;
    this.activeAssembler.reset();
    link?.close();
    this.emit({ type: "closed", code });
    this.terminalClosed = true;
    while (this.eventWaiters.length > 0) {
      this.eventWaiters.shift()!({ value: undefined, done: true });
    }
  }

  private emit(ev: CallEvent): void {
    const set = this.listeners.get(ev.type);
    if (set) {
      for (const fn of set) fn(ev);
    }
    for (const fn of this.anyListeners) fn(ev);

    const waiter = this.eventWaiters.shift();
    if (waiter) {
      waiter({ value: ev, done: false });
      return;
    }
    if (this.eventQueue.length >= MAX_PENDING_EVENTS) {
      let dropIdx = this.eventQueue.findIndex((e) => e.type === "custom_event");
      if (dropIdx < 0) dropIdx = this.eventQueue.findIndex(isDroppable);
      if (dropIdx >= 0) {
        this.eventQueue.splice(dropIdx, 1);
      } else if (isDroppable(ev)) {
        return;
      }
    }
    this.eventQueue.push(ev);
  }
}
