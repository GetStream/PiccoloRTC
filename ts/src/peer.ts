import { PiccoloClient, type PiccoloClientConfig } from "./client.ts";
import { parseRtpPacket, RED_PAYLOAD_TYPE, RTX_PAYLOAD_TYPE } from "./rtp.ts";
import { newSeqWindow, recordSeq, type SeqWindow } from "./seq-window.ts";
import { WasmMediaEngine } from "./wasm-core.ts";
import {
  ClientState,
  CodecId,
  DEFAULT_OPUS_CHANNELS,
  DEFAULT_OPUS_CLOCK_RATE,
  DEFAULT_OPUS_FMTP,
  DEFAULT_OPUS_PAYLOAD_TYPE,
  MAX_STATS_TRACKS,
  TrackType,
  type AttachedInfo,
  type AudioHealthStats,
  type CallEvent,
  type CallGrants,
  type CallSnapshot,
  type InboundAudioFrame,
  type InboundTrack,
  type ParticipantView,
  type RemoteMute,
  type SessionUpdate,
  type StatsReport,
  type Track,
  type TrackRxStats,
  type TrackSubscription,
} from "./types.ts";

const DEFAULT_OPUS_BPS = 32_000;

export interface PiccoloPeerConfig extends PiccoloClientConfig {
  /** Periodic QST1 stats interval in milliseconds (0 disables auto-reporting). */
  statsIntervalMs?: number;
  /** Audio track ID used by `publishAudio()` (default `1`). */
  audioTrackId?: number;
  /** SSRC used by `publishAudio()` (default random non-zero u32). */
  audioSsrc?: number;
  /** RTP payload type for published Opus frames (default `111`). */
  audioPayloadType?: number;
  /** Clock rate for published audio (default `48000`). */
  audioClockRate?: number;
  /** Channel count for published audio (default `1`). */
  audioChannels?: number;
  /** Initial Opus target bitrate in bps (default `32000`). */
  audioBitrateBps?: number;
  /** Called whenever RED coupling or congestion control adjusts the recommended Opus bitrate. */
  onTargetBitrate?: (bps: number) => void;
}

export interface PublishAudioOptions {
  dtx?: boolean;
  muted?: boolean;
  payloadType?: number;
  ssrc?: number;
  /** Enable RFC 2198 RED PT 63 (2 redundant frames, matching WebRTC) over WebTransport/QUIC (default `true`). */
  red?: boolean;
  /** Enable separate-SSRC RFC 4588 RTX PT 112 retransmission (default `true`). */
  rtx?: boolean;
  redPayloadType?: number;
  rtxPayloadType?: number;
  rtxSsrc?: number;
}

function randomNonZeroU32(): number {
  const buf = new Uint32Array(1);
  crypto.getRandomValues(buf);
  return (buf[0]! >>> 0) || 1;
}

function randomU16(): number {
  const buf = new Uint16Array(1);
  crypto.getRandomValues(buf);
  return buf[0]! & 0xffff;
}

function allocateDistinctRtxSsrc(primarySsrc: number): number {
  const primary = primarySsrc >>> 0;
  for (;;) {
    const candidate = randomNonZeroU32();
    if (candidate !== primary) return candidate;
  }
}

/**
 * High-level media-capable Piccolo peer built on `PiccoloClient` and the unified
 * `#![no_std]` Rust `media-web` WASM `MediaEngine`.
 * All RTP packetization, DTX suppression, RFC 2198 RED, RFC 4588 RTX history and
 * NACK replies, RTCP SR/RR/RTT feedback, adaptive RED, and BWE execute in Rust.
 */
export class PiccoloPeer {
  readonly client: PiccoloClient;

  private readonly audioTrackId: number;
  private readonly defaultPayloadType: number;
  private readonly clockRate: number;
  private readonly channels: number;
  private readonly statsIntervalMs: number;
  private readonly baseBitrateBps: number;
  private readonly onTargetBitrate: ((bps: number) => void) | undefined;

  private media: WasmMediaEngine | undefined;
  private _audioSsrc: number;
  private _payloadType: number;
  private publishedTrack: Track | undefined;
  private muted = false;
  private serverPaused = false;
  private audioPausedAt: number | undefined;
  private redEnabled = true;
  private rtxEnabled = true;
  private redPayloadType = RED_PAYLOAD_TYPE;
  private rtxPayloadType = RTX_PAYLOAD_TYPE;
  private rtxSsrc = 0;
  private dtxEnabled = true;
  private appliedBitrateBps: number;
  private _grants: CallGrants | undefined;
  private statsTimer: ReturnType<typeof setInterval> | undefined;
  private statsSeq = 0;
  private statsTrackCursor = 0;
  private readonly rxStats = new Map<number, TrackRxStats>();
  private health: AudioHealthStats = { maxGlitchMs: 0, uplinkDrops: 0 };
  private readonly seqDedup = new Map<string, SeqWindow>();
  private readonly maxSeqDedupEntries = 256;
  private _duplicatesDropped = 0;
  private _sequenceGaps = 0;
  private _rxPackets = 0;
  private _rxBytes = 0;
  private _txPackets = 0;
  private _txBytes = 0;
  private sentFirstSr = false;
  private lastSrSentMs = 0;
  private lastAttachedSessionId = "";
  private readonly audioListeners = new Set<(frame: InboundAudioFrame) => void>();
  private readonly grantsListeners = new Set<(grants: CallGrants) => void>();
  private readonly muteListeners = new Set<(mute: RemoteMute) => void>();

  constructor(config: PiccoloPeerConfig) {
    this.client = new PiccoloClient(config);
    this.audioTrackId = config.audioTrackId ?? 1;
    this.defaultPayloadType = config.audioPayloadType ?? DEFAULT_OPUS_PAYLOAD_TYPE;
    this.clockRate = config.audioClockRate ?? DEFAULT_OPUS_CLOCK_RATE;
    this.channels = config.audioChannels ?? DEFAULT_OPUS_CHANNELS;
    this.statsIntervalMs = config.statsIntervalMs ?? 1_000;
    this.baseBitrateBps = config.audioBitrateBps ?? DEFAULT_OPUS_BPS;
    this.appliedBitrateBps = this.baseBitrateBps;
    this.onTargetBitrate = config.onTargetBitrate;
    this._audioSsrc = (config.audioSsrc ?? randomNonZeroU32()) >>> 0;
    this._payloadType = this.defaultPayloadType;

    this.client.setMediaSink({
      onRTP: (raw) => this.handleInboundRtp(raw),
      onRTCP: (raw) => this.handleInboundRtcp(raw),
    });
    this.client.on("attached", (ev) => {
      if (this.lastAttachedSessionId !== "" && ev.info.sessionId !== this.lastAttachedSessionId) {
        this.seqDedup.clear();
        this.rxStats.clear();
      }
      this.lastAttachedSessionId = ev.info.sessionId;
    });
    this.client.on("session_update", (ev) => this.applySessionUpdate(ev.update));
    this.client.on("state_updated", (ev) => {
      if (ev.delta?.removed && ev.delta.removed.length > 0 && this.seqDedup.size > 0) {
        const removed = new Set(ev.delta.removed);
        for (const k of [...this.seqDedup.keys()]) {
          if (k.startsWith("pid:")) {
            const colon = k.indexOf(":", 4);
            const pid = Number(colon > 0 ? k.slice(4, colon) : k.slice(4));
            if (removed.has(pid)) this.seqDedup.delete(k);
          }
        }
      }
      if (ev.snapshot && this.seqDedup.size > 128) {
        const activeSids = new Set<string>();
        const activePids = new Set<number>();
        for (const p of ev.snapshot.participants) {
          if (p.sessionId) activeSids.add(p.sessionId);
          activePids.add(p.participantId);
        }
        for (const k of [...this.seqDedup.keys()]) {
          if (k.startsWith("pid:")) {
            const colon = k.indexOf(":", 4);
            const pid = Number(colon > 0 ? k.slice(4, colon) : k.slice(4));
            if (!activePids.has(pid)) this.seqDedup.delete(k);
          } else {
            const colon = k.lastIndexOf(":");
            const sid = colon > 0 ? k.slice(0, colon) : k;
            if (!activeSids.has(sid)) this.seqDedup.delete(k);
          }
        }
      }
    });
    this.client.on("closed", () => this.stopStatsLoop());
  }

  get state() {
    return this.client.state;
  }

  get generation(): number {
    return this.client.generation;
  }

  get grants(): CallGrants | undefined {
    return this._grants;
  }

  get sessionId(): string {
    return this.client.sessionId;
  }

  get selfParticipantId(): number {
    return this.client.selfParticipantId;
  }

  get mediaCapable(): boolean {
    return this.client.mediaCapable;
  }

  get isMuted(): boolean {
    return this.muted || this.serverPaused;
  }

  get audioSsrc(): number {
    return this._audioSsrc;
  }

  get audioRtxSsrc(): number {
    return this.rtxSsrc;
  }

  /** Hitless receive continuity counters deduplicated by logical track `(sessionId, trackId)`. */
  get continuity(): { duplicatesDropped: number; sequenceGaps: number } {
    return { duplicatesDropped: this._duplicatesDropped, sequenceGaps: this._sequenceGaps };
  }

  /** Zero-alloc wire-level RTP packet and byte counters for the current call. */
  get mediaCounters(): { rxPackets: number; rxBytes: number; txPackets: number; txBytes: number } {
    return {
      rxPackets: this._rxPackets,
      rxBytes: this._rxBytes,
      txPackets: this._txPackets,
      txBytes: this._txBytes,
    };
  }

  onAudioFrame(handler: (frame: InboundAudioFrame) => void): () => void {
    this.audioListeners.add(handler);
    return () => this.audioListeners.delete(handler);
  }

  onGrantsChanged(handler: (grants: CallGrants) => void): () => void {
    this.grantsListeners.add(handler);
    return () => this.grantsListeners.delete(handler);
  }

  onRemoteMute(handler: (mute: RemoteMute) => void): () => void {
    this.muteListeners.add(handler);
    return () => this.muteListeners.delete(handler);
  }

  on<K extends CallEvent["type"]>(
    type: K,
    handler: (ev: Extract<CallEvent, { type: K }>) => void,
  ): () => void {
    return this.client.on(type, handler);
  }

  events(): AsyncIterable<CallEvent> {
    return this.client.events();
  }

  private configureMediaTx(publish: boolean, preserveClock: boolean): void {
    if (!publish || !preserveClock) {
      this.sentFirstSr = false;
      this.lastSrSentMs = 0;
    }
    this.media?.configureTx({
      ssrc: this._audioSsrc,
      rtxSsrc: this.rtxSsrc,
      pt: this._payloadType,
      rtxPt: this.rtxPayloadType,
      redPt: this.redPayloadType,
      red: this.redEnabled,
      rtx: this.rtxEnabled,
      publish,
      dtx: this.dtxEnabled,
      preserveClock,
      bitrateBps: this.baseBitrateBps,
      initialSeq: randomU16(),
      initialRtxSeq: randomU16(),
      initialTs: randomNonZeroU32(),
    });
  }

  private async ensureMedia(): Promise<WasmMediaEngine> {
    if (this.media) return this.media;
    const ex = await this.client.ensureCoreWasm();
    if (!this.media) {
      this.media = new WasmMediaEngine(
        ex,
        this._audioSsrc,
        this.rtxSsrc,
        this._payloadType,
        this.rtxPayloadType,
        this.redPayloadType,
      );
      this.configureMediaTx(Boolean(this.publishedTrack), false);
    }
    return this.media;
  }

  async join(): Promise<AttachedInfo> {
    this.resetMediaState();
    await this.ensureMedia();
    const info = await this.client.join();
    this.startStatsLoop();
    return info;
  }

  async publishAudio(options?: PublishAudioOptions): Promise<Track> {
    const ssrc = (options?.ssrc ?? this._audioSsrc) >>> 0;
    const pt = options?.payloadType ?? this.defaultPayloadType;
    const ssrcOrPtChanged = ssrc !== this._audioSsrc || pt !== this._payloadType;
    this._audioSsrc = ssrc;
    this._payloadType = pt;

    const red = options?.red ?? true;
    const rtx = options?.rtx ?? true;
    const redPt = red ? (options?.redPayloadType ?? RED_PAYLOAD_TYPE) & 0x7f : 0;
    const rtxPt = rtx ? (options?.rtxPayloadType ?? RTX_PAYLOAD_TYPE) & 0x7f : 0;
    let rtxSsrc = 0;
    if (rtx) {
      const requested = options?.rtxSsrc ? options.rtxSsrc >>> 0 : 0;
      if (requested !== 0 && requested !== ssrc) {
        rtxSsrc = requested;
      } else if (this.rtxSsrc !== 0 && this.rtxSsrc !== ssrc) {
        rtxSsrc = this.rtxSsrc;
      } else {
        rtxSsrc = allocateDistinctRtxSsrc(ssrc);
      }
    }
    this.redEnabled = red;
    this.rtxEnabled = rtx;
    this.redPayloadType = redPt;
    this.rtxPayloadType = rtxPt;
    this.rtxSsrc = rtxSsrc;
    this.dtxEnabled = options?.dtx ?? true;
    this.muted = options?.muted ?? this.muted;

    const media = await this.ensureMedia();
    this.configureMediaTx(true, !ssrcOrPtChanged);
    media.setMuted(this.muted || this.serverPaused);
    if (ssrcOrPtChanged) {
      this.appliedBitrateBps = this.baseBitrateBps;
    }

    const track: Track = {
      trackId: this.audioTrackId,
      trackType: TrackType.Audio,
      muted: this.muted,
      paused: false,
      encodings: [
        {
          codec: CodecId.Opus,
          payloadType: pt,
          redPayloadType: redPt,
          rtxPayloadType: rtxPt,
          clockRate: this.clockRate,
          channels: this.channels,
          fmtp: DEFAULT_OPUS_FMTP,
          dtx: this.dtxEnabled,
        },
      ],
      layers: [{ ssrc, rtxSsrc }],
    };
    this.publishedTrack = track;
    await this.client.publish([track]);
    return track;
  }

  /**
   * Note that capture stopped (mute, unpublish, source change). The next frame advances the RTP
   * clock by the elapsed time; otherwise receivers see it as late and drop it.
   */
  pauseAudioClock(): void {
    this.audioPausedAt ??= performance.now();
    this.media?.pauseTxClock();
  }

  async unpublishAudio(): Promise<void> {
    this.pauseAudioClock();
    this.publishedTrack = undefined;
    this.configureMediaTx(false, false);
    await this.client.publish([]);
  }

  async setMuted(muted: boolean): Promise<void> {
    this.muted = muted;
    if (muted) {
      this.pauseAudioClock();
    } else {
      this.serverPaused = false;
    }
    this.media?.setMuted(this.muted || this.serverPaused);
    if (this.publishedTrack) {
      this.publishedTrack = { ...this.publishedTrack, muted };
      await this.client.publish([this.publishedTrack]);
    }
  }

  /** Packetize and transmit one encoded Opus frame. Returns `false` when muted or not published. */
  sendAudioFrame(opusPayload: Uint8Array, durationSamples = 960, marker = false): boolean {
    if (this.muted || this.serverPaused || !this.publishedTrack || !this.media) return false;
    let skipped = false;
    if (this.audioPausedAt !== undefined) {
      const frameMs = (durationSamples * 1000) / this.clockRate;
      const frames = Math.floor((performance.now() - this.audioPausedAt) / frameMs);
      if (frames > 0) {
        this.media.skipTxSamples(frames * durationSamples);
        skipped = true;
      }
      this.audioPausedAt = undefined;
    }
    const nowMs = Math.floor(performance.now());
    const usesDatagrams = this.client.usesDatagrams;
    const advice = this.media.rateAdvice(usesDatagrams, nowMs);
    if (Math.abs(advice.bitrateBps - this.appliedBitrateBps) >= 2_000) {
      this.appliedBitrateBps = advice.bitrateBps;
      this.onTargetBitrate?.(advice.bitrateBps);
    }
    const liveMax = this.client.maxDatagramSize;
    const maxBytes = usesDatagrams && liveMax > 1 ? liveMax : 0;
    const res = this.media.pushEncodedOpusExt(
      opusPayload,
      usesDatagrams ? advice.redDepth : 0,
      maxBytes,
      durationSamples,
      marker || skipped,
      nowMs,
    );
    if (!res) return false;

    let outPkt = res.packet;
    let ok = this.client.sendRTP(outPkt);
    if (!ok) {
      if (res.fallback) {
        outPkt = res.fallback;
        ok = this.client.sendRTP(outPkt);
        this.media.noteTxFallback(res.packet.byteLength, res.fallback.byteLength, !ok);
      } else {
        this.media.noteTxFallback(0, res.packet.byteLength, true);
      }
    }
    if (ok) {
      this._txPackets++;
      this._txBytes += outPkt.byteLength;
      if (!this.sentFirstSr || nowMs < this.lastSrSentMs || nowMs - this.lastSrSentMs >= 500) {
        const srPkts = this.media.tickRtcp(nowMs, 0);
        if (srPkts.length > 0) {
          this.sentFirstSr = true;
          this.lastSrSentMs = nowMs;
          for (const sr of srPkts) this.client.sendRTCP(sr);
        }
      }
    } else {
      // Local send refusal is not evidence of network loss: count drop without escalating RED.
      this.health.uplinkDrops++;
    }
    return ok;
  }

  recordRxStats(stats: TrackRxStats): void {
    this.rxStats.set(stats.trackId, { ...stats });
  }

  removeRxStats(trackId: number): void {
    this.rxStats.delete(trackId);
  }

  recordAudioHealth(health: Partial<AudioHealthStats>): void {
    if (health.maxGlitchMs !== undefined) {
      this.health.maxGlitchMs = Math.max(this.health.maxGlitchMs, health.maxGlitchMs);
    }
    if (health.uplinkDrops !== undefined) {
      this.health.uplinkDrops = health.uplinkDrops;
    }
  }

  /** Reconcile a sequence number recovered via RED/RTX so `_sequenceGaps` does not drift. */
  markSeqRecovered(ssrc: number, seq: number): void {
    const route = this.client.resolveSSRC(ssrc >>> 0);
    if (!route) return;
    const pubSid = this.client.publisherSessionFor(route.participantId, ssrc >>> 0);
    const logicalKey = `${pubSid || `pid:${route.participantId}`}:${route.trackId}`;
    const st = this.seqDedup.get(logicalKey);
    if (!st) return;
    const s = seq & 0xffff;
    let diff = (s - st.maxSeq) & 0xffff;
    if (diff >= 0x8000) diff -= 0x10000;
    if (diff >= 0) return;
    const ago = -diff;
    if (ago >= 64) return;
    if (ago >= 32) {
      const bit = (1 << (ago - 32)) >>> 0;
      if ((st.hi & bit) === 0) {
        st.hi = (st.hi | bit) >>> 0;
        if (this._sequenceGaps > 0) this._sequenceGaps--;
      }
    } else {
      const bit = (1 << ago) >>> 0;
      if ((st.lo & bit) === 0) {
        st.lo = (st.lo | bit) >>> 0;
        if (this._sequenceGaps > 0) this._sequenceGaps--;
      }
    }
  }

  private buildTrackBatch(): TrackRxStats[] {
    const allTracks = [...this.rxStats.values()];
    if (allTracks.length <= MAX_STATS_TRACKS) return allTracks;
    const start = this.statsTrackCursor % allTracks.length;
    this.statsTrackCursor = (start + MAX_STATS_TRACKS) % allTracks.length;
    const out: TrackRxStats[] = [];
    for (let i = 0; i < MAX_STATS_TRACKS; i++) {
      out.push(allTracks[(start + i) % allTracks.length]!);
    }
    return out;
  }

  sendStatsNow(isFinal = false): StatsReport {
    this.statsSeq++;
    const tracks = this.buildTrackBatch();
    const health = { ...this.health };
    while (tracks.length > 0) {
      const candidate: StatsReport = {
        seq: this.statsSeq,
        ...(isFinal ? { isFinal: true } : {}),
        tracks,
        health,
      };
      if (this.client.sendStats(candidate)) return candidate;
      tracks.pop();
    }
    const empty: StatsReport = {
      seq: this.statsSeq,
      ...(isFinal ? { isFinal: true } : {}),
      tracks: [],
      health,
    };
    this.client.sendStats(empty);
    return empty;
  }

  subscribe(subscriptions: TrackSubscription[]): Promise<void> {
    return this.client.subscribe(subscriptions);
  }

  sendEvent(name: string, data: Uint8Array): Promise<void> {
    return this.client.sendEvent(name, data);
  }

  sendUnreliableEvent(name: string, data: Uint8Array): boolean {
    return this.client.sendUnreliableEvent(name, data);
  }

  /** Recommended Opus encoder bitrate (bps) after RED coupling and congestion control. */
  get recommendedBitrateBps(): number {
    if (!this.media) return this.appliedBitrateBps;
    return this.media.rateAdvice(this.client.usesDatagrams, Math.floor(performance.now()))
      .bitrateBps;
  }

  networkChanged(): Promise<void> {
    this.media?.onPathChanged();
    return this.client.networkChanged();
  }

  snapshot(): CallSnapshot {
    return this.client.snapshot();
  }

  participantById(pid: number): ParticipantView | undefined {
    return this.client.participantById(pid);
  }

  inboundTracks(): InboundTrack[] {
    return this.client.inboundTracks();
  }

  async leave(): Promise<void> {
    this.stopStatsLoop();
    let finalReport: StatsReport | undefined;
    if (this.client.mediaCapable) {
      this.statsSeq++;
      finalReport = {
        seq: this.statsSeq,
        isFinal: true,
        tracks: this.buildTrackBatch(),
        health: { ...this.health },
      };
    }
    this.resetMediaState();
    await this.client.leave(finalReport);
    this.disposeMedia();
  }

  close(): void {
    this.stopStatsLoop();
    this.resetMediaState();
    this.client.close();
    this.disposeMedia();
  }

  private disposeMedia(): void {
    this.media?.dispose();
    this.media = undefined;
  }

  private resetMediaState(): void {
    this.seqDedup.clear();
    this.configureMediaTx(Boolean(this.publishedTrack), false);
    this.appliedBitrateBps = this.baseBitrateBps;
    this.rxStats.clear();
    this.statsTrackCursor = 0;
    this._duplicatesDropped = 0;
    this._sequenceGaps = 0;
    this._rxPackets = 0;
    this._rxBytes = 0;
    this._txPackets = 0;
    this._txBytes = 0;
    this.sentFirstSr = false;
    this.lastSrSentMs = 0;
    this.lastAttachedSessionId = "";
    this.serverPaused = false;
    this.health = { maxGlitchMs: 0, uplinkDrops: 0 };
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.leave();
  }

  private applySessionUpdate(upd: SessionUpdate): void {
    if (upd.grants) {
      this._grants = { ...upd.grants };
      for (const fn of this.grantsListeners) fn(this._grants);
    }
    if (upd.publishOptions) {
      for (const opt of upd.publishOptions) {
        if (opt.trackType === TrackType.Audio || opt.trackId === this.audioTrackId) {
          this.serverPaused = opt.paused;
          if (opt.paused) {
            this.pauseAudioClock();
          }
        }
      }
    }
    for (const rm of upd.remoteMutes) {
      if (rm.trackId === 0 || rm.trackId === this.audioTrackId) {
        this.serverPaused = true;
        this.pauseAudioClock();
      }
      for (const fn of this.muteListeners) fn(rm);
    }
    this.media?.setMuted(this.muted || this.serverPaused);
  }

  private handleInboundRtcp(raw: Uint8Array): void {
    if (!this.publishedTrack || !this.media) return;
    const rtxPkts = this.media.ingestRtcp(
      raw,
      this.client.usesDatagrams,
      0,
      Math.floor(performance.now()),
    );
    for (const rtxPkt of rtxPkts) {
      if (this.client.sendRTP(rtxPkt)) {
        this._txPackets++;
        this._txBytes += rtxPkt.byteLength;
      }
    }
  }

  private handleInboundRtp(raw: Uint8Array): void {
    let packet;
    try {
      packet = parseRtpPacket(raw);
    } catch {
      return;
    }
    const route = this.client.resolveSSRCMedia(packet.ssrc, packet.payloadType);
    if (!route) return;
    this._rxPackets++;
    this._rxBytes += raw.byteLength;
    // Never feed RTX sequence numbers into the primary stream deduplicator.
    if (!route.isRtx) {
      const pubSid = this.client.publisherSessionFor(route.participantId, packet.ssrc);
      const logicalKey = `${pubSid || `pid:${route.participantId}`}:${route.trackId}`;
      if (!this.checkAndRecordSeq(logicalKey, packet.sequenceNumber)) {
        this._duplicatesDropped++;
        return;
      }
    }
    const participant = this.client.participantById(route.participantId);
    const frame: InboundAudioFrame = { route, participant, packet, raw };
    for (const fn of this.audioListeners) fn(frame);
  }

  /** Returns `false` for a duplicate or too-old `seq` on stream `key`, and tracks loss. */
  private checkAndRecordSeq(key: string, seq: number): boolean {
    const st = this.seqDedup.get(key);
    if (!st) {
      if (this.seqDedup.size >= this.maxSeqDedupEntries) {
        const oldest = this.seqDedup.keys().next().value;
        if (oldest !== undefined) this.seqDedup.delete(oldest);
      }
      this.seqDedup.set(key, newSeqWindow(seq));
      return true;
    }
    if (this.seqDedup.size > 128) {
      this.seqDedup.delete(key);
      this.seqDedup.set(key, st);
    }
    const missing = recordSeq(st, seq);
    if (missing === undefined) return false;
    this._sequenceGaps = Math.max(0, this._sequenceGaps + missing);
    return true;
  }

  private startStatsLoop(): void {
    if (
      this.statsIntervalMs <= 0 ||
      this.statsTimer !== undefined ||
      this.client.state === ClientState.Closed
    ) {
      return;
    }
    this.statsTimer = setInterval(() => {
      if (!this.client.mediaCapable) return;
      try {
        this.sendStatsNow(false);
      } catch {
        // ignore transient drop during handover/reconnect
      }
    }, this.statsIntervalMs);
  }

  private stopStatsLoop(): void {
    if (this.statsTimer !== undefined) {
      clearInterval(this.statsTimer);
      this.statsTimer = undefined;
    }
  }
}
