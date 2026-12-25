import { PiccoloClient, type PiccoloClientConfig } from "./client.ts";
import { encodeStatsReport } from "./qst1.ts";
import {
  packRedMultiPacket,
  packRtxPacket,
  parseNacks,
  parseRtpPacket,
  RED_PAYLOAD_TYPE,
  RTX_PAYLOAD_TYPE,
  RtpAudioPacketizer,
  RtxHistory,
} from "./rtp.ts";
import {
  ClientState,
  CodecId,
  DEFAULT_OPUS_CHANNELS,
  DEFAULT_OPUS_CLOCK_RATE,
  DEFAULT_OPUS_FMTP,
  DEFAULT_OPUS_PAYLOAD_TYPE,
  MAX_STATS_FRAME,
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

function allocateDistinctRtxSsrc(primarySsrc: number): number {
  const primary = primarySsrc >>> 0;
  for (;;) {
    const candidate = randomNonZeroU32();
    if (candidate !== primary) return candidate;
  }
}

/**
 * High-level media-capable Piccolo peer built on `PiccoloClient`.
 * Manages local audio publication, RTP packetization, inbound SSRC/codec
 * demuxing, automatic `SessionUpdate` grants/mute enforcement, and periodic/final
 * `QST1` stats reporting.
 */
export class PiccoloPeer {
  readonly client: PiccoloClient;

  private readonly audioTrackId: number;
  private readonly defaultPayloadType: number;
  private readonly clockRate: number;
  private readonly channels: number;
  private readonly statsIntervalMs: number;

  private packetizer: RtpAudioPacketizer;
  private publishedTrack: Track | undefined;
  private muted = false;
  private audioPausedAt: number | undefined;
  private redEnabled = true;
  private rtxEnabled = true;
  private redPayloadType = RED_PAYLOAD_TYPE;
  private rtxPayloadType = RTX_PAYLOAD_TYPE;
  private rtxSsrc = 0;
  private rtxSeq = 0;
  private readonly rtxHistory = new RtxHistory();
  private prev2Opus: { seq: number; ts: number; payload: Uint8Array } | undefined;
  private prev1Opus: { seq: number; ts: number; payload: Uint8Array } | undefined;
  private _grants: CallGrants | undefined;
  private statsTimer: ReturnType<typeof setInterval> | undefined;
  private statsSeq = 0;
  private readonly rxStats = new Map<number, TrackRxStats>();
  private health: AudioHealthStats = { maxGlitchMs: 0, uplinkDrops: 0 };
  private readonly seqDedup = new Map<string, { maxSeq: number; hi: number; lo: number }>();
  private readonly maxSeqDedupEntries = 256;
  private _duplicatesDropped = 0;
  private _sequenceGaps = 0;
  private _rxPackets = 0;
  private _rxBytes = 0;
  private _txPackets = 0;
  private _txBytes = 0;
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
    this.packetizer = new RtpAudioPacketizer({
      ssrc: config.audioSsrc ?? randomNonZeroU32(),
      payloadType: this.defaultPayloadType,
    });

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
      if (ev.info.sessionUpdate) this.applySessionUpdate(ev.info.sessionUpdate);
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
    return this.muted;
  }

  get audioSsrc(): number {
    return this.packetizer.ssrc;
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

  async join(): Promise<AttachedInfo> {
    this.rxStats.clear();
    this._rxPackets = 0;
    this._rxBytes = 0;
    this._txPackets = 0;
    this._txBytes = 0;
    this.lastAttachedSessionId = "";
    this.health = { maxGlitchMs: 0, uplinkDrops: 0 };
    const info = await this.client.join();
    this.startStatsLoop();
    return info;
  }

  async publishAudio(options?: PublishAudioOptions): Promise<Track> {
    const ssrc = (options?.ssrc ?? this.packetizer.ssrc) >>> 0;
    const pt = options?.payloadType ?? this.defaultPayloadType;
    if (ssrc !== this.packetizer.ssrc || pt !== this.packetizer.payloadType) {
      this.packetizer = new RtpAudioPacketizer({ ssrc, payloadType: pt });
      this.rtxHistory.clear();
      this.prev2Opus = undefined;
      this.prev1Opus = undefined;
    }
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

    this.muted = options?.muted ?? this.muted;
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
          dtx: options?.dtx ?? true,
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
  }

  async unpublishAudio(): Promise<void> {
    this.pauseAudioClock();
    this.publishedTrack = undefined;
    this.rtxHistory.clear();
    this.prev2Opus = undefined;
    this.prev1Opus = undefined;
    await this.client.publish([]);
  }

  async setMuted(muted: boolean): Promise<void> {
    this.muted = muted;
    if (muted) {
      this.pauseAudioClock();
      this.prev2Opus = undefined;
      this.prev1Opus = undefined;
    }
    if (this.publishedTrack) {
      this.publishedTrack = { ...this.publishedTrack, muted };
      await this.client.publish([this.publishedTrack]);
    }
  }

  /** Packetize and transmit one encoded Opus frame. Returns `false` when muted or not published. */
  sendAudioFrame(opusPayload: Uint8Array, durationSamples = 960, marker = false): boolean {
    if (this.muted || !this.publishedTrack) return false;
    if (this.audioPausedAt !== undefined) {
      const frameMs = (durationSamples * 1000) / this.clockRate;
      const frames = Math.floor((performance.now() - this.audioPausedAt) / frameMs);
      this.packetizer.skip(frames * durationSamples);
      this.audioPausedAt = undefined;
    }
    const seq = this.packetizer.nextSequence;
    const ts = this.packetizer.nextTimestamp;
    const primaryPkt = this.packetizer.packetize(opusPayload, durationSamples, marker);
    this.rtxHistory.store(seq, ts, marker, opusPayload);

    let outPkt = primaryPkt;
    if (this.redEnabled && this.client.usesDatagrams && this.prev1Opus) {
      if (seq === ((this.prev1Opus.seq + 1) & 0xffff)) {
        const prev: Array<{ ts: number; payload: Uint8Array }> = [];
        if (this.prev2Opus && this.prev1Opus.seq === ((this.prev2Opus.seq + 1) & 0xffff)) {
          prev.push({ ts: this.prev2Opus.ts, payload: this.prev2Opus.payload });
        }
        prev.push({ ts: this.prev1Opus.ts, payload: this.prev1Opus.payload });
        const liveMax = this.client.maxDatagramSize;
        const maxBytes = liveMax > 1 ? liveMax - 1 : undefined;
        const redPkt = packRedMultiPacket({
          redPt: this.redPayloadType || RED_PAYLOAD_TYPE,
          primaryPt: this.packetizer.payloadType,
          marker,
          seq,
          ts,
          ssrc: this.packetizer.ssrc,
          prev,
          currPayload: opusPayload,
          ...(maxBytes !== undefined ? { maxBytes } : {}),
        });
        if (redPkt) {
          outPkt = redPkt;
        }
      }
    }
    if (opusPayload.length > 0) {
      if (this.prev1Opus && seq === ((this.prev1Opus.seq + 1) & 0xffff)) {
        this.prev2Opus = this.prev1Opus;
      } else {
        this.prev2Opus = undefined;
      }
      this.prev1Opus = { seq, ts, payload: opusPayload.slice() };
    } else {
      this.prev2Opus = undefined;
      this.prev1Opus = undefined;
    }

    const ok = this.client.sendRTP(outPkt);
    if (ok) {
      this._txPackets++;
      this._txBytes += outPkt.byteLength;
    } else {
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

  private buildStatsReport(isFinal: boolean): StatsReport {
    this.statsSeq++;
    const tracks = [...this.rxStats.values()].slice(0, MAX_STATS_TRACKS);
    const health = { ...this.health };
    while (tracks.length > 0) {
      const candidate: StatsReport = {
        seq: this.statsSeq,
        ...(isFinal ? { isFinal: true } : {}),
        tracks,
        health,
      };
      try {
        if (encodeStatsReport(candidate).length <= MAX_STATS_FRAME) {
          return candidate;
        }
      } catch {
        // Shed trailing track until QST1 fits inside MAX_STATS_FRAME.
      }
      tracks.pop();
    }
    return {
      seq: this.statsSeq,
      ...(isFinal ? { isFinal: true } : {}),
      tracks: [],
      health,
    };
  }

  sendStatsNow(isFinal = false): StatsReport {
    const report = this.buildStatsReport(isFinal);
    this.client.sendStats(report);
    return report;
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

  networkChanged(): Promise<void> {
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
      finalReport = this.buildStatsReport(true);
    }
    this.seqDedup.clear();
    this.rtxHistory.clear();
    this.prev2Opus = undefined;
    this.prev1Opus = undefined;
    this.rxStats.clear();
    this._rxPackets = 0;
    this._rxBytes = 0;
    this._txPackets = 0;
    this._txBytes = 0;
    this.lastAttachedSessionId = "";
    this.health = { maxGlitchMs: 0, uplinkDrops: 0 };
    await this.client.leave(finalReport);
  }

  close(): void {
    this.stopStatsLoop();
    this.seqDedup.clear();
    this.rtxHistory.clear();
    this.prev2Opus = undefined;
    this.prev1Opus = undefined;
    this.rxStats.clear();
    this._rxPackets = 0;
    this._rxBytes = 0;
    this._txPackets = 0;
    this._txBytes = 0;
    this.lastAttachedSessionId = "";
    this.health = { maxGlitchMs: 0, uplinkDrops: 0 };
    this.client.close();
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
          this.muted = opt.paused;
          if (opt.paused) {
            this.pauseAudioClock();
            this.prev2Opus = undefined;
            this.prev1Opus = undefined;
          }
        }
      }
    }
    for (const rm of upd.remoteMutes) {
      if (rm.trackId === 0 || rm.trackId === this.audioTrackId) {
        this.muted = true;
        this.pauseAudioClock();
        this.prev2Opus = undefined;
        this.prev1Opus = undefined;
      }
      for (const fn of this.muteListeners) fn(rm);
    }
  }

  private handleInboundRtcp(raw: Uint8Array): void {
    if (!this.rtxEnabled || !this.publishedTrack || this.rtxSsrc === 0) return;
    const nacks = parseNacks(raw);
    if (nacks.length === 0) return;
    const primarySsrc = this.packetizer.ssrc >>> 0;
    const rtxPt = this.rtxPayloadType || RTX_PAYLOAD_TYPE;
    for (const n of nacks) {
      if ((n.mediaSsrc >>> 0) !== primarySsrc) continue;
      const entry = this.rtxHistory.lookup(n.seq);
      if (!entry) continue;
      const rtxPkt = packRtxPacket({
        rtxPt,
        marker: entry.marker,
        rtxSeq: this.rtxSeq,
        ts: entry.ts,
        rtxSsrc: this.rtxSsrc,
        origSeq: entry.seq,
        origPayload: entry.payload,
      });
      if (!rtxPkt) continue;
      this.rtxSeq = (this.rtxSeq + 1) & 0xffff;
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

  /**
   * 64-bit sliding bitmap deduplicator keyed by RTP uint16 seq using two 32-bit
   * ints (zero BigInt allocations, zero GC pressure on hot audio path).
   */
  private checkAndRecordSeq(key: string, seq: number): boolean {
    const s = seq & 0xffff;
    const st = this.seqDedup.get(key);
    if (!st) {
      if (this.seqDedup.size >= this.maxSeqDedupEntries) {
        const oldest = this.seqDedup.keys().next().value;
        if (oldest !== undefined) this.seqDedup.delete(oldest);
      }
      this.seqDedup.set(key, { maxSeq: s, hi: 0, lo: 1 });
      return true;
    }
    if (this.seqDedup.size > 128) {
      this.seqDedup.delete(key);
      this.seqDedup.set(key, st);
    }
    let diff = (s - st.maxSeq) & 0xffff;
    if (diff >= 0x8000) diff -= 0x10000;
    if (diff > 0) {
      if (diff > 3000) {
        st.maxSeq = s;
        st.hi = 0;
        st.lo = 1;
        return true;
      }
      if (diff > 1) this._sequenceGaps += diff - 1;
      if (diff >= 64) {
        st.hi = 0;
        st.lo = 1;
      } else if (diff >= 32) {
        st.hi = (st.lo << (diff - 32)) >>> 0;
        st.lo = 1;
      } else {
        st.hi = ((st.hi << diff) | (st.lo >>> (32 - diff))) >>> 0;
        st.lo = ((st.lo << diff) | 1) >>> 0;
      }
      st.maxSeq = s;
      return true;
    }
    const ago = -diff;
    if (ago > 3000) {
      st.maxSeq = s;
      st.hi = 0;
      st.lo = 1;
      return true;
    }
    if (ago >= 64) return false;
    if (ago >= 32) {
      const bit = (1 << (ago - 32)) >>> 0;
      if ((st.hi & bit) !== 0) return false;
      st.hi = (st.hi | bit) >>> 0;
      if (this._sequenceGaps > 0) this._sequenceGaps--;
      return true;
    }
    const bit = (1 << ago) >>> 0;
    if ((st.lo & bit) !== 0) return false;
    st.lo = (st.lo | bit) >>> 0;
    if (ago > 0 && this._sequenceGaps > 0) this._sequenceGaps--;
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
