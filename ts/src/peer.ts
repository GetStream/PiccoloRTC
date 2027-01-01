import { parseRtcpCompound, reportRtt } from "./rtcp.ts";
import { PiccoloClient, type PiccoloClientConfig } from "./client.ts";
import { newSeqWindow, recordSeq, type SeqWindow } from "./seq-window.ts";
import { encodeStatsReport } from "./qst1.ts";
import {
  AdaptiveRed,
  BitrateController,
  MIN_RTP_HEADER,
  packRedMultiPacket,
  packRtxPacket,
  parseRtpPacket,
  RED_PAYLOAD_TYPE,
  RTX_PAYLOAD_TYPE,
  RtpAudioPacketizer,
  RtxHistory,
} from "./rtp.ts";

const RTX_COOLDOWN_MS = 40;
/** Above this RTT a retransmission misses the default 200 ms playout delay limit. */
const RTX_USEFUL_RTT_MS = 160;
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

interface ReporterState {
  cumulativeLost: number;
  minRttMs: number | undefined;
  minRttAtMs: number;
  lastRttAtMs: number | undefined;
}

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
  private serverPaused = false;
  private audioPausedAt: number | undefined;
  private redEnabled = true;
  private rtxEnabled = true;
  private redPayloadType = RED_PAYLOAD_TYPE;
  private rtxPayloadType = RTX_PAYLOAD_TYPE;
  private rtxSsrc = 0;
  private rtxSeq = 0;
  private readonly rtxHistory = new RtxHistory();
  private readonly adaptiveRed = new AdaptiveRed();
  private readonly bitrateController: BitrateController;
  private readonly onTargetBitrate: ((bps: number) => void) | undefined;
  private appliedBitrateBps: number;
  private readonly prevOpus: Array<{ seq: number; ts: number; payload: Uint8Array }> = [];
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
  private lastReportMs = -Infinity;
  private readonly reporters = new Map<number, ReporterState>();
  private lastSentDtx = false;
  private dtxSkipped = false;
  private primaryPackets = 0;
  private srOctets = 0;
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
    this.bitrateController = new BitrateController(
      config.audioBitrateBps ?? BitrateController.DEFAULT_OPUS_BPS,
    );
    this.onTargetBitrate = config.onTargetBitrate;
    this.appliedBitrateBps = this.bitrateController.evaluate(0, 0).opusBitrateBps;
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
    return this.muted || this.serverPaused;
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

  /** Pre-warm the transport connection while `Idle` so `join()` skips dial RTT. */
  preconnect(url?: string): Promise<void> {
    return this.client.preconnect(url);
  }

  async join(): Promise<AttachedInfo> {
    this.resetMediaState();
    const info = await this.client.join();
    this.startStatsLoop();
    return info;
  }

  async publishAudio(options?: PublishAudioOptions): Promise<Track> {
    const ssrc = (options?.ssrc ?? this.packetizer.ssrc) >>> 0;
    const pt = options?.payloadType ?? this.defaultPayloadType;
    if (ssrc !== this.packetizer.ssrc || pt !== this.packetizer.payloadType) {
      this.packetizer = new RtpAudioPacketizer({ ssrc, payloadType: pt });
      this.resetSender();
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
    this.prevOpus.length = 0;
    this.lastSentDtx = false;
    this.dtxSkipped = false;
  }

  async unpublishAudio(): Promise<void> {
    this.pauseAudioClock();
    this.publishedTrack = undefined;
    this.resetSender();
    await this.client.publish([]);
  }

  async setMuted(muted: boolean): Promise<void> {
    this.muted = muted;
    if (muted) {
      this.pauseAudioClock();
    } else {
      this.serverPaused = false;
    }
    if (this.publishedTrack) {
      this.publishedTrack = { ...this.publishedTrack, muted };
      await this.client.publish([this.publishedTrack]);
    }
  }

  /** Packetize and transmit one encoded Opus frame. Returns `false` when muted or not published. */
  sendAudioFrame(opusPayload: Uint8Array, durationSamples = 960, marker = false): boolean {
    if (this.muted || this.serverPaused || !this.publishedTrack) return false;
    const isDtx = opusPayload.length === 1;
    if (isDtx) {
      this.prevOpus.length = 0;
      if (this.lastSentDtx) {
        this.packetizer.skip(durationSamples);
        this.dtxSkipped = true;
        return false;
      }
      this.lastSentDtx = true;
    } else {
      this.lastSentDtx = false;
    }
    let skipped = false;
    if (this.audioPausedAt !== undefined) {
      const frameMs = (durationSamples * 1000) / this.clockRate;
      const frames = Math.floor((performance.now() - this.audioPausedAt) / frameMs);
      if (frames > 0) {
        this.packetizer.skip(frames * durationSamples);
        skipped = true;
      }
      this.audioPausedAt = undefined;
    }
    const seq = this.packetizer.nextSequence;
    const ts = this.packetizer.nextTimestamp;
    const pktMarker = marker || skipped || this.dtxSkipped;
    this.dtxSkipped = false;
    const primaryPkt = this.packetizer.packetize(opusPayload, durationSamples, pktMarker);
    this.rtxHistory.store(seq, ts, pktMarker, opusPayload);

    const nowMs = Math.floor(performance.now());
    const redEnabledQuic = this.redEnabled && this.client.usesDatagrams;
    const requestedDepth = redEnabledQuic ? this.redDepth(nowMs) : 0;
    const decision = this.bitrateController.evaluate(requestedDepth, nowMs);
    if (Math.abs(decision.opusBitrateBps - this.appliedBitrateBps) >= 2_000) {
      this.appliedBitrateBps = decision.opusBitrateBps;
      this.onTargetBitrate?.(decision.opusBitrateBps);
    }
    const targetDepth = redEnabledQuic ? decision.redDepth : 0;
    let outPkt = primaryPkt;
    let sentRed = false;
    if (redEnabledQuic && targetDepth > 0 && this.prevOpus.length > 0) {
      const maxBack = Math.min(targetDepth, this.prevOpus.length, 3);
      const prev: Array<{ ts: number; payload: Uint8Array }> = [];
      let expectedSeq = (seq - 1) & 0xffff;
      for (let step = 0; step < maxBack; step++) {
        const entry = this.prevOpus[this.prevOpus.length - 1 - step]!;
        if (entry.seq === expectedSeq) {
          prev.push({ ts: entry.ts, payload: entry.payload });
          expectedSeq = (expectedSeq - 1) & 0xffff;
        } else {
          break;
        }
      }
      if (prev.length > 0) {
        prev.reverse();
        const liveMax = this.client.maxDatagramSize;
        const maxBytes = liveMax > 1 ? liveMax - 1 : undefined;
        const redPkt = packRedMultiPacket({
          redPt: this.redPayloadType || RED_PAYLOAD_TYPE,
          primaryPt: this.packetizer.payloadType,
          marker: pktMarker,
          seq,
          ts,
          ssrc: this.packetizer.ssrc,
          prev,
          currPayload: opusPayload,
          ...(maxBytes !== undefined ? { maxBytes } : {}),
        });
        if (redPkt) {
          outPkt = redPkt;
          sentRed = true;
        }
      }
    }
    if (opusPayload.length > 1) {
      const last = this.prevOpus[this.prevOpus.length - 1];
      if (!last || last.seq !== ((seq - 1) & 0xffff)) {
        this.prevOpus.length = 0;
      }
      this.prevOpus.push({ seq, ts, payload: new Uint8Array(opusPayload) });
      if (this.prevOpus.length > 3) {
        this.prevOpus.shift();
      }
    } else {
      this.prevOpus.length = 0;
    }

    let ok = this.client.sendRTP(outPkt);
    if (!ok && sentRed) {
      outPkt = primaryPkt;
      ok = this.client.sendRTP(primaryPkt);
    }
    if (ok) {
      this._txPackets++;
      this._txBytes += outPkt.byteLength;
      this.primaryPackets++;
      this.srOctets += outPkt.byteLength - MIN_RTP_HEADER;
      if (nowMs - this.lastReportMs >= 500) {
        this.lastReportMs = nowMs;
        const sr = new DataView(new ArrayBuffer(28));
        sr.setUint32(0, 0x80c80006); // RFC 3550 SR, no report blocks.
        sr.setUint32(4, this.packetizer.ssrc);
        sr.setUint32(8, Math.floor(nowMs / 1000));
        sr.setUint32(12, (nowMs % 1000) * 2 ** 32 / 1000);
        sr.setUint32(16, ts);
        sr.setUint32(20, this.primaryPackets);
        sr.setUint32(24, this.srOctets);
        this.client.sendRTCP(new Uint8Array(sr.buffer));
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

  private buildStatsReport(isFinal: boolean): StatsReport {
    this.statsSeq++;
    const allTracks = [...this.rxStats.values()];
    let tracks: TrackRxStats[];
    if (allTracks.length <= MAX_STATS_TRACKS) {
      tracks = allTracks;
    } else {
      const start = this.statsTrackCursor % allTracks.length;
      this.statsTrackCursor = (start + MAX_STATS_TRACKS) % allTracks.length;
      tracks = [];
      for (let i = 0; i < MAX_STATS_TRACKS; i++) {
        tracks.push(allTracks[(start + i) % allTracks.length]!);
      }
    }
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

  /** Recommended Opus encoder bitrate (bps) after RED coupling and congestion control. */
  get recommendedBitrateBps(): number {
    const nowMs = Math.floor(performance.now());
    return this.bitrateController.evaluate(
      this.redEnabled && this.client.usesDatagrams ? this.redDepth(nowMs) : 0,
      nowMs,
    ).opusBitrateBps;
  }

  private redDepth(nowMs: number): number {
    // The slowest active listener decides.
    let rttMs = 0;
    for (const r of this.reporters.values()) {
      if (
        r.lastRttAtMs !== undefined &&
        nowMs >= r.lastRttAtMs &&
        nowMs - r.lastRttAtMs <= BitrateController.RTT_WINDOW_MS
      ) {
        rttMs = Math.max(rttMs, r.minRttMs ?? 0);
      }
    }
    return this.adaptiveRed.depth(
      nowMs,
      this.bitrateController.baseRedDepth(nowMs),
      rttMs > RTX_USEFUL_RTT_MS,
    );
  }

  networkChanged(): Promise<void> {
    this.bitrateController.onPathChanged();
    for (const r of this.reporters.values()) {
      r.minRttMs = undefined;
      r.lastRttAtMs = undefined;
    }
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
    this.resetMediaState();
    await this.client.leave(finalReport);
  }

  close(): void {
    this.stopStatsLoop();
    this.resetMediaState();
    this.client.close();
  }

  private resetSender(): void {
    this.lastReportMs = -Infinity;
    this.reporters.clear();
    this.lastSentDtx = false;
    this.dtxSkipped = false;
    this.primaryPackets = this.srOctets = 0;
    this.rtxHistory.clear();
    this.adaptiveRed.reset();
    this.bitrateController.reset();
    this.prevOpus.length = 0;
  }

  private resetMediaState(): void {
    this.seqDedup.clear();
    this.resetSender();
    this.rxStats.clear();
    this.statsTrackCursor = 0;
    this._duplicatesDropped = 0;
    this._sequenceGaps = 0;
    this._rxPackets = 0;
    this._rxBytes = 0;
    this._txPackets = 0;
    this._txBytes = 0;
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
  }

  private handleInboundRtcp(raw: Uint8Array): void {
    if (!this.publishedTrack) return;
    const primarySsrc = this.packetizer.ssrc >>> 0;
    const parsed = parseRtcpCompound(raw, primarySsrc);
    if (!parsed) return;
    const nowMs = Math.floor(performance.now());
    const view = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
    for (let i = 0; i < parsed.reports.length; i++) {
      const rb = parsed.reports[i]!;
      const reporter = parsed.reportSenders[i]! >>> 0;
      const frac = raw[rb + 4]!;
      const rawLost = (raw[rb + 5]! << 16) | (raw[rb + 6]! << 8) | raw[rb + 7]!;
      const cumLost = (rawLost & 0x80_0000) !== 0 ? rawLost - 0x100_0000 : rawLost;
      const prev = this.reporters.get(reporter);
      const outageGap = prev !== undefined && cumLost - prev.cumulativeLost >= RtxHistory.SIZE;
      if (prev) {
        this.reporters.delete(reporter);
      } else if (this.reporters.size >= 32) {
        const oldest = this.reporters.keys().next().value;
        if (oldest !== undefined) this.reporters.delete(oldest);
      }
      const state: ReporterState = {
        cumulativeLost: cumLost,
        minRttMs: prev?.minRttMs,
        minRttAtMs: prev?.minRttAtMs ?? 0,
        lastRttAtMs: prev?.lastRttAtMs,
      };
      this.reporters.set(reporter, state);
      let rttMs = reportRtt(view, rb, nowMs);
      if (rttMs !== undefined && rttMs > 0) {
        if (
          state.minRttMs === undefined ||
          rttMs <= state.minRttMs ||
          nowMs - state.minRttAtMs >= BitrateController.RTT_WINDOW_MS
        ) {
          state.minRttMs = rttMs;
          state.minRttAtMs = nowMs;
        }
        state.lastRttAtMs = nowMs;
        // Queueing above this listener's own baseline, so that listeners at different
        // distances do not look like a queue.
        rttMs = 1 + rttMs - state.minRttMs;
      }
      if (outageGap) {
        if (rttMs !== undefined && rttMs > 0) {
          this.bitrateController.onRtt(rttMs, nowMs);
        }
        continue;
      }
      this.adaptiveRed.onReceiverReport(frac, nowMs);
      this.bitrateController.onFeedback(frac, rttMs, nowMs);
    }
    const nacks = parsed.nacks;
    let lostForSelf = 0;
    let uniqueLost = 0;
    for (const n of nacks) {
      if ((n.mediaSsrc >>> 0) === primarySsrc) {
        lostForSelf++;
        if (this.rtxHistory.markNacked(n.seq)) uniqueLost++;
      }
    }
    if (uniqueLost > 0) {
      this.adaptiveRed.onNack(uniqueLost, nowMs);
    }
    if (!this.rtxEnabled || this.rtxSsrc === 0 || lostForSelf === 0) return;
    const rtxPt = this.rtxPayloadType || RTX_PAYLOAD_TYPE;
    const seenRtx = new Set<number>();
    let rtxSent = 0;
    for (const n of nacks) {
      if (rtxSent >= 16) break;
      if ((n.mediaSsrc >>> 0) !== primarySsrc) continue;
      const seq = n.seq & 0xffff;
      if (seenRtx.has(seq)) continue;
      seenRtx.add(seq);
      const entry = this.rtxHistory.lookup(seq);
      if (!entry) continue;
      if (
        entry.lastRtxSentMs !== undefined &&
        nowMs >= entry.lastRtxSentMs &&
        nowMs - entry.lastRtxSentMs < RTX_COOLDOWN_MS
      ) {
        continue;
      }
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
        entry.lastRtxSentMs = nowMs;
        this._txPackets++;
        this._txBytes += rtxPkt.byteLength;
        rtxSent++;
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
