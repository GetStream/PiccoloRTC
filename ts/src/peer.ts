import { PiccoloClient, type PiccoloClientConfig } from "./client.ts";
import { parseRtpPacket, RtpAudioPacketizer } from "./rtp.ts";
import {
  CodecId,
  DEFAULT_OPUS_CHANNELS,
  DEFAULT_OPUS_CLOCK_RATE,
  DEFAULT_OPUS_PAYLOAD_TYPE,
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
}

function randomNonZeroU32(): number {
  const buf = new Uint32Array(1);
  crypto.getRandomValues(buf);
  return (buf[0]! >>> 0) || 1;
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
  private _grants: CallGrants | undefined;
  private statsTimer: ReturnType<typeof setInterval> | undefined;
  private statsSeq = 0;
  private readonly rxStats = new Map<number, TrackRxStats>();
  private health: AudioHealthStats = { maxGlitchMs: 0, uplinkDrops: 0 };
  private readonly audioListeners = new Set<(frame: InboundAudioFrame) => void>();
  private readonly grantsListeners = new Set<(grants: CallGrants) => void>();
  private readonly muteListeners = new Set<(mute: RemoteMute) => void>();

  constructor(config: PiccoloPeerConfig) {
    this.client = new PiccoloClient(config);
    this.audioTrackId = config.audioTrackId ?? 1;
    this.defaultPayloadType = config.audioPayloadType ?? DEFAULT_OPUS_PAYLOAD_TYPE;
    this.clockRate = config.audioClockRate ?? DEFAULT_OPUS_CLOCK_RATE;
    this.channels = config.audioChannels ?? DEFAULT_OPUS_CHANNELS;
    this.statsIntervalMs = config.statsIntervalMs ?? 2_000;
    this.packetizer = new RtpAudioPacketizer({
      ssrc: config.audioSsrc ?? randomNonZeroU32(),
      payloadType: this.defaultPayloadType,
    });

    this.client.setMediaSink({
      onRTP: (raw) => this.handleInboundRtp(raw),
    });
    this.client.on("attached", (ev) => {
      if (ev.info.sessionUpdate) this.applySessionUpdate(ev.info.sessionUpdate);
    });
    this.client.on("session_update", (ev) => this.applySessionUpdate(ev.update));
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
    const info = await this.client.join();
    this.startStatsLoop();
    return info;
  }

  async publishAudio(options?: PublishAudioOptions): Promise<Track> {
    const ssrc = options?.ssrc ?? this.packetizer.ssrc;
    const pt = options?.payloadType ?? this.defaultPayloadType;
    if (ssrc !== this.packetizer.ssrc || pt !== this.packetizer.payloadType) {
      this.packetizer = new RtpAudioPacketizer({ ssrc, payloadType: pt });
    }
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
          clockRate: this.clockRate,
          channels: this.channels,
          ...(options?.dtx !== undefined ? { dtx: options.dtx } : {}),
        },
      ],
      layers: [{ ssrc }],
    };
    this.publishedTrack = track;
    await this.client.publish([track]);
    return track;
  }

  async unpublishAudio(): Promise<void> {
    this.publishedTrack = undefined;
    await this.client.publish([]);
  }

  async setMuted(muted: boolean): Promise<void> {
    this.muted = muted;
    if (this.publishedTrack) {
      this.publishedTrack = { ...this.publishedTrack, muted };
      await this.client.publish([this.publishedTrack]);
    }
  }

  /** Packetize and transmit one encoded Opus frame. Returns `false` when muted or not published. */
  sendAudioFrame(opusPayload: Uint8Array, durationSamples = 960, marker = false): boolean {
    if (this.muted || !this.publishedTrack) return false;
    const pkt = this.packetizer.packetize(opusPayload, durationSamples, marker);
    const ok = this.client.sendRTP(pkt);
    if (!ok) this.health.uplinkDrops++;
    return ok;
  }

  recordRxStats(stats: TrackRxStats): void {
    this.rxStats.set(stats.trackId, { ...stats });
  }

  recordAudioHealth(health: Partial<AudioHealthStats>): void {
    if (health.maxGlitchMs !== undefined) {
      this.health.maxGlitchMs = Math.max(this.health.maxGlitchMs, health.maxGlitchMs);
    }
    if (health.uplinkDrops !== undefined) {
      this.health.uplinkDrops = health.uplinkDrops;
    }
  }

  sendStatsNow(isFinal = false): StatsReport {
    this.statsSeq++;
    const report: StatsReport = {
      seq: this.statsSeq,
      ...(isFinal ? { isFinal: true } : {}),
      tracks: [...this.rxStats.values()].slice(0, 16),
      health: { ...this.health },
    };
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
      this.statsSeq++;
      finalReport = {
        seq: this.statsSeq,
        isFinal: true,
        tracks: [...this.rxStats.values()].slice(0, 16),
        health: { ...this.health },
      };
    }
    await this.client.leave(finalReport);
  }

  close(): void {
    this.stopStatsLoop();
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
        }
      }
    }
    for (const rm of upd.remoteMutes) {
      if (rm.trackId === this.audioTrackId) {
        this.muted = true;
      }
      for (const fn of this.muteListeners) fn(rm);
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
    const participant = this.client.participantById(route.participantId);
    const frame: InboundAudioFrame = { route, participant, packet, raw };
    for (const fn of this.audioListeners) fn(frame);
  }

  private startStatsLoop(): void {
    if (this.statsIntervalMs <= 0 || this.statsTimer !== undefined) return;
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
