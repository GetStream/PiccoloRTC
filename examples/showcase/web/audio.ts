import type { InboundAudioFrame } from "/ts/src/browser.ts";

const PLAYOUT_WORKLET = `
class PcmPlayout extends AudioWorkletProcessor {
  constructor() {
    super();
    this.cap = 24000; this.ring = new Float32Array(this.cap);
    this.r = 0; this.w = 0; this.n = 0; this.target = 2880; this.max = 9600;
    this.playing = false; this.fade = 0; this.played = 0; this.underruns = 0; this.blocks = 0;
    this.port.onmessage = ({ data: m }) => {
      if (m?.type === "reset") { this.r = this.w = this.n = this.fade = 0; this.playing = false; return; }
      if (!(m instanceof Float32Array)) return;
      for (let i = 0; i < m.length; i++) {
        if (this.n >= this.cap) { this.r = (this.r + 1) % this.cap; this.n--; }
        this.ring[this.w] = m[i]; this.w = (this.w + 1) % this.cap; this.n++;
      }
      if (this.n > this.max) { const d = this.n - this.target; this.r = (this.r + d) % this.cap; this.n -= d; }
    };
  }
  process(_in, outputs) {
    const out = outputs[0]?.[0]; if (!out) return true;
    if (!this.playing) { if (this.n < this.target) { out.fill(0); return true; } this.playing = true; this.fade = 0; }
    let starved = false;
    for (let i = 0; i < out.length; i++) {
      if (this.n > 0) {
        let s = this.ring[this.r]; this.r = (this.r + 1) % this.cap; this.n--;
        if (this.fade < 64) s *= this.fade++ / 64;
        out[i] = s; this.played++;
      } else { out[i] = 0; starved = true; }
    }
    if (starved) { this.playing = false; this.fade = 0; this.underruns++; }
    if (++this.blocks >= 180) {
      this.blocks = 0;
      this.port.postMessage({ playedMs: Math.round(this.played / 48), underruns: this.underruns, bufferMs: Math.round(this.n / 48) });
    }
    return true;
  }
}
registerProcessor("pcm-playout", PcmPlayout);`;

const MIC_TAP_WORKLET = `
class PcmTap extends AudioWorkletProcessor {
  process(inputs) { const ch = inputs[0]?.[0]; if (ch) this.port.postMessage(ch.slice()); return true; }
}
registerProcessor("pcm-tap", PcmTap);`;

const MAX_RX_STREAMS = 16;
const IDLE_EVICT_MS = 15_000;

interface RxStream {
  ssrc: number;
  decoder?: AudioDecoder;
  worklet?: AudioWorkletNode;
  hasAnchor: boolean;
  lastRtpTs: number;
  unwrappedSamples: number;
  nextPlayTime: number;
  decErrors: number;
  lastSeenMs: number;
  playedMs: number;
  underruns: number;
  bufferMs: number;
}

export class WebOpusAudio {
  readonly supported = typeof AudioDecoder !== "undefined" && typeof AudioEncoder !== "undefined";
  playedMs = 0;
  underruns = 0;
  bufferMs = 60;

  private ctx?: AudioContext;
  private gain?: GainNode;
  private workletModulePromise?: Promise<boolean>;
  private workletReady = false;
  private workletFailed = false;
  private micTapLoaded = false;
  private streams = new Map<number, RxStream>();
  private smoothedRms = 0;
  private lastRxAt = 0;
  private onLevelCb?: (pct: number) => void;

  private micStream?: MediaStream;
  private micSource?: MediaStreamAudioSourceNode;
  private micNode?: AudioNode;
  private micEncoder?: AudioEncoder;

  unlock(speakerOn: boolean): AudioContext | undefined {
    if (typeof AudioContext === "undefined") return undefined;
    if (!this.ctx || this.ctx.state === "closed") {
      this.ctx = new AudioContext({ sampleRate: 48_000 });
      this.workletModulePromise = undefined;
      this.workletReady = false;
      this.workletFailed = false;
    }
    if (this.ctx.state === "suspended") void this.ctx.resume().catch(() => {});
    if (!this.gain) {
      this.gain = this.ctx.createGain();
      this.gain.gain.value = speakerOn ? 1 : 0;
      this.gain.connect(this.ctx.destination);
    }
    void this.ensureWorkletModule();
    return this.ctx;
  }

  setSpeaker(on: boolean): void {
    if (!this.ctx || !this.gain) return;
    if (on && this.ctx.state === "suspended") void this.ctx.resume().catch(() => {});
    const now = this.ctx.currentTime;
    this.gain.gain.cancelScheduledValues(now);
    this.gain.gain.setTargetAtTime(on ? 1 : 0, now, 0.012);
  }

  decayMeter(onLevel: (pct: number) => void): void {
    if (Date.now() - this.lastRxAt > 260 && this.smoothedRms > 0.001) {
      this.smoothedRms *= 0.55;
      onLevel(this.smoothedRms < 0.002 ? 0 : Math.min(100, Math.round(this.smoothedRms * 360)));
    }
  }

  decode(frame: InboundAudioFrame, onLevel: (pct: number) => void): void {
    const now = Date.now();
    this.lastRxAt = now;
    if (!this.supported || !this.ctx || !this.gain) return;
    this.onLevelCb = onLevel;

    const ssrc = frame.packet.ssrc >>> 0;
    const stream = this.getOrCreateStream(ssrc, now);
    stream.lastSeenMs = now;
    if (this.workletReady && !stream.worklet) this.attachWorklet(stream);
    if (!stream.decoder || stream.decoder.state === "closed") {
      if (stream.decErrors < 12) this.initDecoder(stream);
      else return;
    }
    if (!stream.decoder || stream.decoder.state !== "configured") return;

    const rtpTs = frame.packet.timestamp >>> 0;
    if (!stream.hasAnchor) {
      stream.hasAnchor = true; stream.lastRtpTs = rtpTs; stream.unwrappedSamples = 0;
    } else {
      const delta = (rtpTs - stream.lastRtpTs) | 0;
      stream.lastRtpTs = rtpTs;
      stream.unwrappedSamples += delta > 0 && delta <= 48_000 * 5 ? delta : 960;
    }
    try {
      stream.decoder.decode(new EncodedAudioChunk({
        type: "key",
        timestamp: Math.round((stream.unwrappedSamples * 1_000_000) / 48_000),
        data: frame.packet.payload,
      }));
      stream.decErrors = 0;
    } catch {
      this.recoverDecoder(stream);
    }
  }

  async startMic(onOpus: (bytes: Uint8Array) => void, isMuted: () => boolean, onError: (msg: string) => void): Promise<void> {
    const ctx = this.ctx;
    if (!ctx || !this.supported) throw new Error("WebCodecs audio unavailable");
    this.micStream = await navigator.mediaDevices.getUserMedia({
      audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true },
    });
    this.micEncoder = new AudioEncoder({
      output: (ch) => { const b = new Uint8Array(ch.byteLength); ch.copyTo(b); onOpus(b); },
      error: (e) => onError(e.message),
    });
    this.micEncoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 1, bitrate: 32_000 });
    this.micSource = ctx.createMediaStreamSource(this.micStream);
    let tsUs = 0;
    const encode = (samples: Float32Array, sr: number) => {
      if (!this.micEncoder || this.micEncoder.state !== "configured" || isMuted()) return;
      this.micEncoder.encode(new AudioData({ format: "f32", sampleRate: sr, numberOfFrames: samples.length, numberOfChannels: 1, timestamp: tsUs, data: samples }));
      tsUs += Math.round((samples.length / sr) * 1_000_000);
    };
    if (ctx.audioWorklet) {
      if (!this.micTapLoaded) {
        const url = URL.createObjectURL(new Blob([MIC_TAP_WORKLET], { type: "text/javascript" }));
        try { await ctx.audioWorklet.addModule(url); this.micTapLoaded = true; } finally { URL.revokeObjectURL(url); }
      }
      const node = new AudioWorkletNode(ctx, "pcm-tap");
      node.port.onmessage = (e: MessageEvent<Float32Array>) => encode(e.data, ctx.sampleRate);
      this.micSource.connect(node);
      this.micNode = node;
    } else {
      const node = ctx.createScriptProcessor(1024, 1, 1);
      node.onaudioprocess = (e) => encode(e.inputBuffer.getChannelData(0), e.inputBuffer.sampleRate);
      this.micSource.connect(node);
      node.connect(ctx.destination);
      this.micNode = node;
    }
  }

  stopMic(): void {
    this.micSource?.disconnect(); this.micSource = undefined;
    this.micNode?.disconnect(); this.micNode = undefined;
    try { if (this.micEncoder && this.micEncoder.state !== "closed") this.micEncoder.close(); } catch { /* ignore */ }
    this.micEncoder = undefined;
    this.micStream?.getTracks().forEach((t) => t.stop());
    this.micStream = undefined;
  }

  reset(): void {
    this.playedMs = 0; this.underruns = 0; this.bufferMs = 60; this.smoothedRms = 0;
    for (const st of this.streams.values()) this.disposeStream(st);
    this.streams.clear();
  }

  close(): void {
    this.stopMic();
    this.reset();
    this.gain = undefined;
    this.workletModulePromise = undefined;
    this.workletReady = false;
    this.workletFailed = false;
    this.micTapLoaded = false;
    if (this.ctx && this.ctx.state !== "closed") void this.ctx.close().catch(() => {});
    this.ctx = undefined;
  }

  private getOrCreateStream(ssrc: number, now: number): RxStream {
    for (const [id, st] of this.streams) {
      if (id !== ssrc && now - st.lastSeenMs > IDLE_EVICT_MS) {
        this.disposeStream(st);
        this.streams.delete(id);
      }
    }
    const existing = this.streams.get(ssrc);
    if (existing) return existing;
    if (this.streams.size >= MAX_RX_STREAMS) {
      let oldestId: number | undefined;
      let oldestMs = Infinity;
      for (const [id, st] of this.streams) {
        if (st.lastSeenMs < oldestMs) { oldestMs = st.lastSeenMs; oldestId = id; }
      }
      if (oldestId !== undefined) {
        const old = this.streams.get(oldestId);
        if (old) this.disposeStream(old);
        this.streams.delete(oldestId);
      }
    }
    const st: RxStream = {
      ssrc, hasAnchor: false, lastRtpTs: 0, unwrappedSamples: 0,
      nextPlayTime: 0, decErrors: 0, lastSeenMs: now,
      playedMs: 0, underruns: 0, bufferMs: 60,
    };
    this.streams.set(ssrc, st);
    this.initDecoder(st);
    if (this.workletReady) this.attachWorklet(st);
    return st;
  }

  private disposeStream(st: RxStream): void {
    try { if (st.decoder && st.decoder.state !== "closed") st.decoder.close(); } catch { /* ignore */ }
    st.decoder = undefined;
    try { st.worklet?.disconnect(); } catch { /* ignore */ }
    st.worklet = undefined;
  }

  private ensureWorkletModule(): Promise<boolean> {
    if (this.workletReady) return Promise.resolve(true);
    if (this.workletFailed || !this.ctx) return Promise.resolve(false);
    if (!this.ctx.audioWorklet) { this.workletFailed = true; return Promise.resolve(false); }
    if (!this.workletModulePromise) {
      const ctx = this.ctx;
      const url = URL.createObjectURL(new Blob([PLAYOUT_WORKLET], { type: "text/javascript" }));
      this.workletModulePromise = ctx.audioWorklet.addModule(url)
        .then(() => {
          if (this.ctx !== ctx) return false;
          this.workletReady = true;
          for (const st of this.streams.values()) {
            if (!st.worklet) this.attachWorklet(st);
          }
          return true;
        })
        .catch(() => {
          if (this.ctx === ctx) this.workletFailed = true;
          return false;
        })
        .finally(() => URL.revokeObjectURL(url));
    }
    return this.workletModulePromise;
  }

  private attachWorklet(st: RxStream): void {
    if (!this.ctx || !this.gain || !this.workletReady || st.worklet) return;
    try {
      const node = new AudioWorkletNode(this.ctx, "pcm-playout", { numberOfInputs: 0, numberOfOutputs: 1, outputChannelCount: [1] });
      node.port.onmessage = ({ data }: MessageEvent<{ playedMs: number; underruns: number; bufferMs: number }>) => {
        st.playedMs = data.playedMs; st.underruns = data.underruns; st.bufferMs = data.bufferMs;
        this.updateAggregateStats();
      };
      node.connect(this.gain);
      st.worklet = node;
    } catch {
      this.workletFailed = true;
    }
  }

  private updateAggregateStats(): void {
    let maxPlayed = 0, totalUnderruns = 0, maxBuf = 0;
    for (const st of this.streams.values()) {
      if (st.playedMs > maxPlayed) maxPlayed = st.playedMs;
      totalUnderruns += st.underruns;
      if (st.bufferMs > maxBuf) maxBuf = st.bufferMs;
    }
    this.playedMs = maxPlayed;
    this.underruns = totalUnderruns;
    this.bufferMs = this.streams.size > 0 ? maxBuf : 60;
  }

  private initDecoder(st: RxStream): void {
    try {
      st.decoder = new AudioDecoder({ output: (d) => this.onPCM(st, d), error: () => this.recoverDecoder(st) });
      st.decoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 1 });
    } catch { /* ignore */ }
  }

  private recoverDecoder(st: RxStream): void {
    st.decErrors++;
    try { if (st.decoder && st.decoder.state !== "closed") st.decoder.close(); } catch { /* ignore */ }
    st.decoder = undefined;
    if (st.decErrors < 12 && this.streams.get(st.ssrc) === st) this.initDecoder(st);
  }

  private onPCM(st: RxStream, data: AudioData): void {
    const frames = data.numberOfFrames, sr = data.sampleRate || 48_000;
    const pcm = new Float32Array(frames);
    try { data.copyTo(pcm, { planeIndex: 0, format: "f32-planar" }); }
    catch { try { data.copyTo(pcm, { planeIndex: 0 }); } catch { data.close(); return; } }
    data.close();
    if (this.streams.get(st.ssrc) !== st) return;
    let sumSq = 0;
    for (let i = 0; i < frames; i++) sumSq += pcm[i]! * pcm[i]!;
    this.smoothedRms = this.smoothedRms * 0.6 + Math.sqrt(sumSq / Math.max(1, frames)) * 0.4;
    this.onLevelCb?.(Math.min(100, Math.round(this.smoothedRms * 360)));
    if (st.worklet) { st.worklet.port.postMessage(pcm, [pcm.buffer]); return; }
    if (!this.ctx || !this.gain) return;
    const buf = this.ctx.createBuffer(1, frames, sr);
    buf.copyToChannel(pcm, 0);
    const src = this.ctx.createBufferSource();
    src.buffer = buf; src.connect(this.gain);
    const now = this.ctx.currentTime;
    if (st.nextPlayTime < now + 0.01 || st.nextPlayTime > now + 0.22) st.nextPlayTime = now + 0.04;
    src.start(st.nextPlayTime);
    st.nextPlayTime += buf.duration;
    st.playedMs += Math.round(buf.duration * 1000);
    this.updateAggregateStats();
  }
}
