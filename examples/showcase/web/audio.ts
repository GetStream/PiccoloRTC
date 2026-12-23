import type { InboundAudioFrame } from "/ts/src/browser.ts";

const PLAYOUT_WORKLET = `class PcmPlayout extends AudioWorkletProcessor{constructor(){super();this.c=24000;this.r=this.w=this.n=this.f=this.p=this.u=this.b=0;this.ring=new Float32Array(this.c);this.t=2880;this.m=9600;this.on=false;this.port.onmessage=({data:d})=>{if(d?.type==="reset"){this.r=this.w=this.n=this.f=0;this.on=false;return;}if(!(d instanceof Float32Array))return;for(let i=0;i<d.length;i++){if(this.n>=this.c){this.r=(this.r+1)%this.c;this.n--;}this.ring[this.w]=d[i];this.w=(this.w+1)%this.c;this.n++;}if(this.n>this.m){const k=this.n-this.t;this.r=(this.r+k)%this.c;this.n-=k;}};}process(_,o){const out=o[0]?.[0];if(!out)return true;if(!this.on){if(this.n<this.t){out.fill(0);return true;}this.on=true;this.f=0;}let s=false;for(let i=0;i<out.length;i++){if(this.n>0){let v=this.ring[this.r];this.r=(this.r+1)%this.c;this.n--;if(this.f<64)v*=this.f++/64;out[i]=v;this.p++;}else{out[i]=0;s=true;}}if(s){this.on=false;this.f=0;this.u++;}if(++this.b>=180){this.b=0;this.port.postMessage({playedMs:Math.round(this.p/48),underruns:this.u,bufferMs:Math.round(this.n/48)});}return true;}}registerProcessor("pcm-playout",PcmPlayout);`;
const MIC_TAP_WORKLET = `class PcmTap extends AudioWorkletProcessor{process(i){const c=i[0]?.[0];if(c)this.port.postMessage(c.slice());return true;}}registerProcessor("pcm-tap",PcmTap);`;

interface RxStream {
  ssrc: number; decoder?: AudioDecoder; worklet?: AudioWorkletNode;
  hasAnchor: boolean; lastRtpTs: number; unwrappedSamples: number; nextPlayTime: number;
  decErrors: number; lastSeenMs: number; playedMs: number; underruns: number; bufferMs: number;
}

export class WebOpusAudio {
  readonly supported = typeof AudioDecoder !== "undefined" && typeof AudioEncoder !== "undefined";
  playedMs = 0; underruns = 0; bufferMs = 60;

  private ctx?: AudioContext; private gain?: GainNode;
  private moduleReady?: Promise<boolean>; private workletReady = false; private workletFailed = false;
  private micTapLoaded = false; private streams = new Map<number, RxStream>();
  private smoothedRms = 0; private lastRxAt = 0; private onLevelCb?: (pct: number) => void;
  private micStream?: MediaStream; private micSource?: MediaStreamAudioSourceNode;
  private micNode?: AudioNode; private micEncoder?: AudioEncoder;

  unlock(speakerOn: boolean): AudioContext | undefined {
    if (typeof AudioContext === "undefined") return undefined;
    if (!this.ctx || this.ctx.state === "closed") {
      this.ctx = new AudioContext({ sampleRate: 48_000 });
      this.moduleReady = undefined; this.workletReady = false; this.workletFailed = false;
    }
    if (this.ctx.state === "suspended") void this.ctx.resume().catch(() => {});
    if (!this.gain) { this.gain = this.ctx.createGain(); this.gain.gain.value = speakerOn ? 1 : 0; this.gain.connect(this.ctx.destination); }
    void this.ensureWorklet();
    return this.ctx;
  }

  setSpeaker(on: boolean): void {
    if (!this.ctx || !this.gain) return;
    if (on && this.ctx.state === "suspended") void this.ctx.resume().catch(() => {});
    this.gain.gain.cancelScheduledValues(this.ctx.currentTime);
    this.gain.gain.setTargetAtTime(on ? 1 : 0, this.ctx.currentTime, 0.012);
  }

  decayMeter(onLevel: (pct: number) => void): void {
    if (Date.now() - this.lastRxAt > 260 && this.smoothedRms > 0.001) {
      this.smoothedRms *= 0.55;
      onLevel(this.smoothedRms < 0.002 ? 0 : Math.min(100, Math.round(this.smoothedRms * 360)));
    }
  }

  decode(frame: InboundAudioFrame, onLevel: (pct: number) => void): void {
    const now = Date.now(); this.lastRxAt = now;
    if (!this.supported || !this.ctx || !this.gain) return;
    this.onLevelCb = onLevel;
    const st = this.getStream(frame.packet.ssrc >>> 0, now); st.lastSeenMs = now;
    if (this.workletReady && !st.worklet) this.attachWorklet(st);
    if (!st.decoder || st.decoder.state === "closed") { if (st.decErrors < 12) this.initDec(st); else return; }
    if (!st.decoder || st.decoder.state !== "configured") return;
    const ts = frame.packet.timestamp >>> 0;
    if (!st.hasAnchor) { st.hasAnchor = true; st.lastRtpTs = ts; st.unwrappedSamples = 0; }
    else { const d = (ts - st.lastRtpTs) | 0; st.lastRtpTs = ts; st.unwrappedSamples += d > 0 && d <= 240_000 ? d : 960; }
    try {
      st.decoder.decode(new EncodedAudioChunk({ type: "key", timestamp: Math.round((st.unwrappedSamples * 1_000_000) / 48_000), data: frame.packet.payload }));
      st.decErrors = 0;
    } catch { this.recoverDec(st); }
  }

  async startMic(onOpus: (bytes: Uint8Array) => void, isMuted: () => boolean, onError: (msg: string) => void): Promise<void> {
    const ctx = this.ctx; if (!ctx || !this.supported) throw new Error("WebCodecs audio unavailable");
    this.micStream = await navigator.mediaDevices.getUserMedia({ audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true } });
    this.micEncoder = new AudioEncoder({ output: (ch) => { const b = new Uint8Array(ch.byteLength); ch.copyTo(b); onOpus(b); }, error: (e) => onError(e.message) });
    this.micEncoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 1, bitrate: 32_000 });
    this.micSource = ctx.createMediaStreamSource(this.micStream);
    let tsUs = 0;
    const enc = (s: Float32Array, sr: number) => {
      if (!this.micEncoder || this.micEncoder.state !== "configured" || isMuted()) return;
      this.micEncoder.encode(new AudioData({ format: "f32", sampleRate: sr, numberOfFrames: s.length, numberOfChannels: 1, timestamp: tsUs, data: s }));
      tsUs += Math.round((s.length / sr) * 1_000_000);
    };
    if (ctx.audioWorklet) {
      if (!this.micTapLoaded) {
        const u = URL.createObjectURL(new Blob([MIC_TAP_WORKLET], { type: "text/javascript" }));
        try { await ctx.audioWorklet.addModule(u); this.micTapLoaded = true; } finally { URL.revokeObjectURL(u); }
      }
      const n = new AudioWorkletNode(ctx, "pcm-tap"); n.port.onmessage = (e: MessageEvent<Float32Array>) => enc(e.data, ctx.sampleRate);
      this.micSource.connect(n); this.micNode = n;
    } else {
      const n = ctx.createScriptProcessor(1024, 1, 1); n.onaudioprocess = (e) => enc(e.inputBuffer.getChannelData(0), e.inputBuffer.sampleRate);
      this.micSource.connect(n); n.connect(ctx.destination); this.micNode = n;
    }
  }

  stopMic(): void {
    this.micSource?.disconnect(); this.micNode?.disconnect(); this.micSource = this.micNode = undefined;
    try { if (this.micEncoder && this.micEncoder.state !== "closed") this.micEncoder.close(); } catch { /* ignore */ }
    this.micEncoder = undefined; this.micStream?.getTracks().forEach((t) => t.stop()); this.micStream = undefined;
  }

  reset(): void {
    this.playedMs = this.underruns = this.smoothedRms = 0; this.bufferMs = 60;
    for (const st of this.streams.values()) this.dispose(st);
    this.streams.clear();
  }

  close(): void {
    this.stopMic(); this.reset(); this.gain = this.moduleReady = undefined;
    this.workletReady = this.workletFailed = this.micTapLoaded = false;
    if (this.ctx && this.ctx.state !== "closed") void this.ctx.close().catch(() => {});
    this.ctx = undefined;
  }

  private getStream(ssrc: number, now: number): RxStream {
    for (const [id, st] of this.streams) if (id !== ssrc && now - st.lastSeenMs > 15_000) { this.dispose(st); this.streams.delete(id); }
    const ex = this.streams.get(ssrc); if (ex) return ex;
    if (this.streams.size >= 16) {
      let oldId: number | undefined, oldAt = Infinity;
      for (const [id, st] of this.streams) if (st.lastSeenMs < oldAt) { oldAt = st.lastSeenMs; oldId = id; }
      if (oldId !== undefined) { this.dispose(this.streams.get(oldId)!); this.streams.delete(oldId); }
    }
    const st: RxStream = { ssrc, hasAnchor: false, lastRtpTs: 0, unwrappedSamples: 0, nextPlayTime: 0, decErrors: 0, lastSeenMs: now, playedMs: 0, underruns: 0, bufferMs: 60 };
    this.streams.set(ssrc, st); this.initDec(st); if (this.workletReady) this.attachWorklet(st);
    return st;
  }

  private dispose(st: RxStream): void {
    try { if (st.decoder && st.decoder.state !== "closed") st.decoder.close(); } catch { /* ignore */ }
    try { st.worklet?.disconnect(); } catch { /* ignore */ }
    st.decoder = st.worklet = undefined;
  }

  private ensureWorklet(): Promise<boolean> {
    if (this.workletReady) return Promise.resolve(true);
    if (this.workletFailed || !this.ctx?.audioWorklet) { this.workletFailed = true; return Promise.resolve(false); }
    if (!this.moduleReady) {
      const ctx = this.ctx, u = URL.createObjectURL(new Blob([PLAYOUT_WORKLET], { type: "text/javascript" }));
      this.moduleReady = ctx.audioWorklet.addModule(u).then(() => {
        if (this.ctx !== ctx) return false;
        this.workletReady = true; for (const st of this.streams.values()) if (!st.worklet) this.attachWorklet(st);
        return true;
      }).catch(() => { if (this.ctx === ctx) this.workletFailed = true; return false; }).finally(() => URL.revokeObjectURL(u));
    }
    return this.moduleReady;
  }

  private attachWorklet(st: RxStream): void {
    if (!this.ctx || !this.gain || !this.workletReady || st.worklet) return;
    try {
      const n = new AudioWorkletNode(this.ctx, "pcm-playout", { numberOfInputs: 0, numberOfOutputs: 1, outputChannelCount: [1] });
      n.port.onmessage = ({ data }: MessageEvent<{ playedMs: number; underruns: number; bufferMs: number }>) => {
        st.playedMs = data.playedMs; st.underruns = data.underruns; st.bufferMs = data.bufferMs; this.syncStats();
      };
      n.connect(this.gain); st.worklet = n;
    } catch { this.workletFailed = true; }
  }

  private syncStats(): void {
    let mp = 0, tu = 0, mb = 0;
    for (const st of this.streams.values()) { mp = Math.max(mp, st.playedMs); tu += st.underruns; mb = Math.max(mb, st.bufferMs); }
    this.playedMs = mp; this.underruns = tu; this.bufferMs = this.streams.size ? mb : 60;
  }

  private initDec(st: RxStream): void {
    try {
      st.decoder = new AudioDecoder({ output: (d) => this.onPCM(st, d), error: () => this.recoverDec(st) });
      st.decoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 1 });
    } catch { /* ignore */ }
  }

  private recoverDec(st: RxStream): void {
    st.decErrors++;
    try { if (st.decoder && st.decoder.state !== "closed") st.decoder.close(); } catch { /* ignore */ }
    st.decoder = undefined;
    if (st.decErrors < 12 && this.streams.get(st.ssrc) === st) this.initDec(st);
  }

  private onPCM(st: RxStream, data: AudioData): void {
    const frames = data.numberOfFrames, sr = data.sampleRate || 48_000, pcm = new Float32Array(frames);
    try { data.copyTo(pcm, { planeIndex: 0, format: "f32-planar" }); } catch { try { data.copyTo(pcm, { planeIndex: 0 }); } catch { data.close(); return; } }
    data.close();
    if (this.streams.get(st.ssrc) !== st) return;
    let sum = 0; for (let i = 0; i < frames; i++) sum += pcm[i]! * pcm[i]!;
    this.smoothedRms = this.smoothedRms * 0.6 + Math.sqrt(sum / Math.max(1, frames)) * 0.4;
    this.onLevelCb?.(Math.min(100, Math.round(this.smoothedRms * 360)));
    if (st.worklet) { st.worklet.port.postMessage(pcm, [pcm.buffer]); return; }
    if (!this.ctx || !this.gain) return;
    const buf = this.ctx.createBuffer(1, frames, sr); buf.copyToChannel(pcm, 0);
    const src = this.ctx.createBufferSource(); src.buffer = buf; src.connect(this.gain);
    const now = this.ctx.currentTime;
    if (st.nextPlayTime < now + 0.01 || st.nextPlayTime > now + 0.22) st.nextPlayTime = now + 0.04;
    src.start(st.nextPlayTime); st.nextPlayTime += buf.duration; st.playedMs += Math.round(buf.duration * 1000);
    this.syncStats();
  }
}
