import type {
  AudioAdapter,
  AudioAdapterStats,
  AudioDevice,
  AudioLevels,
  AudioProcessor,
  AudioRoute,
  AudioSource,
  DecodeFrameMeta,
} from "./call.ts";
import type { InboundAudioFrame } from "./types.ts";
import { opusPacketDuration48k } from "./rtp.ts";
import {
  loadMediaWasm,
  PLAYOUT_FRAME,
  PLAYOUT_HOLD,
  PLAYOUT_LOST,
  PLAYOUT_SILENCE,
  PLAYOUT_STRETCH,
  TSM_COMPRESS,
  TSM_EXPAND,
  TSM_NORMAL,
  type MediaWasm,
  type WasmJitterBuffer,
  type WasmLevelTracker,
} from "./wasm-media.ts";

const PLAYOUT_WORKLET = `
class PcmPlayout extends AudioWorkletProcessor {
  constructor() {
    super();
    this.ring = new Float32Array(24000);
    this.read = this.write = this.count = this.phase = 0;
    this.played = this.underruns = this.blocks = 0;
    this.fade = this.last = this.tail = 0;
    this.active = this.dtx = this.stopped = false;
    this.startSamples = 2880;
    this.maxSamples = 9600;
    this.trimSamples = 2880;
    this.port.onmessage = ({ data }) => {
      if (data?.type === "stop") { this.stopped = true; return; }
      if (data?.type === "dtx") { this.dtx = true; return; }
      if (data?.type === "mode") {
        const jd = Boolean(data.jitterDriven);
        this.startSamples = jd ? 960 : 2880;
        this.maxSamples = jd ? 14400 : 9600;
        this.trimSamples = jd ? 1920 : 2880;
        return;
      }
      if (!(data instanceof Float32Array)) return;
      this.dtx = false;
      const size = this.ring.length;
      for (let i = 0; i < data.length; i++) {
        this.ring[this.write] = data[i];
        this.write = (this.write + 1) % size;
      }
      this.count += data.length;
      if (this.count > this.maxSamples) {
        this.count = this.trimSamples;
        this.read = (this.write + size - this.count) % size;
      }
    };
  }

  process(_, outputs) {
    if (this.stopped) return false;
    const out = outputs[0]?.[0];
    if (!out) return true;
    if (!this.active && (this.count >= this.startSamples || (this.dtx && this.count > 0))) {
      this.active = true;
      this.phase = this.fade = 0;
    }
    const size = this.ring.length;
    for (let i = 0; i < out.length; i++) {
      if (this.active && !this.count) {
        this.active = false;
        this.tail = 64;
        if (!this.dtx) this.underruns++;
        this.dtx = false;
      }
      if (!this.active) {
        out[i] = this.tail ? this.last * (--this.tail / 64) : 0;
        continue;
      }
      // Keep fractional source position across render quanta without rounding drift.
      let value = this.ring[this.read];
      if (this.phase && this.count > 1) {
        value += (this.ring[(this.read + 1) % size] - value) * this.phase / sampleRate;
      }
      this.phase += 48000;
      const step = Math.min(this.count, Math.floor(this.phase / sampleRate));
      this.phase -= step * sampleRate;
      this.read = (this.read + step) % size;
      this.count -= step;
      this.played += step;
      this.last = out[i] = value * Math.min(1, ++this.fade / 64);
    }
    if (++this.blocks >= 180) {
      this.blocks = 0;
      this.port.postMessage({
        playedMs: Math.round(this.played / 48),
        underruns: this.underruns,
        bufferMs: Math.round(this.count / 48),
      });
    }
    return true;
  }
}
registerProcessor("pcm-playout", PcmPlayout);`;
const MIC_TAP_WORKLET = `
class PcmTap extends AudioWorkletProcessor {
  constructor() {
    super();
    this.stopped = false;
    this.port.onmessage = ({ data }) => {
      if (data?.type === "stop") this.stopped = true;
    };
  }
  process(i) {
    if (this.stopped) return false;
    const c = i[0]?.[0];
    if (c) this.port.postMessage(c.slice());
    return true;
  }
}
registerProcessor("pcm-tap", PcmTap);`;

const REORDER_BUFFER_FRAMES = 3;
const MAX_TS_JUMP = 240_000;
const REORDER_FLUSH_MS = 50;
const OPUS_SAMPLE_RATES = new Set([8_000, 12_000, 16_000, 24_000, 48_000]);

function isOpusDtx(payload: Uint8Array): boolean {
  return (
    payload.length <= 2 ||
    (payload.length === 3 && payload[0] === 0xf8 && payload[1] === 0xff && payload[2] === 0xfe)
  );
}

interface ReorderItem {
  ts: number;
  seq?: number;
  dtx?: boolean;
  payload: Uint8Array;
}

function monoNowMs(): number {
  return typeof performance !== "undefined" ? performance.now() : Date.now();
}

function parseAudioLevelExt(
  profile: number | undefined,
  data: Uint8Array | undefined,
): { dbov: number; voice: boolean } | undefined {
  if (profile !== 0xbede || !data) return undefined;
  let i = 0;
  while (i < data.length) {
    const b = data[i]!;
    if (b === 0) {
      i++;
      continue;
    }
    const id = b >>> 4;
    if (id === 15) break;
    const len = (b & 0x0f) + 1;
    i++;
    if (i + len > data.length) break;
    if (id === 1 && len === 1) {
      const v = data[i]!;
      return { voice: (v & 0x80) !== 0, dbov: v & 0x7f };
    }
    i += len;
  }
  return undefined;
}

interface RxStream {
  ssrc: number;
  decoder: AudioDecoder | undefined;
  worklet: AudioWorkletNode | undefined;
  wasmJitter: WasmJitterBuffer | undefined;
  wasmLevel: WasmLevelTracker | undefined;
  ordered: boolean;
  useVarPath: boolean;
  lastTsmMs: number;
  tsmByTs: Map<number, number>;
  jitterMs: number;
  hasAnchor: boolean;
  lastRtpTs: number;
  unwrappedSamples: number;
  hasDecoded: boolean;
  lastDecodedTs: number;
  reorder: ReorderItem[];
  flushTimer: ReturnType<typeof setTimeout> | undefined;
  pendingDtx: boolean;
  nextPlayTime: number;
  decErrors: number;
  lastSeenMs: number;
  basePlayedMs: number;
  playedMs: number;
  underruns: number;
  bufferMs: number;
  workletEstMs: number;
  workletEstAt: number;
  pendingConcealFrames: number;
  smoothedRms: number;
  level: number;
}

type SinkAudioContext = AudioContext & { setSinkId?: (id: string) => Promise<void> };

const DEFAULT_NOTES = [440, 554.37, 659.25];
const SAMPLE_RATE = 48_000;
const FRAME_SAMPLES = 960;

const rmsPct = (pcm: Float32Array): number => {
  let sum = 0;
  for (let i = 0; i < pcm.length; i++) sum += pcm[i]! * pcm[i]!;
  return Math.min(100, Math.round(Math.sqrt(sum / Math.max(1, pcm.length)) * 360));
};

function safeClose(codec?: { state: string; close(): void }): void {
  try {
    if (codec && codec.state !== "closed") codec.close();
  } catch {
    /* ignore */
  }
}

function decayRms(rms: number): [nextRms: number, level: number] {
  const decayed = rms * 0.55;
  if (decayed < 0.002) return [0, 0];
  return [decayed, Math.min(100, Math.round(decayed * 360))];
}

function guessAudioRoute(label: string): AudioRoute {
  const s = label.toLowerCase();
  if (/bluetooth|airpods|hands-free|beats|buds|sony wh|sony wf|bose/.test(s)) return "bluetooth";
  if (/headset|headphone|earphone|wired|usb|line out|3\.5mm|jack/.test(s)) return "wired";
  if (/earpiece|receiver|handset/.test(s)) return "earpiece";
  if (/speaker|built-in|internal|default/.test(s)) return "speaker";
  return "unknown";
}

/**
 * Built-in soft pulsed chime `AudioSource` (440 / 554.37 / 659.25 Hz).
 * Useful for testing uplink Opus audio without a physical microphone.
 */
export function createToneSource(notes: readonly number[] = DEFAULT_NOTES): AudioSource {
  let sample = 0;
  const tau = Math.PI * 2;
  return {
    sampleRate: SAMPLE_RATE,
    frameSamples: FRAME_SAMPLES,
    nextFrame(out: Float32Array): void {
      for (let i = 0; i < out.length; i++) {
        const t = sample++ / SAMPLE_RATE;
        const cycle = t % 1.0;
        const env = cycle < 0.75 ? Math.sin((cycle / 0.75) * Math.PI) * 0.22 : 0;
        const freq = notes[Math.floor(t) % notes.length] ?? 440;
        out[i] = env * (0.75 * Math.sin(tau * freq * t) + 0.25 * Math.sin(tau * freq * 2 * t));
      }
    },
    reset(): void {
      sample = 0;
    },
  };
}

export interface BrowserAudioAdapterOptions {
  /**
   * Enable Opus DTX in the WebCodecs encoder (default `false`). Chrome drops DTX frames without
   * leaving a gap in its chunk timestamps, so the RTP clock falls behind after every pause and
   * receivers discard the start of the next phrase as late.
   */
  dtx?: boolean;
  /**
   * Optional custom `media-web` WASM module/bytes, or `false` to disable the Rust WASM
   * jitter/TSM/level engine and use the fixed JS fallback buffer.
   */
  wasm?: BufferSource | WebAssembly.Module | false;
}

/**
 * Zero-dependency browser audio adapter powered by WebCodecs (`AudioDecoder` /
 * `AudioEncoder`) and `AudioWorklet` playout rings.
 */
export class BrowserAudioAdapter implements AudioAdapter {
  readonly supported = typeof AudioDecoder !== "undefined" && typeof AudioEncoder !== "undefined";

  private readonly dtx: boolean;
  private wasm: MediaWasm | undefined;
  private wasmDisposed = false;
  private txLevelTracker: WasmLevelTracker | undefined;
  private playoutTimer: ReturnType<typeof setInterval> | undefined;
  private targetBitrate = 32_000;
  private encoderSampleRate = SAMPLE_RATE;
  private ctx: AudioContext | undefined;
  private gain: GainNode | undefined;
  private moduleReady: Promise<boolean> | undefined;
  private workletReady = false;
  private workletFailed = false;
  private micTapLoaded = false;
  private streams = new Map<number, RxStream>();
  private outputMuted = false;
  private echoCancellation = true;
  private inputDeviceId: string | null = null;
  private outputDeviceId: string | null = null;
  private smoothedRms = 0;
  private rxLevel = 0;
  private txLevel = 0;
  private lastRxAt = 0;
  private decayTimer: ReturnType<typeof setInterval> | undefined;
  private levelListeners = new Set<(levels: AudioLevels) => void>();
  private participantLevelListeners = new Set<(ssrc: number, level: number) => void>();

  private micStream: MediaStream | undefined;
  private micSource: MediaStreamAudioSourceNode | undefined;
  private micNode: AudioNode | undefined;
  private micEncoder: AudioEncoder | undefined;
  private micGen = 0;
  private captureProcessor: AudioProcessor | null = null;
  private processorNode: AudioNode | undefined;

  private sourceTimer: ReturnType<typeof setInterval> | undefined;
  private sourceEncoder: AudioEncoder | undefined;
  private encodedSamples = 0;

  private playedMs = 0;
  private underruns = 0;
  private bufferMs = 60;

  constructor(options?: BrowserAudioAdapterOptions) {
    this.dtx = options?.dtx ?? false;
    if (options?.wasm !== false) {
      void loadMediaWasm(options?.wasm)
        .then((mod) => {
          if (!mod || this.wasmDisposed) return;
          this.wasm = mod;
          try {
            this.txLevelTracker ??= mod.createLevelTracker();
            for (const st of this.streams.values()) {
              this.attachWasm(st);
            }
            if (this.streams.size > 0) this.ensurePlayoutTimer();
          } catch {
            // Leave JS fallback active if WASM allocation fails.
          }
        })
        .catch(() => {
          // Leave JS fallback active.
        });
    }
  }

  onLevels(handler: (levels: AudioLevels) => void): () => void {
    this.levelListeners.add(handler);
    return () => this.levelListeners.delete(handler);
  }

  onParticipantLevel(handler: (ssrc: number, level: number) => void): () => void {
    this.participantLevelListeners.add(handler);
    return () => this.participantLevelListeners.delete(handler);
  }

  unlock(outputMuted = this.outputMuted): void {
    if (this.outputMuted !== outputMuted) this.setOutputMuted(outputMuted);
    if (typeof AudioContext === "undefined") return;
    if (!this.ctx || this.ctx.state === "closed") {
      this.ctx = new AudioContext({ sampleRate: SAMPLE_RATE });
      this.moduleReady = undefined;
      this.workletReady = false;
      this.workletFailed = false;
      this.micTapLoaded = false;
      this.gain = undefined;
    }
    if (this.ctx.state === "suspended") void this.ctx.resume().catch(() => {});
    if (this.outputDeviceId !== null) {
      void (this.ctx as SinkAudioContext).setSinkId?.(this.outputDeviceId)?.catch(() => {});
    }
    if (!this.gain) {
      this.gain = this.ctx.createGain();
      this.gain.gain.value = outputMuted ? 0 : 1;
      this.gain.connect(this.ctx.destination);
    }
    this.ensureDecayTimer();
    void this.ensureWorklet();
  }

  setOutputMuted(muted: boolean): void {
    this.outputMuted = muted;
    if (!this.ctx || !this.gain) return;
    if (!muted && this.ctx.state === "suspended") void this.ctx.resume().catch(() => {});
    const g = this.gain.gain;
    const t = this.ctx.currentTime;
    if (typeof g.cancelAndHoldAtTime === "function") g.cancelAndHoldAtTime(t);
    else g.cancelScheduledValues(t);
    g.setTargetAtTime(muted ? 0 : 1, t, 0.012);
  }

  listInputDevices(): Promise<AudioDevice[]> {
    return this.listDevices("input");
  }

  listOutputDevices(): Promise<AudioDevice[]> {
    return this.listDevices("output");
  }

  private async listDevices(kind: "input" | "output"): Promise<AudioDevice[]> {
    if (typeof navigator === "undefined" || !navigator.mediaDevices?.enumerateDevices) {
      return [];
    }
    const target = kind === "input" ? "audioinput" : "audiooutput";
    const devices = await navigator.mediaDevices.enumerateDevices();
    return devices
      .filter((d) => d.kind === target)
      .map((d) => ({
        id: d.deviceId,
        name: d.label,
        kind,
        route: guessAudioRoute(d.label),
      }));
  }

  async setInputDevice(deviceId: string | null): Promise<void> {
    const oldStream = this.micStream;
    const oldSource = this.micSource;
    const tapNode = this.micNode;
    const ctx = this.ctx;
    if (!oldStream || !oldSource || !tapNode || !ctx) {
      this.inputDeviceId = deviceId;
      return;
    }
    const nextStream = await navigator.mediaDevices.getUserMedia({
      audio: this.micConstraints(deviceId),
    });
    if (this.ctx !== ctx || this.micStream !== oldStream || this.micNode !== tapNode) {
      nextStream.getTracks().forEach((t) => t.stop());
      return;
    }
    let nextSource: MediaStreamAudioSourceNode | undefined;
    try {
      nextSource = ctx.createMediaStreamSource(nextStream);
      nextSource.connect(this.processorNode ?? tapNode);
    } catch (err) {
      try {
        nextSource?.disconnect();
      } catch {
        /* ignore */
      }
      nextStream.getTracks().forEach((t) => t.stop());
      throw err;
    }
    try {
      oldSource.disconnect();
    } catch {
      /* ignore */
    }
    oldStream.getTracks().forEach((t) => t.stop());
    this.micStream = nextStream;
    this.micSource = nextSource;
    this.inputDeviceId = deviceId;
  }

  async setOutputDevice(deviceId: string | null): Promise<void> {
    if (this.ctx && this.ctx.state !== "closed") {
      await (this.ctx as SinkAudioContext).setSinkId?.(deviceId ?? "");
    }
    this.outputDeviceId = deviceId;
  }

  async setEchoCancellation(enabled: boolean): Promise<void> {
    this.echoCancellation = enabled;
    for (const track of this.micStream?.getAudioTracks() ?? []) {
      if (typeof track.applyConstraints === "function") {
        await track.applyConstraints({ echoCancellation: enabled });
      }
    }
  }

  setProcessor(processor: AudioProcessor | null): void {
    this.captureProcessor = processor;
    if (!this.micSource || !this.micNode) return;
    try {
      this.processorNode?.disconnect();
    } catch {
      /* ignore */
    }
    try {
      this.micSource.disconnect();
    } catch {
      /* ignore */
    }
    this.processorNode = undefined;
    this.connectMicGraph(this.micSource, this.micNode);
  }

  decode(frame: InboundAudioFrame, meta?: DecodeFrameMeta): void {
    const now = monoNowMs();
    this.lastRxAt = now;
    if (!this.supported || !this.ctx || !this.gain) return;
    const st = this.getStream(frame.packet.ssrc >>> 0, now, meta?.ordered ?? false);
    st.lastSeenMs = now;
    if (meta?.ordered !== undefined && meta.ordered !== st.ordered) {
      st.ordered = meta.ordered;
      if (st.wasmJitter && !st.useVarPath && this.wasm) {
        st.wasmJitter.dispose();
        st.wasmJitter = this.wasm.createJitter({
          minDelayMs: 40,
          maxDelayMs: 200,
          startDelayMs: 40,
          catchup: st.ordered,
        });
        st.jitterMs = 0;
      }
    }
    if (this.workletReady && !st.worklet) this.attachWorklet(st);
    const payload = frame.packet.payload;
    const ts = frame.packet.timestamp >>> 0;
    const dtx = isOpusDtx(payload);
    const dur = dtx ? FRAME_SAMPLES : opusPacketDuration48k(payload);
    if (dur !== undefined && dur !== FRAME_SAMPLES && !st.useVarPath) {
      st.useVarPath = true;
      if (st.wasmJitter) {
        st.wasmJitter.dispose();
        st.wasmJitter = undefined;
        st.jitterMs = 0;
        st.worklet?.port.postMessage({ type: "mode", jitterDriven: false });
      }
    }

    const kind = meta?.retransmit ? "retransmit" : meta?.recovered ? "redundant" : "primary";
    const extLevel =
      kind === "primary"
        ? parseAudioLevelExt(frame.packet.extensionProfile, frame.packet.extensionData)
        : undefined;

    if (st.wasmJitter && !st.useVarPath) {
      const accepted = st.wasmJitter.push(frame.packet.sequenceNumber, ts, payload, now, {
        dtx,
        kind,
      });
      if (accepted && extLevel && st.wasmLevel) {
        st.wasmLevel.recordExt(extLevel.dbov, extLevel.voice, now);
      }
      this.ensureDecayTimer();
      this.ensurePlayoutTimer();
      return;
    }

    if (extLevel && st.wasmLevel) {
      st.wasmLevel.recordExt(extLevel.dbov, extLevel.voice, now);
    }

    if (dtx) {
      this.flushReorder(st);
      st.pendingDtx = true;
      if (!st.decoder || st.decoder.state !== "configured" || (st.decoder.decodeQueueSize ?? 0) === 0) {
        st.worklet?.port.postMessage({ type: "dtx" });
        st.pendingDtx = false;
      }
      return;
    }

    if (st.hasDecoded) {
      const behind = (ts - st.lastDecodedTs) | 0;
      if (behind <= 0 && behind >= -MAX_TS_JUMP) return;
      if (Math.abs(behind) > MAX_TS_JUMP) {
        this.clearFlushTimer(st);
        st.reorder.length = 0;
        st.hasDecoded = false;
        st.hasAnchor = false;
      }
    } else if (st.reorder.length > 0 && Math.abs((ts - st.reorder[0]!.ts) | 0) > MAX_TS_JUMP) {
      this.clearFlushTimer(st);
      st.reorder.length = 0;
    }

    let insertAt = st.reorder.length;
    for (let i = 0; i < st.reorder.length; i++) {
      const diff = (ts - st.reorder[i]!.ts) | 0;
      if (diff === 0) return;
      if (diff < 0) {
        insertAt = i;
        break;
      }
    }
    st.pendingDtx = false;
    st.reorder.splice(insertAt, 0, {
      ts,
      seq: frame.packet.sequenceNumber,
      dtx,
      payload: payload.slice(),
    });

    while (st.reorder.length > REORDER_BUFFER_FRAMES) {
      const next = st.reorder.shift()!;
      this.decodeOrdered(st, next.ts, next.payload);
    }

    this.clearFlushTimer(st);
    if (st.reorder.length > 0) {
      st.flushTimer = setTimeout(() => this.flushReorder(st), REORDER_FLUSH_MS);
    }
  }

  private clearFlushTimer(st: RxStream): void {
    if (st.flushTimer !== undefined) {
      clearTimeout(st.flushTimer);
      st.flushTimer = undefined;
    }
  }

  private flushReorder(st: RxStream): void {
    this.clearFlushTimer(st);
    if (this.streams.get(st.ssrc) !== st) return;
    while (st.reorder.length > 0) {
      const next = st.reorder.shift()!;
      this.decodeOrdered(st, next.ts, next.payload);
    }
  }

  private decodeOrdered(
    st: RxStream,
    ts: number,
    payload: Uint8Array,
    timescale = TSM_NORMAL,
  ): void {
    if (!st.decoder || st.decoder.state === "closed") {
      if (st.decErrors < 12) this.initDec(st);
      else return;
    }
    if (!st.decoder || st.decoder.state !== "configured") return;
    if (!st.hasAnchor) {
      st.hasAnchor = true;
      st.lastRtpTs = ts;
      st.unwrappedSamples = 0;
    } else {
      const d = (ts - st.lastRtpTs) | 0;
      st.lastRtpTs = ts;
      st.unwrappedSamples += d > 0 && d <= MAX_TS_JUMP ? d : FRAME_SAMPLES;
    }
    st.hasDecoded = true;
    st.lastDecodedTs = ts;
    const chunkTsUs = Math.round((st.unwrappedSamples * 1_000_000) / SAMPLE_RATE);
    if (timescale === TSM_EXPAND || timescale === TSM_COMPRESS) {
      if (st.tsmByTs.size >= 32) {
        const oldest = st.tsmByTs.keys().next().value;
        if (oldest !== undefined) st.tsmByTs.delete(oldest);
      }
      st.tsmByTs.set(chunkTsUs, timescale);
    }
    try {
      st.decoder.decode(
        new EncodedAudioChunk({
          type: "key",
          timestamp: chunkTsUs,
          data: payload,
        }),
      );
    } catch {
      st.tsmByTs.delete(chunkTsUs);
      this.recoverDec(st);
    }
  }

  async startMic(
    onOpus: (bytes: Uint8Array) => void,
    isMuted: () => boolean,
    onError: (msg: string) => void,
  ): Promise<void> {
    this.stopMic();
    this.stopSource();
    const ctx = this.ctx;
    if (!ctx || !this.supported) throw new Error("WebCodecs audio unavailable");
    const gen = ++this.micGen;
    const stream = await navigator.mediaDevices.getUserMedia({
      audio: this.micConstraints(this.inputDeviceId),
    });
    if (gen !== this.micGen || this.ctx !== ctx) {
      stream.getTracks().forEach((t) => t.stop());
      return;
    }
    this.micStream = stream;
    try {
      const encRate = OPUS_SAMPLE_RATES.has(ctx.sampleRate) ? ctx.sampleRate : 48_000;
      this.micResamplePhase = 0;
      this.micResamplePrev = 0;
      this.micEncoder = this.createOpusEncoder(encRate, onOpus, onError);
      this.micSource = ctx.createMediaStreamSource(stream);
      const enc = (s: Float32Array, sr: number) => {
        if (!this.micEncoder || this.micEncoder.state !== "configured") return;
        if (isMuted()) {
          this.txLevelTracker?.forceSilence();
          this.setTxLevel(0);
          return;
        }
        const pcm = sr === this.encoderSampleRate ? s : this.resampleMicPcm(s, sr);
        if (pcm.length > 0) {
          this.encodePcm(this.micEncoder, pcm, this.encoderSampleRate);
        }
      };
      if (ctx.audioWorklet) {
        if (!this.micTapLoaded) {
          const u = URL.createObjectURL(new Blob([MIC_TAP_WORKLET], { type: "text/javascript" }));
          try {
            await ctx.audioWorklet.addModule(u);
          } finally {
            URL.revokeObjectURL(u);
          }
          if (this.ctx !== ctx) {
            if (gen === this.micGen) this.stopMic();
            return;
          }
          this.micTapLoaded = true;
          if (gen !== this.micGen) {
            return;
          }
        }
        const n = new AudioWorkletNode(ctx, "pcm-tap");
        n.port.onmessage = (e: MessageEvent<Float32Array>) => enc(e.data, ctx.sampleRate);
        this.connectMicGraph(this.micSource, n);
        this.micNode = n;
      } else {
        const n = ctx.createScriptProcessor(1024, 1, 1);
        n.onaudioprocess = (e) => enc(e.inputBuffer.getChannelData(0), e.inputBuffer.sampleRate);
        this.connectMicGraph(this.micSource, n);
        n.connect(ctx.destination);
        this.micNode = n;
      }
    } catch (err) {
      if (gen === this.micGen) this.stopMic();
      throw err;
    }
  }

  stopMic(): void {
    this.micGen++;
    if (this.micNode) {
      if ("port" in this.micNode) {
        const port = (this.micNode as AudioWorkletNode).port;
        try {
          port.postMessage({ type: "stop" });
        } catch {
          /* ignore */
        }
        port.onmessage = null;
        try {
          port.close();
        } catch {
          /* ignore */
        }
      }
      if ("onaudioprocess" in this.micNode) {
        (this.micNode as ScriptProcessorNode).onaudioprocess = null;
      }
    }
    try {
      this.processorNode?.disconnect();
    } catch {
      /* ignore */
    }
    this.processorNode = undefined;
    this.micSource?.disconnect();
    this.micNode?.disconnect();
    this.micSource = this.micNode = undefined;
    safeClose(this.micEncoder);
    this.micEncoder = undefined;
    this.micStream?.getTracks().forEach((t) => t.stop());
    this.micStream = undefined;
    this.micResamplePhase = 0;
    this.micResamplePrev = 0;
    this.txLevelTracker?.reset();
    this.setTxLevel(0);
  }

  async startSource(
    source: AudioSource,
    onOpus: (bytes: Uint8Array) => void,
    isMuted: () => boolean,
    onError: (msg: string) => void,
  ): Promise<void> {
    this.stopMic();
    this.stopSource();
    if (!this.supported) throw new Error("WebCodecs AudioEncoder unavailable");
    source.reset?.();
    this.sourceEncoder = this.createOpusEncoder(source.sampleRate, onOpus, onError);
    const pcm = new Float32Array(source.frameSamples);
    const intervalMs = Math.max(10, Math.round((source.frameSamples / source.sampleRate) * 1000));
    this.sourceTimer = setInterval(() => {
      if (!this.sourceEncoder || this.sourceEncoder.state !== "configured") return;
      if (isMuted()) {
        this.txLevelTracker?.forceSilence();
        this.setTxLevel(0);
        return;
      }
      source.nextFrame(pcm);
      this.encodePcm(this.sourceEncoder, pcm, source.sampleRate);
    }, intervalMs);
  }

  stopSource(): void {
    if (this.sourceTimer !== undefined) {
      clearInterval(this.sourceTimer);
      this.sourceTimer = undefined;
    }
    safeClose(this.sourceEncoder);
    this.sourceEncoder = undefined;
    this.txLevelTracker?.reset();
    this.setTxLevel(0);
  }

  stats(): AudioAdapterStats {
    return { playedMs: this.playedMs, underruns: this.underruns, bufferMs: this.bufferMs };
  }

  trackStats(ssrc: number): AudioAdapterStats | undefined {
    const st = this.streams.get(ssrc >>> 0);
    if (!st) return undefined;
    return { playedMs: st.playedMs, underruns: st.underruns, bufferMs: st.bufferMs };
  }

  reset(): void {
    if (this.playoutTimer !== undefined) {
      clearInterval(this.playoutTimer);
      this.playoutTimer = undefined;
    }
    this.txLevelTracker?.reset();
    this.playedMs = 0;
    this.underruns = 0;
    this.bufferMs = 60;
    this.smoothedRms = 0;
    this.rxLevel = 0;
    this.txLevel = 0;
    for (const st of this.streams.values()) this.dispose(st);
    this.streams.clear();
    this.emitLevels();
  }

  close(): void {
    this.wasmDisposed = true;
    this.stopMic();
    this.stopSource();
    if (this.decayTimer !== undefined) {
      clearInterval(this.decayTimer);
      this.decayTimer = undefined;
    }
    this.reset();
    this.txLevelTracker?.dispose();
    this.txLevelTracker = undefined;
    this.levelListeners.clear();
    this.participantLevelListeners.clear();
    this.gain = this.moduleReady = undefined;
    this.workletReady = this.workletFailed = this.micTapLoaded = false;
    if (this.ctx && this.ctx.state !== "closed") void this.ctx.close().catch(() => {});
    this.ctx = undefined;
  }

  private connectMicGraph(source: AudioNode, tap: AudioNode): void {
    if (this.captureProcessor !== null && typeof this.captureProcessor !== "function") {
      this.processorNode = this.captureProcessor;
      source.connect(this.processorNode);
      this.processorNode.connect(tap);
    } else {
      source.connect(tap);
    }
  }

  private createOpusEncoder(
    sampleRate: number,
    onOpus: (bytes: Uint8Array) => void,
    onError: (msg: string) => void,
  ): AudioEncoder {
    const enc = new AudioEncoder({
      output: (ch) => {
        const b = new Uint8Array(ch.byteLength);
        ch.copyTo(b);
        onOpus(b);
      },
      error: (e) => onError(e.message),
    });
    this.encodedSamples = 0;
    this.encoderSampleRate = sampleRate;
    this.configureEncoder(enc);
    return enc;
  }

  setTargetBitrate(bps: number): void {
    if (bps === this.targetBitrate) return;
    this.targetBitrate = bps;
    const enc = this.micEncoder ?? this.sourceEncoder;
    if (enc?.state === "configured") this.configureEncoder(enc);
  }

  private configureEncoder(enc: AudioEncoder): void {
    const baseConfig: AudioEncoderConfig = {
      codec: "opus",
      sampleRate: this.encoderSampleRate,
      numberOfChannels: 1,
      bitrate: this.targetBitrate,
    };
    try {
      enc.configure({
        ...baseConfig,
        opus: {
          format: "opus",
          frameDuration: 20_000,
          useinbandfec: true,
          usedtx: this.dtx,
        },
      });
    } catch {
      enc.configure(baseConfig);
    }
  }

  private micResamplePhase = 0;
  private micResamplePrev = 0;

  private resampleMicPcm(src: Float32Array, inRate: number): Float32Array {
    const outRate = this.encoderSampleRate;
    if (inRate === outRate || src.length === 0) return src;
    const step = inRate / outRate;
    const out: number[] = [];
    let pos = this.micResamplePhase;
    while (pos < src.length - 1) {
      let sample: number;
      if (pos < 0) {
        const frac = pos + 1;
        sample = this.micResamplePrev + (src[0]! - this.micResamplePrev) * frac;
      } else {
        const i = Math.floor(pos);
        const frac = pos - i;
        const a = src[i]!;
        sample = a + (src[i + 1]! - a) * frac;
      }
      out.push(sample);
      pos += step;
    }
    this.micResamplePhase = pos - src.length;
    this.micResamplePrev = src[src.length - 1]!;
    return Float32Array.from(out);
  }

  private encodePcm(enc: AudioEncoder, pcm: Float32Array, sampleRate: number): void {
    if (typeof this.captureProcessor === "function") this.captureProcessor(pcm, sampleRate);
    if (this.txLevelTracker) {
      this.txLevelTracker.recordPcm(pcm, monoNowMs());
      this.ensureDecayTimer();
    } else {
      this.setTxLevel(rmsPct(pcm));
    }
    const data = new AudioData({
      format: "f32",
      sampleRate,
      numberOfFrames: pcm.length,
      numberOfChannels: 1,
      timestamp: Math.round(this.encodedSamples * 1_000_000 / sampleRate),
      data: pcm as Float32Array<ArrayBuffer>,
    });
    try {
      enc.encode(data);
      this.encodedSamples += pcm.length;
    } finally {
      data.close();
    }
  }

  private micConstraints(deviceId: string | null): MediaTrackConstraints {
    return {
      echoCancellation: this.echoCancellation,
      noiseSuppression: true,
      autoGainControl: true,
      ...(deviceId ? { deviceId: { exact: deviceId } } : {}),
    };
  }

  private ensureDecayTimer(): void {
    if (this.decayTimer !== undefined) return;
    this.decayTimer = setInterval(() => {
      const now = monoNowMs();
      let maxRxLevel = 0;
      let usedWasmRx = false;
      if (this.txLevelTracker) {
        const txOut = this.txLevelTracker.flush(100);
        if (txOut) this.setTxLevel(Math.min(100, Math.round(txOut.level * 100)));
      }
      for (const st of this.streams.values()) {
        if (st.wasmLevel) {
          usedWasmRx = true;
          const out = st.wasmLevel.flush(100);
          if (out) {
            const nextLevel = Math.min(100, Math.round(out.level * 100));
            if (nextLevel !== st.level) {
              st.level = nextLevel;
              this.emitParticipantLevel(st.ssrc, st.level);
            }
          }
          maxRxLevel = Math.max(maxRxLevel, st.level);
        } else if (now - st.lastSeenMs > 260 && st.smoothedRms > 0.001) {
          const [nextRms, nextLevel] = decayRms(st.smoothedRms);
          st.smoothedRms = nextRms;
          if (nextLevel !== st.level) {
            st.level = nextLevel;
            this.emitParticipantLevel(st.ssrc, st.level);
          }
        }
      }
      if (usedWasmRx) {
        if (maxRxLevel !== this.rxLevel) {
          this.rxLevel = maxRxLevel;
          this.emitLevels();
        }
      } else if (now - this.lastRxAt > 260 && this.smoothedRms > 0.001) {
        [this.smoothedRms, this.rxLevel] = decayRms(this.smoothedRms);
        this.emitLevels();
      }
    }, 100);
    (this.decayTimer as unknown as { unref?(): void })?.unref?.();
  }

  private streamFifoMs(st: RxStream, now: number): number {
    const queuedDecodeMs = (st.decoder?.decodeQueueSize ?? 0) * 20;
    if (st.worklet) {
      const elapsed = Math.max(0, now - st.workletEstAt);
      st.workletEstMs = Math.max(0, st.workletEstMs - elapsed);
      st.workletEstAt = now;
      return Math.round(st.workletEstMs + queuedDecodeMs);
    }
    if (!this.ctx) return queuedDecodeMs;
    return Math.max(0, Math.round((st.nextPlayTime - this.ctx.currentTime) * 1000)) + queuedDecodeMs;
  }

  private ensurePlayoutTimer(): void {
    if (this.playoutTimer !== undefined) return;
    this.playoutTimer = setInterval(() => {
      const now = monoNowMs();
      let activeWasm = 0;
      for (const [id, st] of this.streams) {
        if (now - st.lastSeenMs > 15_000) {
          this.dispose(st);
          this.streams.delete(id);
          continue;
        }
        const jb = st.wasmJitter;
        if (!jb) continue;
        activeWasm++;
        let pops = 0;
        let fifoMs = this.streamFifoMs(st, now);
        while (fifoMs < 20 && pops < 2) {
          pops++;
          const res = jb.pop(now, fifoMs);
          st.jitterMs = res.currentMs;
          if (res.status === PLAYOUT_FRAME && res.payload) {
            if (res.dtx) {
              st.pendingDtx = true;
              if (
                !st.decoder ||
                st.decoder.state !== "configured" ||
                (st.decoder.decodeQueueSize ?? 0) === 0
              ) {
                st.worklet?.port.postMessage({ type: "dtx" });
                st.pendingDtx = false;
              }
              break;
            }
            st.pendingDtx = false;
            const allowTsm = pops === 1 && now - st.lastTsmMs >= 60;
            const action = allowTsm ? res.timescale : TSM_NORMAL;
            if (action === TSM_EXPAND || action === TSM_COMPRESS) {
              st.lastTsmMs = now;
            }
            this.decodeOrdered(st, res.ts, res.payload, action);
            fifoMs += 20;
            continue;
          }
          if (res.status === PLAYOUT_LOST || res.status === PLAYOUT_STRETCH) {
            // Defer concealment silence while a decode is in flight so slot order stays intact.
            if (
              st.decoder &&
              st.decoder.state === "configured" &&
              (st.decoder.decodeQueueSize ?? 0) > 0
            ) {
              st.pendingConcealFrames = Math.min(8, st.pendingConcealFrames + 1);
            } else {
              this.pushPcmToOutput(st, new Float32Array(FRAME_SAMPLES), SAMPLE_RATE);
            }
            fifoMs += 20;
            continue;
          }
          if (res.status === PLAYOUT_SILENCE) {
            st.wasmLevel?.forceSilence();
            st.worklet?.port.postMessage({ type: "dtx" });
            st.pendingDtx = false;
            st.pendingConcealFrames = 0;
          } else if (res.status === PLAYOUT_HOLD) {
            // Hold pauses consumption while the ordered stream catches up.
          }
          break;
        }
      }
      this.syncStats();
      if (activeWasm === 0 && this.playoutTimer !== undefined) {
        clearInterval(this.playoutTimer);
        this.playoutTimer = undefined;
      }
    }, 20);
    (this.playoutTimer as unknown as { unref?(): void })?.unref?.();
  }

  private attachWasm(st: RxStream): void {
    if (!this.wasm || st.wasmJitter || st.useVarPath) return;
    this.clearFlushTimer(st);
    const queued = st.reorder.splice(0);
    st.wasmJitter = this.wasm.createJitter({
      minDelayMs: 40,
      maxDelayMs: 200,
      startDelayMs: 40,
      catchup: st.ordered,
    });
    st.wasmLevel = this.wasm.createLevelTracker();
    const now = monoNowMs();
    for (const item of queued) {
      st.wasmJitter.push(item.seq ?? 0, item.ts, item.payload, now, {
        dtx: item.dtx ?? false,
        kind: "primary",
      });
    }
    st.worklet?.port.postMessage({ type: "mode", jitterDriven: true });
  }

  private setTxLevel(pct: number): void {
    if (pct === this.txLevel) return;
    this.txLevel = pct;
    this.emitLevels();
  }

  private emitLevels(): void {
    if (this.levelListeners.size === 0) return;
    const levels: AudioLevels = { rx: this.rxLevel, tx: this.txLevel };
    for (const fn of this.levelListeners) fn(levels);
  }

  private emitParticipantLevel(ssrc: number, level: number): void {
    if (this.participantLevelListeners.size === 0) return;
    for (const fn of this.participantLevelListeners) fn(ssrc, level);
  }

  private getStream(ssrc: number, now: number, ordered = false): RxStream {
    for (const [id, st] of this.streams) {
      if (id !== ssrc && now - st.lastSeenMs > 15_000) {
        this.dispose(st);
        this.streams.delete(id);
      }
    }
    const ex = this.streams.get(ssrc);
    if (ex) return ex;
    if (this.streams.size >= 16) {
      let oldId: number | undefined;
      let oldAt = Infinity;
      for (const [id, st] of this.streams) {
        if (st.lastSeenMs < oldAt) {
          oldAt = st.lastSeenMs;
          oldId = id;
        }
      }
      if (oldId !== undefined) {
        this.dispose(this.streams.get(oldId)!);
        this.streams.delete(oldId);
      }
    }
    const st: RxStream = {
      ssrc,
      decoder: undefined,
      worklet: undefined,
      wasmJitter: undefined,
      wasmLevel: undefined,
      ordered,
      useVarPath: false,
      lastTsmMs: 0,
      tsmByTs: new Map(),
      jitterMs: 0,
      hasAnchor: false,
      lastRtpTs: 0,
      unwrappedSamples: 0,
      hasDecoded: false,
      lastDecodedTs: 0,
      reorder: [],
      flushTimer: undefined,
      pendingDtx: false,
      nextPlayTime: 0,
      decErrors: 0,
      lastSeenMs: now,
      basePlayedMs: 0,
      playedMs: 0,
      underruns: 0,
      bufferMs: 0,
      workletEstMs: 0,
      workletEstAt: now,
      pendingConcealFrames: 0,
      smoothedRms: 0,
      level: 0,
    };
    this.streams.set(ssrc, st);
    this.initDec(st);
    if (this.wasm) this.attachWasm(st);
    if (this.workletReady) this.attachWorklet(st);
    return st;
  }

  private dispose(st: RxStream): void {
    this.clearFlushTimer(st);
    st.reorder.length = 0;
    st.tsmByTs?.clear();
    st.wasmJitter?.dispose();
    st.wasmJitter = undefined;
    st.wasmLevel?.dispose();
    st.wasmLevel = undefined;
    st.pendingConcealFrames = 0;
    if (st.level > 0) {
      st.level = 0;
      st.smoothedRms = 0;
      this.emitParticipantLevel(st.ssrc, 0);
    }
    safeClose(st.decoder);
    if (st.worklet) {
      try {
        st.worklet.port.postMessage({ type: "stop" });
      } catch {
        /* ignore */
      }
      st.worklet.port.onmessage = null;
      try {
        st.worklet.port.close();
      } catch {
        /* ignore */
      }
      try {
        st.worklet.disconnect();
      } catch {
        /* ignore */
      }
    }
    st.decoder = st.worklet = undefined;
  }

  private ensureWorklet(): Promise<boolean> {
    if (this.workletReady) return Promise.resolve(true);
    if (this.workletFailed || !this.ctx?.audioWorklet) {
      this.workletFailed = true;
      return Promise.resolve(false);
    }
    if (!this.moduleReady) {
      const ctx = this.ctx;
      const u = URL.createObjectURL(new Blob([PLAYOUT_WORKLET], { type: "text/javascript" }));
      this.moduleReady = ctx.audioWorklet
        .addModule(u)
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
        .finally(() => URL.revokeObjectURL(u));
    }
    return this.moduleReady;
  }

  private attachWorklet(st: RxStream): void {
    if (!this.ctx || !this.gain || !this.workletReady || st.worklet) return;
    try {
      const n = new AudioWorkletNode(this.ctx, "pcm-playout", {
        numberOfInputs: 0,
        numberOfOutputs: 1,
        outputChannelCount: [1],
      });
      st.basePlayedMs = st.playedMs;
      n.port.onmessage = ({ data }: MessageEvent<AudioAdapterStats>) => {
        st.playedMs = st.basePlayedMs + data.playedMs;
        st.underruns = data.underruns;
        st.bufferMs = data.bufferMs;
        st.workletEstMs = data.bufferMs;
        st.workletEstAt = monoNowMs();
        this.syncStats();
      };
      n.connect(this.gain);
      if (st.wasmJitter) {
        n.port.postMessage({ type: "mode", jitterDriven: true });
      }
      st.worklet = n;
    } catch {
      this.workletFailed = true;
    }
  }

  private syncStats(): void {
    let mp = 0;
    let tu = 0;
    let mb = 0;
    for (const st of this.streams.values()) {
      mp = Math.max(mp, st.playedMs);
      tu += st.underruns;
      mb = Math.max(mb, st.bufferMs + (st.jitterMs ?? 0));
    }
    this.playedMs = mp;
    this.underruns = tu;
    this.bufferMs = this.streams.size ? mb : 60;
  }

  private initDec(st: RxStream): void {
    try {
      st.decoder = new AudioDecoder({
        output: (d) => this.onPCM(st, d),
        error: () => this.recoverDec(st),
      });
      st.decoder.configure({ codec: "opus", sampleRate: SAMPLE_RATE, numberOfChannels: 1 });
    } catch {
      /* ignore */
    }
  }

  private recoverDec(st: RxStream): void {
    st.decErrors++;
    st.tsmByTs.clear();
    st.pendingConcealFrames = 0;
    safeClose(st.decoder);
    st.decoder = undefined;
    if (st.decErrors < 12 && this.streams.get(st.ssrc) === st) this.initDec(st);
  }

  private pushPcmToOutput(st: RxStream, pcm: Float32Array<ArrayBuffer>, sr: number): void {
    if (st.worklet) {
      const now = monoNowMs();
      const elapsed = Math.max(0, now - st.workletEstAt);
      st.workletEstMs = Math.min(300, Math.max(0, st.workletEstMs - elapsed) + (pcm.length * 1000) / sr);
      st.workletEstAt = now;
      st.worklet.port.postMessage(pcm, [pcm.buffer]);
      if (st.pendingDtx && (!st.decoder || (st.decoder.decodeQueueSize ?? 0) === 0)) {
        st.pendingDtx = false;
        st.worklet.port.postMessage({ type: "dtx" });
      }
      return;
    }
    if (!this.ctx || !this.gain) return;
    const buf = this.ctx.createBuffer(1, pcm.length, sr);
    buf.copyToChannel(pcm, 0);
    const src = this.ctx.createBufferSource();
    src.buffer = buf;
    src.connect(this.gain);
    const now = this.ctx.currentTime;
    if (st.nextPlayTime < now + 0.01 || st.nextPlayTime > now + 0.22) st.nextPlayTime = now + 0.04;
    src.start(st.nextPlayTime);
    st.nextPlayTime += buf.duration;
    st.playedMs += Math.round(buf.duration * 1000);
    this.syncStats();
  }

  private onPCM(st: RxStream, data: AudioData): void {
    const frames = data.numberOfFrames;
    const sr = data.sampleRate || SAMPLE_RATE;
    const tsUs = data.timestamp;
    let pcm: Float32Array<ArrayBuffer> = new Float32Array(frames);
    try {
      data.copyTo(pcm, { planeIndex: 0, format: "f32-planar" });
    } catch {
      try {
        data.copyTo(pcm, { planeIndex: 0 });
      } catch {
        data.close();
        st.tsmByTs.delete(tsUs);
        return;
      }
    }
    data.close();
    if (this.streams.get(st.ssrc) !== st) return;
    st.decErrors = 0;
    const tsm = st.tsmByTs.get(tsUs) ?? TSM_NORMAL;
    st.tsmByTs.delete(tsUs);
    if (st.wasmJitter && (tsm === TSM_EXPAND || tsm === TSM_COMPRESS)) {
      pcm = st.wasmJitter.applyTsm(tsm, pcm, 240) as Float32Array<ArrayBuffer>;
    }
    if (st.wasmLevel) {
      st.wasmLevel.recordPcm(pcm, monoNowMs());
    } else {
      let sum = 0;
      for (let i = 0; i < pcm.length; i++) sum += pcm[i]! * pcm[i]!;
      const rms = Math.sqrt(sum / Math.max(1, pcm.length));
      st.smoothedRms = st.smoothedRms * 0.6 + rms * 0.4;
      st.level = Math.min(100, Math.round(st.smoothedRms * 360));
      this.emitParticipantLevel(st.ssrc, st.level);
      this.smoothedRms = this.smoothedRms * 0.6 + rms * 0.4;
      this.rxLevel = Math.min(100, Math.round(this.smoothedRms * 360));
      this.emitLevels();
    }
    this.pushPcmToOutput(st, pcm, sr);
    if (st.pendingConcealFrames > 0 && (!st.decoder || (st.decoder.decodeQueueSize ?? 0) === 0)) {
      const n = st.pendingConcealFrames;
      st.pendingConcealFrames = 0;
      for (let i = 0; i < n; i++) {
        this.pushPcmToOutput(st, new Float32Array(FRAME_SAMPLES), sr);
      }
    }
  }
}
