import { MEDIA_WASM_BASE64 } from "./wasm-media-bytes.ts";

export const PLAYOUT_NOT_STARTED = 0;
export const PLAYOUT_FRAME = 1;
export const PLAYOUT_LOST = 2;
export const PLAYOUT_SILENCE = 3;
export const PLAYOUT_STRETCH = 4;
export const PLAYOUT_HOLD = 5;

export const TSM_NORMAL = 0;
export const TSM_EXPAND = 1;
export const TSM_COMPRESS = 2;

export const PUSH_PRIMARY = 0;
export const PUSH_RETRANSMIT = 1;
export const PUSH_REDUNDANT = 2;

const MAX_PAYLOAD_BYTES = 1_500;
const MAX_TSM_SAMPLES = 4_096;
const MAX_LEVEL_SAMPLES = 4_096;
const META_WORDS = 6;
const STATS_WORDS = 9;

function toSafeU64(n: number): bigint {
  if (!Number.isFinite(n) || n <= 0) return 0n;
  return BigInt(Math.floor(n));
}

function toSafeU32(n: number): number {
  if (!Number.isFinite(n) || n <= 0) return 0;
  return Math.min(0xffff_ffff, Math.floor(n));
}

interface MediaWasmExports {
  memory: WebAssembly.Memory;
  mw_abi_version(): number;
  mw_alloc(len: number): number;
  mw_free(ptr: number, len: number): void;
  mw_jitter_new(
    minDelayMs: number,
    maxDelayMs: number,
    startDelayMs: number,
    catchup: number,
  ): number;
  mw_jitter_free(h: number): void;
  mw_jitter_reset(h: number): void;
  mw_jitter_set_floor_ms(h: number, floorMs: number): void;
  mw_jitter_payload_ptr(h: number): number;
  mw_jitter_push(
    h: number,
    seq16: number,
    ts32: number,
    dtx: number,
    kind: number,
    payloadPtr: number,
    payloadLen: number,
    arrivalMs: bigint,
  ): number;
  mw_jitter_pop(h: number, nowMs: bigint, pcmFifoMs: number, outMetaPtr: number): number;
  mw_jitter_stats(h: number, outPtr: number): number;
  mw_jitter_tsm(
    h: number,
    action: number,
    inPtr: number,
    inLen: number,
    maxDelta: number,
    outPtr: number,
    outCap: number,
  ): number;
  mw_level_new(): number;
  mw_level_free(h: number): void;
  mw_level_reset(h: number): void;
  mw_level_record_ext(h: number, dbov: number, voice: number, nowMs: bigint): void;
  mw_level_record_pcm(h: number, pcmPtr: number, pcmLen: number, nowMs: bigint): number;
  mw_level_force_silence(h: number): void;
  mw_level_flush(h: number, dtMs: number, outLevelPtr: number, outVoicePtr: number): number;
}

export interface JitterPopResult {
  status: number;
  payload: Uint8Array | undefined;
  ts: number;
  timescale: number;
  dtx: boolean;
  targetMs: number;
  currentMs: number;
}

export interface JitterStatsSnapshot {
  targetMs: number;
  currentMs: number;
  received: number;
  late: number;
  lost: number;
  trimmed: number;
  resyncs: number;
  held: number;
  frames: number;
}

export interface LevelFlushResult {
  level: number;
  isSpeaking: boolean;
}

export interface MediaWasm {
  createJitter(opts?: {
    minDelayMs?: number;
    maxDelayMs?: number;
    startDelayMs?: number;
    catchup?: boolean;
  }): WasmJitterBuffer;
  createLevelTracker(): WasmLevelTracker;
}

export class WasmJitterBuffer {
  private readonly ex: MediaWasmExports;
  private handle: number;
  private disposed = false;
  private readonly payloadPtr: number;
  private readonly metaPtr: number;
  private readonly statsPtr: number;
  private readonly tsmInPtr: number;
  private readonly tsmOutPtr: number;

  constructor(
    ex: MediaWasmExports,
    minDelayMs: number,
    maxDelayMs: number,
    startDelayMs: number,
    catchup: boolean,
  ) {
    this.ex = ex;
    this.handle = ex.mw_jitter_new(minDelayMs, maxDelayMs, startDelayMs, catchup ? 1 : 0);
    if (!this.handle) throw new Error("media-web: failed to allocate jitter buffer");
    this.payloadPtr = ex.mw_alloc(MAX_PAYLOAD_BYTES);
    this.metaPtr = ex.mw_alloc(META_WORDS * 4);
    this.statsPtr = ex.mw_alloc(STATS_WORDS * 4);
    this.tsmInPtr = ex.mw_alloc(MAX_TSM_SAMPLES * 4);
    this.tsmOutPtr = ex.mw_alloc(MAX_TSM_SAMPLES * 4);
    if (
      !this.payloadPtr ||
      !this.metaPtr ||
      !this.statsPtr ||
      !this.tsmInPtr ||
      !this.tsmOutPtr
    ) {
      this.dispose();
      throw new Error("media-web: failed to allocate scratch buffers");
    }
  }

  push(
    seq: number,
    ts: number,
    payload: Uint8Array,
    arrivalMs: number,
    opts?: { dtx?: boolean; kind?: "primary" | "retransmit" | "redundant" },
  ): boolean {
    if (!this.handle || payload.byteLength > MAX_PAYLOAD_BYTES) return false;
    const len = payload.byteLength;
    if (len > 0) {
      new Uint8Array(this.ex.memory.buffer, this.payloadPtr, len).set(payload);
    }
    const kind =
      opts?.kind === "retransmit"
        ? PUSH_RETRANSMIT
        : opts?.kind === "redundant"
          ? PUSH_REDUNDANT
          : PUSH_PRIMARY;
    const rc = this.ex.mw_jitter_push(
      this.handle,
      toSafeU32(seq) & 0xffff,
      toSafeU32(ts) >>> 0,
      opts?.dtx ? 1 : 0,
      kind,
      len > 0 ? this.payloadPtr : 0,
      len,
      toSafeU64(arrivalMs),
    );
    return rc > 0;
  }

  pop(nowMs: number, pcmFifoMs: number): JitterPopResult {
    if (!this.handle) {
      return {
        status: PLAYOUT_NOT_STARTED,
        payload: undefined,
        ts: 0,
        timescale: TSM_NORMAL,
        dtx: false,
        targetMs: 40,
        currentMs: 0,
      };
    }
    const status = this.ex.mw_jitter_pop(
      this.handle,
      toSafeU64(nowMs),
      toSafeU32(pcmFifoMs),
      this.metaPtr,
    );
    if (status < 0) {
      return {
        status: PLAYOUT_NOT_STARTED,
        payload: undefined,
        ts: 0,
        timescale: TSM_NORMAL,
        dtx: false,
        targetMs: 40,
        currentMs: 0,
      };
    }
    const meta = new Uint32Array(this.ex.memory.buffer, this.metaPtr, META_WORDS);
    const payloadLen = meta[0]!;
    const ts = meta[1]! >>> 0;
    const timescale = meta[2]!;
    const dtx = meta[3]! !== 0;
    const targetMs = meta[4]!;
    const currentMs = meta[5]!;
    let payload: Uint8Array | undefined;
    if (status === PLAYOUT_FRAME && payloadLen > 0) {
      const ptr = this.ex.mw_jitter_payload_ptr(this.handle);
      payload = new Uint8Array(payloadLen);
      payload.set(new Uint8Array(this.ex.memory.buffer, ptr, payloadLen));
    }
    return { status, payload, ts, timescale, dtx, targetMs, currentMs };
  }

  applyTsm(action: number, pcm: Float32Array, maxDelta = 240): Float32Array {
    if (
      !this.handle ||
      (action !== TSM_EXPAND && action !== TSM_COMPRESS) ||
      pcm.length === 0 ||
      pcm.length > MAX_TSM_SAMPLES
    ) {
      return pcm;
    }
    new Float32Array(this.ex.memory.buffer, this.tsmInPtr, pcm.length).set(pcm);
    const written = this.ex.mw_jitter_tsm(
      this.handle,
      action,
      this.tsmInPtr,
      pcm.length,
      toSafeU32(maxDelta),
      this.tsmOutPtr,
      MAX_TSM_SAMPLES,
    );
    if (written <= 0) return pcm;
    const out = new Float32Array(written);
    out.set(new Float32Array(this.ex.memory.buffer, this.tsmOutPtr, written));
    return out;
  }

  setFloorMs(ms: number): void {
    if (this.handle) this.ex.mw_jitter_set_floor_ms(this.handle, toSafeU32(ms));
  }

  stats(): JitterStatsSnapshot {
    if (!this.handle) {
      return {
        targetMs: 0,
        currentMs: 0,
        received: 0,
        late: 0,
        lost: 0,
        trimmed: 0,
        resyncs: 0,
        held: 0,
        frames: 0,
      };
    }
    const rc = this.ex.mw_jitter_stats(this.handle, this.statsPtr);
    if (rc < 0) {
      return {
        targetMs: 0,
        currentMs: 0,
        received: 0,
        late: 0,
        lost: 0,
        trimmed: 0,
        resyncs: 0,
        held: 0,
        frames: 0,
      };
    }
    const s = new Uint32Array(this.ex.memory.buffer, this.statsPtr, STATS_WORDS);
    return {
      targetMs: s[0]!,
      currentMs: s[1]!,
      received: s[2]!,
      late: s[3]!,
      lost: s[4]!,
      trimmed: s[5]!,
      resyncs: s[6]!,
      held: s[7]!,
      frames: s[8]!,
    };
  }

  reset(): void {
    if (this.handle) this.ex.mw_jitter_reset(this.handle);
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    if (this.payloadPtr) this.ex.mw_free(this.payloadPtr, MAX_PAYLOAD_BYTES);
    if (this.metaPtr) this.ex.mw_free(this.metaPtr, META_WORDS * 4);
    if (this.statsPtr) this.ex.mw_free(this.statsPtr, STATS_WORDS * 4);
    if (this.tsmInPtr) this.ex.mw_free(this.tsmInPtr, MAX_TSM_SAMPLES * 4);
    if (this.tsmOutPtr) this.ex.mw_free(this.tsmOutPtr, MAX_TSM_SAMPLES * 4);
    if (this.handle) {
      this.ex.mw_jitter_free(this.handle);
      this.handle = 0;
    }
  }
}

export class WasmLevelTracker {
  private readonly ex: MediaWasmExports;
  private handle: number;
  private disposed = false;
  private readonly pcmPtr: number;
  private readonly outLevelPtr: number;
  private readonly outVoicePtr: number;

  constructor(ex: MediaWasmExports) {
    this.ex = ex;
    this.handle = ex.mw_level_new();
    if (!this.handle) throw new Error("media-web: failed to allocate level tracker");
    this.pcmPtr = ex.mw_alloc(MAX_LEVEL_SAMPLES * 4);
    this.outLevelPtr = ex.mw_alloc(4);
    this.outVoicePtr = ex.mw_alloc(4);
    if (!this.pcmPtr || !this.outLevelPtr || !this.outVoicePtr) {
      this.dispose();
      throw new Error("media-web: failed to allocate level scratch buffers");
    }
  }

  recordExt(dbov: number, voice: boolean, nowMs: number): void {
    if (!this.handle) return;
    this.ex.mw_level_record_ext(
      this.handle,
      Math.min(127, toSafeU32(dbov)),
      voice ? 1 : 0,
      toSafeU64(nowMs),
    );
  }

  recordPcm(pcm: Float32Array, nowMs: number): void {
    if (!this.handle || pcm.length === 0) return;
    const now = toSafeU64(nowMs);
    // Split evenly into chunks <= MAX_LEVEL_SAMPLES so a tiny tail cannot dominate RMS weighting.
    const numChunks = Math.ceil(pcm.length / MAX_LEVEL_SAMPLES);
    const chunkSize = Math.ceil(pcm.length / numChunks);
    for (let off = 0; off < pcm.length; off += chunkSize) {
      const slice = pcm.subarray(off, Math.min(pcm.length, off + chunkSize));
      new Float32Array(this.ex.memory.buffer, this.pcmPtr, slice.length).set(slice);
      this.ex.mw_level_record_pcm(this.handle, this.pcmPtr, slice.length, now);
    }
  }

  forceSilence(): void {
    if (this.handle) this.ex.mw_level_force_silence(this.handle);
  }

  flush(dtMs: number): LevelFlushResult | null {
    if (!this.handle) return null;
    const rc = this.ex.mw_level_flush(
      this.handle,
      toSafeU32(dtMs),
      this.outLevelPtr,
      this.outVoicePtr,
    );
    if (rc <= 0) return null;
    const level = new Float32Array(this.ex.memory.buffer, this.outLevelPtr, 1)[0]!;
    const voice = new Uint32Array(this.ex.memory.buffer, this.outVoicePtr, 1)[0]! !== 0;
    return { level, isSpeaking: voice };
  }

  reset(): void {
    if (this.handle) this.ex.mw_level_reset(this.handle);
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    if (this.pcmPtr) this.ex.mw_free(this.pcmPtr, MAX_LEVEL_SAMPLES * 4);
    if (this.outLevelPtr) this.ex.mw_free(this.outLevelPtr, 4);
    if (this.outVoicePtr) this.ex.mw_free(this.outVoicePtr, 4);
    if (this.handle) {
      this.ex.mw_level_free(this.handle);
      this.handle = 0;
    }
  }
}

function decodeBase64(b64: string): Uint8Array<ArrayBuffer> {
  if (typeof Buffer !== "undefined") {
    const buf = Buffer.from(b64, "base64");
    const out = new Uint8Array(new ArrayBuffer(buf.byteLength));
    out.set(buf);
    return out;
  }
  const bin = atob(b64);
  const out = new Uint8Array(new ArrayBuffer(bin.length));
  for (let i = 0; i < bin.length; i++) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}

function wrapExports(instance: WebAssembly.Instance): MediaWasm {
  const ex = instance.exports as unknown as MediaWasmExports;
  if (ex.mw_abi_version() !== 1) {
    throw new Error(`media-web: unexpected ABI version ${ex.mw_abi_version()}`);
  }
  return {
    createJitter(opts) {
      return new WasmJitterBuffer(
        ex,
        opts?.minDelayMs ?? 40,
        opts?.maxDelayMs ?? 200,
        opts?.startDelayMs ?? 40,
        opts?.catchup ?? true,
      );
    },
    createLevelTracker() {
      return new WasmLevelTracker(ex);
    },
  };
}

let defaultWasmPromise: Promise<MediaWasm | null> | undefined;

export function loadMediaWasm(
  custom?: BufferSource | WebAssembly.Module,
): Promise<MediaWasm | null> {
  if (typeof WebAssembly === "undefined") return Promise.resolve(null);
  if (custom) {
    return (
      custom instanceof WebAssembly.Module
        ? WebAssembly.instantiate(custom)
        : WebAssembly.instantiate(custom).then((r) => r.instance)
    )
      .then(wrapExports)
      .catch(() => null);
  }
  if (!defaultWasmPromise) {
    defaultWasmPromise = Promise.resolve()
      .then(() => WebAssembly.instantiate(decodeBase64(MEDIA_WASM_BASE64)))
      .then((r) => wrapExports(r.instance))
      .catch(() => null);
  }
  return defaultWasmPromise;
}
