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

const PUSH_PRIMARY = 0;
const PUSH_RETRANSMIT = 1;
const PUSH_REDUNDANT = 2;

const MAX_PAYLOAD_BYTES = 1_500;
const MAX_TSM_SAMPLES = 4_096;
const MAX_LEVEL_SAMPLES = 4_096;
const META_WORDS = 6;
const STATS_WORDS = 9;

export function toSafeU64(n: number): bigint {
  if (!Number.isFinite(n) || n <= 0) return 0n;
  return BigInt(Math.floor(n));
}

export function toSafeU32(n: number): number {
  if (!Number.isFinite(n) || n <= 0) return 0;
  return Math.min(0xffff_ffff, Math.floor(n));
}

export interface MediaWasmExports {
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

export class WasmMemViews {
  private readonly mem: WebAssembly.Memory;
  private buf: ArrayBuffer | undefined;
  private _u8!: Uint8Array;
  private _u32!: Uint32Array;
  private _f32!: Float32Array;
  private _dv!: DataView;

  constructor(mem: WebAssembly.Memory) {
    this.mem = mem;
  }

  private sync(): void {
    const b = this.mem.buffer;
    if (this.buf !== b) {
      this.buf = b;
      this._u8 = new Uint8Array(b);
      this._u32 = new Uint32Array(b);
      this._f32 = new Float32Array(b);
      this._dv = new DataView(b);
    }
  }

  get u8(): Uint8Array {
    this.sync();
    return this._u8;
  }
  get u32(): Uint32Array {
    this.sync();
    return this._u32;
  }
  get f32(): Float32Array {
    this.sync();
    return this._f32;
  }
  get dv(): DataView {
    this.sync();
    return this._dv;
  }
}

export class WasmJitterBuffer {
  private readonly ex: MediaWasmExports;
  private readonly mem: WasmMemViews;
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
    this.mem = new WasmMemViews(ex.memory);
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
      this.mem.u8.set(payload, this.payloadPtr);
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
    const u32 = this.mem.u32;
    const m = this.metaPtr >>> 2;
    const payloadLen = u32[m]!;
    const ts = u32[m + 1]! >>> 0;
    const timescale = u32[m + 2]!;
    const dtx = u32[m + 3]! !== 0;
    const targetMs = u32[m + 4]!;
    const currentMs = u32[m + 5]!;
    let payload: Uint8Array | undefined;
    if (status === PLAYOUT_FRAME && payloadLen > 0) {
      const ptr = this.ex.mw_jitter_payload_ptr(this.handle);
      payload = this.mem.u8.slice(ptr, ptr + payloadLen);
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
    this.mem.f32.set(pcm, this.tsmInPtr >>> 2);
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
    const outStart = this.tsmOutPtr >>> 2;
    return this.mem.f32.slice(outStart, outStart + written);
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
    const u32 = this.mem.u32;
    const s = this.statsPtr >>> 2;
    return {
      targetMs: u32[s]!,
      currentMs: u32[s + 1]!,
      received: u32[s + 2]!,
      late: u32[s + 3]!,
      lost: u32[s + 4]!,
      trimmed: u32[s + 5]!,
      resyncs: u32[s + 6]!,
      held: u32[s + 7]!,
      frames: u32[s + 8]!,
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
  private readonly mem: WasmMemViews;
  private handle: number;
  private disposed = false;
  private readonly pcmPtr: number;
  private readonly outLevelPtr: number;
  private readonly outVoicePtr: number;

  constructor(ex: MediaWasmExports) {
    this.ex = ex;
    this.mem = new WasmMemViews(ex.memory);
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
      this.mem.f32.set(slice, this.pcmPtr >>> 2);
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
    const level = this.mem.f32[this.outLevelPtr >>> 2]!;
    const voice = this.mem.u32[this.outVoicePtr >>> 2]! !== 0;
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

export function decodeBase64(b64: string): Uint8Array<ArrayBuffer> {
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
  if (ex.mw_abi_version() !== 2) {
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

export type WasmSource = BufferSource | WebAssembly.Module | Response | PromiseLike<Response>;

let defaultInstancePromise: Promise<WebAssembly.Instance | null> | undefined;
let defaultWasmPromise: Promise<MediaWasm | null> | undefined;
const customInstanceCache = new WeakMap<object, Promise<WebAssembly.Instance | null>>();

function isResponseLike(v: unknown): v is Response {
  return typeof Response !== "undefined" && v instanceof Response;
}

function isPromiseLike(v: unknown): v is PromiseLike<Response> {
  return typeof v === "object" && v !== null && typeof (v as PromiseLike<Response>).then === "function";
}

async function instantiateFromResponse(src: Response | PromiseLike<Response>): Promise<WebAssembly.Instance> {
  const res = await src;
  const contentType = res.headers?.get("content-type") ?? "";
  if (
    typeof WebAssembly.instantiateStreaming === "function" &&
    contentType.toLowerCase().includes("application/wasm")
  ) {
    const clone = typeof res.clone === "function" ? res.clone() : undefined;
    try {
      return (await WebAssembly.instantiateStreaming(res)).instance;
    } catch {
      if (clone) {
        return (await WebAssembly.instantiate(await clone.arrayBuffer())).instance;
      }
      throw new Error("media-web: instantiateStreaming failed");
    }
  }
  return (await WebAssembly.instantiate(await res.arrayBuffer())).instance;
}

export function loadRawWasmInstance(
  custom?: WasmSource,
): Promise<WebAssembly.Instance | null> {
  if (typeof WebAssembly === "undefined") return Promise.resolve(null);
  if (custom) {
    const cached = customInstanceCache.get(custom as object);
    if (cached) return cached;
    const promise = (async () => {
      if (custom instanceof WebAssembly.Module) {
        return await WebAssembly.instantiate(custom);
      }
      if (isResponseLike(custom) || isPromiseLike(custom)) {
        return await instantiateFromResponse(custom);
      }
      return (await WebAssembly.instantiate(custom)).instance;
    })().catch(() => null);
    customInstanceCache.set(custom as object, promise);
    return promise;
  }
  if (!defaultInstancePromise) {
    defaultInstancePromise = Promise.resolve()
      .then(() => WebAssembly.instantiate(decodeBase64(MEDIA_WASM_BASE64)))
      .then((r) => r.instance)
      .catch(() => null);
  }
  return defaultInstancePromise;
}

export function loadMediaWasm(
  custom?: WasmSource,
): Promise<MediaWasm | null> {
  if (custom) {
    return loadRawWasmInstance(custom).then((inst) => (inst ? wrapExports(inst) : null));
  }
  if (!defaultWasmPromise) {
    defaultWasmPromise = loadRawWasmInstance().then((inst) => (inst ? wrapExports(inst) : null));
  }
  return defaultWasmPromise;
}
