/**
 * Thin zero-dependency TypeScript wrapper over the unified `#![no_std]` Rust
 * `media-web` WASM exports (`mw_signal_*` and `mw_media_*`).
 *
 * Uses one reusable scratch slab per handle in linear memory so steady-state
 * RTP/RTCP/datagram/event calls allocate zero WASM heap blocks.
 */
import {
  loadRawWasmInstance,
  toSafeU32,
  toSafeU64,
  WasmMemViews,
  type WasmSource,
} from "./wasm-media.ts";
import {
  ClientState,
  CodecId,
  TrackType,
  TransportKind,
  TransportMode,
  type CustomEvent,
  type ResolvedMediaRoute,
  type StatsReport,
  type Track,
  type TrackSubscription,
} from "./types.ts";

const SIG_CMD_DIAL = 1;
const SIG_CMD_SEND_STREAM = 2;
const SIG_CMD_SEND_UNI_STREAM = 3;
const SIG_CMD_SEND_DATAGRAM = 4;
const SIG_CMD_CLOSE_LINK = 5;
const SIG_CMD_REQUEST_TOKEN = 6;

const SIG_EV_JSON = 1;
const SIG_EV_CUSTOM_EVENT = 2;

const SIG_DGRAM_NONE = 0;
const SIG_DGRAM_RTP = 1;
const SIG_DGRAM_RTCP = 2;
const SIG_DGRAM_STATS = 3;
const SIG_DGRAM_CUSTOM_EVENT = 4;

const INITIAL_SCRATCH_BYTES = 64 * 1024;
const MAX_SCRATCH_BYTES = 512 * 1024;

const enc = new TextEncoder();
const dec = new TextDecoder();

function stateFromI32(v: number): ClientState {
  switch (v) {
    case 1:
      return ClientState.Connecting;
    case 2:
      return ClientState.Attached;
    case 3:
      return ClientState.Handover;
    case 4:
      return ClientState.Reconnecting;
    case 5:
      return ClientState.Closed;
    default:
      return ClientState.Idle;
  }
}

function transportKindFromU32(v: number): TransportKind | undefined {
  switch (v) {
    case 1:
      return TransportKind.Quic;
    case 2:
      return TransportKind.Tcp;
    case 3:
      return TransportKind.Ws;
    default:
      return undefined;
  }
}

function transportModeToU32(m: TransportMode | undefined): number {
  switch (m) {
    case TransportMode.Quic:
      return 1;
    case TransportMode.Tcp:
      return 2;
    case TransportMode.Ws:
      return 3;
    default:
      return 0;
  }
}

function codecFromU32(v: number): CodecId {
  switch (v) {
    case 1:
      return CodecId.Opus;
    case 2:
      return CodecId.Pcmu;
    case 3:
      return CodecId.Pcma;
    case 4:
      return CodecId.H264;
    case 5:
      return CodecId.Vp8;
    case 6:
      return CodecId.Vp9;
    case 7:
      return CodecId.Av1;
    default:
      return CodecId.Unspecified;
  }
}

function codecToU32(c: CodecId | undefined): number {
  switch (c) {
    case CodecId.Opus:
      return 1;
    case CodecId.Pcmu:
      return 2;
    case CodecId.Pcma:
      return 3;
    case CodecId.H264:
      return 4;
    case CodecId.Vp8:
      return 5;
    case CodecId.Vp9:
      return 6;
    case CodecId.Av1:
      return 7;
    default:
      return 0;
  }
}

function trackTypeFromU32(v: number): TrackType {
  switch (v) {
    case 1:
      return TrackType.Audio;
    case 2:
      return TrackType.Video;
    case 3:
      return TrackType.ScreenShare;
    case 4:
      return TrackType.ScreenShareAudio;
    default:
      return TrackType.Unspecified;
  }
}

function trackTypeToU32(t: TrackType | undefined): number {
  switch (t) {
    case TrackType.Audio:
      return 1;
    case TrackType.Video:
      return 2;
    case TrackType.ScreenShare:
      return 3;
    case TrackType.ScreenShareAudio:
      return 4;
    default:
      return 0;
  }
}

class BinaryWriter {
  private buf = new Uint8Array(256);
  private view = new DataView(this.buf.buffer);
  private off = 0;

  private ensure(extra: number): void {
    if (this.off + extra <= this.buf.length) return;
    let next = this.buf.length * 2;
    while (next < this.off + extra) next *= 2;
    const grown = new Uint8Array(next);
    grown.set(this.buf.subarray(0, this.off));
    this.buf = grown;
    this.view = new DataView(this.buf.buffer);
  }

  u8(v: number): void {
    this.ensure(1);
    this.buf[this.off++] = v & 0xff;
  }

  u16(v: number): void {
    this.ensure(2);
    this.view.setUint16(this.off, v & 0xffff, true);
    this.off += 2;
  }

  u32(v: number): void {
    this.ensure(4);
    this.view.setUint32(this.off, v >>> 0, true);
    this.off += 4;
  }

  u64(v: bigint): void {
    this.ensure(8);
    this.view.setBigUint64(this.off, v, true);
    this.off += 8;
  }

  str16(s: string | undefined): void {
    const b = s ? enc.encode(s) : new Uint8Array(0);
    if (b.length > 0xffff) throw new Error("wasm-core: string exceeds u16 length");
    this.u16(b.length);
    this.ensure(b.length);
    this.buf.set(b, this.off);
    this.off += b.length;
  }

  finish(): Uint8Array {
    return this.buf.subarray(0, this.off);
  }
}

export interface CoreWasmExports {
  memory: WebAssembly.Memory;
  mw_abi_version(): number;
  mw_alloc(len: number): number;
  mw_free(ptr: number, len: number): void;

  mw_signal_new(cfgPtr: number, cfgLen: number): number;
  mw_signal_free(h: number): void;
  mw_signal_out_ptr(h: number): number;
  mw_signal_out_len(h: number): number;
  mw_signal_meta_ptr(h: number): number;
  mw_signal_state(h: number): number;
  mw_signal_generation(h: number): number;
  mw_signal_active_transport(h: number): number;
  mw_signal_active_link_id(h: number): number;
  mw_signal_media_capable(h: number): number;
  mw_signal_next_deadline_ms(h: number, outMsPtr: number): number;
  mw_signal_url(h: number): number;
  mw_signal_join(h: number, tokPtr: number, tokLen: number, nowMs: bigint): number;
  mw_signal_supply_token(
    h: number,
    reqLo: number,
    reqHi: number,
    tokPtr: number,
    tokLen: number,
    nowMs: bigint,
  ): number;
  mw_signal_fail_token(h: number, reqLo: number, reqHi: number, nowMs: bigint): number;
  mw_signal_publish(h: number, ptr: number, len: number): number;
  mw_signal_subscribe(h: number, ptr: number, len: number): number;
  mw_signal_send_stats(
    h: number,
    seq: bigint,
    isFinal: number,
    tracksPtr: number,
    tracksLen: number,
    maxGlitchMs: number,
    uplinkDrops: number,
  ): number;
  mw_signal_send_event(
    h: number,
    namePtr: number,
    nameLen: number,
    dataPtr: number,
    dataLen: number,
    reliable: number,
  ): number;
  mw_signal_send_rtp(h: number, ptr: number, len: number): number;
  mw_signal_send_rtcp(h: number, ptr: number, len: number): number;
  mw_signal_on_link_connected_transport(
    h: number,
    linkId: number,
    transport: number,
    nowMs: bigint,
  ): void;
  mw_signal_on_link_failed(h: number, linkId: number, code: number, nowMs: bigint): void;
  mw_signal_on_link_message(
    h: number,
    linkId: number,
    ptr: number,
    len: number,
    nowMs: bigint,
  ): number;
  mw_signal_on_link_uni_frame(
    h: number,
    linkId: number,
    ptr: number,
    len: number,
    nowMs: bigint,
  ): number;
  mw_signal_on_flow(
    h: number,
    linkId: number,
    flow: number,
    ptr: number,
    len: number,
    nowMs: bigint,
  ): number;
  mw_signal_network_changed(h: number, nowMs: bigint): void;
  mw_signal_network_path(
    h: number,
    online: number,
    netPtr: number,
    netLen: number,
    nowMs: bigint,
  ): void;
  mw_signal_poll_timers(h: number, nowMs: bigint): void;
  mw_signal_leave(h: number, reasonPtr: number, reasonLen: number): void;
  mw_signal_poll_command(h: number): number;
  mw_signal_poll_event(h: number): number;
  mw_signal_resolve_ssrc_basic(
    h: number,
    ssrc: number,
    outPtr: number,
    outLen: number,
  ): number;
  mw_signal_resolve_ssrc(
    h: number,
    ssrc: number,
    pt: number,
    outPtr: number,
    outLen: number,
  ): number;

  mw_media_new(ssrc: number, rtxSsrc: number, pt: number, rtxPt: number, redPt: number): number;
  mw_media_free(h: number): void;
  mw_media_out_ptr(h: number): number;
  mw_media_meta_ptr(h: number): number;
  mw_media_packet_offset(h: number, idx: number): number;
  mw_media_packet_len(h: number, idx: number): number;
  mw_media_configure_tx(
    h: number,
    ssrc: number,
    rtxSsrc: number,
    pt: number,
    rtxPt: number,
    redPt: number,
    flags: number,
    bitrateBps: number,
    initialSeq: number,
    initialRtxSeq: number,
    initialTs: number,
  ): void;
  mw_media_set_muted(h: number, muted: number): void;
  mw_media_on_path_changed(h: number): void;
  mw_media_rate_advice(h: number, isQuic: number, nowMs: bigint): number;
  mw_media_pause_tx_clock(h: number): void;
  mw_media_skip_tx_samples(h: number, samples: number): void;
  mw_media_note_tx_fallback(
    h: number,
    redWireLen: number,
    primaryWireLen: number,
    dropped: number,
  ): void;
  mw_media_push_encoded_opus_ext(
    h: number,
    pktPtr: number,
    pktLen: number,
    redDepth: number,
    maxDatagramBytes: number,
    durationSamples: number,
    forceMarker: number,
    nowMs: bigint,
  ): number;
  mw_media_ingest_rtcp(
    h: number,
    pktPtr: number,
    pktLen: number,
    isQuic: number,
    rttMs: number,
    nowMs: bigint,
  ): number;
  mw_media_tick_rtcp(h: number, nowMs: bigint, rttMs: number): number;
}

class ScratchSlab {
  private readonly ex: CoreWasmExports;
  readonly mem: WasmMemViews;
  private ptr = 0;
  private cap = 0;

  constructor(ex: CoreWasmExports, initialBytes = INITIAL_SCRATCH_BYTES) {
    this.ex = ex;
    this.mem = new WasmMemViews(ex.memory);
    this.growTo(initialBytes);
  }

  private growTo(needed: number): number {
    if (needed <= this.cap && this.ptr) return this.ptr;
    const target = Math.min(MAX_SCRATCH_BYTES, Math.max(needed, this.cap * 2 || INITIAL_SCRATCH_BYTES));
    if (needed > MAX_SCRATCH_BYTES) {
      throw new Error(`wasm-core: payload ${needed} exceeds scratch max ${MAX_SCRATCH_BYTES}`);
    }
    if (this.ptr) this.ex.mw_free(this.ptr, this.cap);
    this.ptr = this.ex.mw_alloc(target);
    this.cap = this.ptr ? target : 0;
    if (!this.ptr) throw new Error("wasm-core: failed to allocate scratch buffer");
    return this.ptr;
  }

  writeBytes(data: Uint8Array, offset = 0): number {
    const end = offset + data.byteLength;
    const base = this.growTo(end);
    if (data.byteLength > 0) {
      this.mem.u8.set(data, base + offset);
    }
    return base + offset;
  }

  writePair(a: Uint8Array, b: Uint8Array): [number, number] {
    const total = a.byteLength + b.byteLength;
    const base = this.growTo(total);
    const u8 = this.mem.u8;
    if (a.byteLength > 0) u8.set(a, base);
    if (b.byteLength > 0) u8.set(b, base + a.byteLength);
    return [a.byteLength > 0 ? base : 0, b.byteLength > 0 ? base + a.byteLength : 0];
  }

  writeAligned(bytes: number, offset = 0): number {
    const base = this.growTo(offset + 7 + bytes);
    return (base + offset + 7) & ~7;
  }

  dispose(): void {
    if (this.ptr) {
      this.ex.mw_free(this.ptr, this.cap);
      this.ptr = 0;
      this.cap = 0;
    }
  }
}

export async function loadCoreWasm(custom?: WasmSource): Promise<CoreWasmExports> {
  const inst = await loadRawWasmInstance(custom);
  if (!inst) throw new Error("wasm-core: WebAssembly unavailable or failed to initialize");
  const ex = inst.exports as unknown as CoreWasmExports;
  if (ex.mw_abi_version() !== 2) {
    throw new Error(`wasm-core: unexpected ABI version ${ex.mw_abi_version()}`);
  }
  return ex;
}

export interface WasmSignalConfig {
  url: string;
  callCid: string;
  unifiedSessionId?: string;
  transportMode?: TransportMode;
  includeMetadata?: boolean;
  e2ee?: boolean;
  allowCrossHostMigrate?: boolean;
  hasTokenProvider: boolean;
  wantsStateSnapshots?: boolean;
  wantsStateDeltas?: boolean;
  reconnectBackoffMs: number;
  maxBackoffMs: number;
  maxRetries: number;
  attachTimeoutMs: number;
  tokenTimeoutMs: number;
  handoverOverlapMs: number;
  jitterSeed?: bigint;
  hostSelectsTransport?: boolean;
  codecs: CodecId[];
}

export type WasmSignalCommand =
  | { kind: "dial"; linkId: number; transport: TransportKind; url: string }
  | { kind: "send_stream"; linkId: number; transport: TransportKind; bytes: Uint8Array }
  | { kind: "send_uni_stream"; linkId: number; bytes: Uint8Array }
  | { kind: "send_datagram"; linkId: number; bytes: Uint8Array }
  | { kind: "close_link"; linkId: number }
  | { kind: "request_token"; reqLo: number; reqHi: number; linkId: number; reason: string };

export type WasmSignalEvent =
  | { kind: "json"; payload: Record<string, unknown> }
  | { kind: "custom_event"; name: string; data: Uint8Array };

export interface WasmFlowResult {
  kind: number;
  event?: CustomEvent;
  stats?: StatsReport;
}

export class WasmSignalEngine {
  private readonly ex: CoreWasmExports;
  private readonly slab: ScratchSlab;
  private handle: number;

  constructor(ex: CoreWasmExports, cfg: WasmSignalConfig) {
    this.ex = ex;
    this.slab = new ScratchSlab(ex);
    try {
      const w = new BinaryWriter();
      let flags = 0;
      if (cfg.includeMetadata) flags |= 1 << 0;
      if (cfg.e2ee) flags |= 1 << 1;
      if (cfg.allowCrossHostMigrate) flags |= 1 << 2;
      if (cfg.hasTokenProvider) flags |= 1 << 3;
      if (cfg.wantsStateSnapshots ?? true) flags |= 1 << 4;
      if (cfg.wantsStateDeltas) flags |= 1 << 5;
      if (cfg.hostSelectsTransport) flags |= 1 << 6;
      w.u32(flags);
      w.u32(transportModeToU32(cfg.transportMode));
      w.u32(toSafeU32(cfg.reconnectBackoffMs));
      w.u32(toSafeU32(cfg.maxBackoffMs));
      w.u32(toSafeU32(cfg.maxRetries));
      w.u32(toSafeU32(cfg.attachTimeoutMs));
      w.u32(toSafeU32(cfg.tokenTimeoutMs));
      w.u32(toSafeU32(cfg.handoverOverlapMs));
      w.u64(cfg.jitterSeed ?? 0n);
      w.str16(cfg.url);
      w.str16(cfg.callCid);
      w.str16(cfg.unifiedSessionId);
      w.u8(cfg.codecs.length);
      for (const c of cfg.codecs) w.u8(codecToU32(c));
      const buf = w.finish();
      const ptr = this.slab.writeBytes(buf);
      this.handle = ex.mw_signal_new(ptr, buf.byteLength);
      if (!this.handle) {
        throw new Error("wasm-core: failed to construct SignalEngine");
      }
    } catch (err) {
      this.slab.dispose();
      throw err;
    }
  }

  get state(): ClientState {
    return this.handle ? stateFromI32(this.ex.mw_signal_state(this.handle)) : ClientState.Closed;
  }
  get generation(): number {
    return this.handle ? this.ex.mw_signal_generation(this.handle) : 0;
  }
  get activeTransport(): TransportKind | undefined {
    return this.handle
      ? transportKindFromU32(this.ex.mw_signal_active_transport(this.handle))
      : undefined;
  }
  get activeLinkId(): number {
    return this.handle ? this.ex.mw_signal_active_link_id(this.handle) : 0;
  }
  get mediaCapable(): boolean {
    return this.handle ? this.ex.mw_signal_media_capable(this.handle) !== 0 : false;
  }
  get url(): string {
    if (!this.handle) return "";
    const n = this.ex.mw_signal_url(this.handle);
    if (n <= 0) return "";
    const ptr = this.ex.mw_signal_out_ptr(this.handle);
    return dec.decode(this.slab.mem.u8.subarray(ptr, ptr + n));
  }

  nextDeadlineMs(): number | undefined {
    if (!this.handle) return undefined;
    const outPtr = this.slab.writeAligned(8);
    const rc = this.ex.mw_signal_next_deadline_ms(this.handle, outPtr);
    if (rc !== 1) return undefined;
    return Number(this.slab.mem.dv.getBigUint64(outPtr, true));
  }

  join(initialToken: Uint8Array | undefined, nowMs: number): number {
    if (!this.handle) return -2;
    const len = initialToken?.byteLength ?? 0;
    if (len > MAX_SCRATCH_BYTES) return -1;
    const ptr = len > 0 ? this.slab.writeBytes(initialToken!) : 0;
    return this.ex.mw_signal_join(this.handle, ptr, len, toSafeU64(nowMs));
  }

  supplyToken(reqLo: number, reqHi: number, token: Uint8Array, nowMs: number): boolean {
    if (!this.handle || token.byteLength > MAX_SCRATCH_BYTES) return false;
    const ptr = this.slab.writeBytes(token);
    return (
      this.ex.mw_signal_supply_token(
        this.handle,
        reqLo,
        reqHi,
        ptr,
        token.byteLength,
        toSafeU64(nowMs),
      ) > 0
    );
  }

  failToken(reqLo: number, reqHi: number, nowMs: number): boolean {
    if (!this.handle) return false;
    return this.ex.mw_signal_fail_token(this.handle, reqLo, reqHi, toSafeU64(nowMs)) > 0;
  }

  publish(tracks: Track[]): number {
    if (!this.handle) return -1;
    const w = new BinaryWriter();
    w.u16(tracks.length);
    for (const t of tracks) {
      w.u32(t.trackId);
      w.u8(trackTypeToU32(t.trackType));
      w.u8((t.muted ? 1 : 0) | (t.paused ? 2 : 0));
      const encs = t.encodings ?? [];
      w.u8(encs.length);
      for (const e of encs) {
        w.u8(codecToU32(e.codec));
        w.u8(e.payloadType ?? 0);
        w.u8(e.rtxPayloadType ?? 0);
        w.u8(e.redPayloadType ?? 0);
        w.u32(e.clockRate ?? 0);
        w.u8(e.channels ?? 0);
        w.u8(e.dtx ? 1 : 0);
        w.str16(e.fmtp);
      }
      const lays = t.layers ?? [];
      w.u8(lays.length);
      for (const l of lays) {
        w.u32(l.ssrc ?? 0);
        w.u32(l.rtxSsrc ?? 0);
        w.u32(l.width ?? 0);
        w.u32(l.height ?? 0);
        w.u32(l.fps ?? 0);
        w.u32(l.maxBitrateBps ?? 0);
        w.u8(l.inactive ? 1 : 0);
        w.str16(l.rid);
      }
    }
    const buf = w.finish();
    if (buf.byteLength > MAX_SCRATCH_BYTES) return -1;
    const ptr = this.slab.writeBytes(buf);
    return this.ex.mw_signal_publish(this.handle, ptr, buf.byteLength);
  }

  subscribe(subs: TrackSubscription[]): number {
    if (!this.handle) return -1;
    const w = new BinaryWriter();
    w.u16(subs.length);
    for (const s of subs) {
      const isSession = Boolean(s.sessionId);
      w.u8(isSession ? 1 : 0);
      w.u32(s.participantId ?? 0);
      w.u32(s.trackId ?? 0);
      w.u8(trackTypeToU32(s.trackType));
      w.u32(s.width ?? 0);
      w.u32(s.height ?? 0);
      w.u32(s.maxFps ?? 0);
      w.str16(s.sessionId);
      w.str16(s.rid);
    }
    const buf = w.finish();
    if (buf.byteLength > MAX_SCRATCH_BYTES) return -1;
    const ptr = this.slab.writeBytes(buf);
    return this.ex.mw_signal_subscribe(this.handle, ptr, buf.byteLength);
  }

  sendStats(report: StatsReport): number {
    if (!this.handle) return -1;
    const tracks = report.tracks ?? [];
    if (tracks.length * 32 > MAX_SCRATCH_BYTES) return -1;
    const buf = new Uint8Array(tracks.length * 32);
    const dv = new DataView(buf.buffer);
    for (let i = 0; i < tracks.length; i++) {
      const t = tracks[i]!;
      const o = i * 32;
      dv.setUint32(o + 0, t.trackId >>> 0, true);
      dv.setUint32(o + 4, t.sourceEpoch >>> 0, true);
      dv.setUint32(o + 8, toSafeU32(t.playedMs), true);
      dv.setUint32(o + 12, toSafeU32(t.concealedMs), true);
      dv.setUint32(o + 16, toSafeU32(t.underruns), true);
      dv.setUint32(o + 20, toSafeU32(t.bufferMs), true);
      dv.setUint32(o + 24, toSafeU32(t.packetsLost), true);
      dv.setUint32(o + 28, toSafeU32(t.packetsRecovered), true);
    }
    const ptr = buf.byteLength > 0 ? this.slab.writeBytes(buf) : 0;
    return this.ex.mw_signal_send_stats(
      this.handle,
      toSafeU64(report.seq),
      report.isFinal ? 1 : 0,
      ptr,
      buf.byteLength,
      toSafeU32(report.health?.maxGlitchMs ?? 0),
      toSafeU32(report.health?.uplinkDrops ?? 0),
    );
  }

  sendEvent(name: string, data: Uint8Array, reliable: boolean): number {
    if (!this.handle) return -1;
    const nb = enc.encode(name);
    if (nb.byteLength + data.byteLength > MAX_SCRATCH_BYTES) return -1;
    const [nPtr, dPtr] = this.slab.writePair(nb, data);
    return this.ex.mw_signal_send_event(
      this.handle,
      nPtr,
      nb.byteLength,
      dPtr,
      data.byteLength,
      reliable ? 1 : 0,
    );
  }

  sendRtp(packet: Uint8Array): boolean {
    if (!this.handle || packet.byteLength === 0 || packet.byteLength > MAX_SCRATCH_BYTES) {
      return false;
    }
    const ptr = this.slab.writeBytes(packet);
    return this.ex.mw_signal_send_rtp(this.handle, ptr, packet.byteLength) > 0;
  }

  sendRtcp(packet: Uint8Array): boolean {
    if (!this.handle || packet.byteLength === 0 || packet.byteLength > MAX_SCRATCH_BYTES) {
      return false;
    }
    const ptr = this.slab.writeBytes(packet);
    return this.ex.mw_signal_send_rtcp(this.handle, ptr, packet.byteLength) > 0;
  }

  onLinkConnectedWithTransport(linkId: number, transport: TransportKind, nowMs: number): void {
    if (!this.handle) return;
    const t = transport === TransportKind.Quic ? 1 : transport === TransportKind.Tcp ? 2 : 3;
    this.ex.mw_signal_on_link_connected_transport(this.handle, linkId, t, toSafeU64(nowMs));
  }

  onLinkFailed(linkId: number, code: number, nowMs: number): void {
    if (this.handle) this.ex.mw_signal_on_link_failed(this.handle, linkId, code, toSafeU64(nowMs));
  }

  onLinkMessage(linkId: number, payload: Uint8Array, nowMs: number): void {
    if (!this.handle || payload.byteLength === 0 || payload.byteLength > MAX_SCRATCH_BYTES) return;
    const ptr = this.slab.writeBytes(payload);
    this.ex.mw_signal_on_link_message(this.handle, linkId, ptr, payload.byteLength, toSafeU64(nowMs));
  }

  onLinkUniFrame(linkId: number, frame: Uint8Array, nowMs: number): void {
    if (!this.handle || frame.byteLength === 0 || frame.byteLength > MAX_SCRATCH_BYTES) return;
    const ptr = this.slab.writeBytes(frame);
    this.ex.mw_signal_on_link_uni_frame(this.handle, linkId, ptr, frame.byteLength, toSafeU64(nowMs));
  }

  onFlow(linkId: number, flow: number, payload: Uint8Array, nowMs: number): WasmFlowResult {
    if (!this.handle || payload.byteLength === 0 || payload.byteLength > MAX_SCRATCH_BYTES) {
      return { kind: SIG_DGRAM_NONE };
    }
    const ptr = this.slab.writeBytes(payload);
    const kind = this.ex.mw_signal_on_flow(
      this.handle,
      linkId,
      flow & 0xff,
      ptr,
      payload.byteLength,
      toSafeU64(nowMs),
    );
    if (kind === SIG_DGRAM_RTP || kind === SIG_DGRAM_RTCP) {
      return { kind };
    }
    if (kind === SIG_DGRAM_STATS) {
      const outPtr = this.ex.mw_signal_out_ptr(this.handle);
      const outLen = this.ex.mw_signal_out_len(this.handle);
      if (outLen === 0) return { kind: SIG_DGRAM_NONE };
      const raw = JSON.parse(dec.decode(this.slab.mem.u8.subarray(outPtr, outPtr + outLen))) as {
        seq: number;
        is_final?: boolean;
        tracks?: Array<Record<string, unknown>>;
        health?: { max_glitch_ms?: number; uplink_drops?: number };
      };
      const tracks = Array.isArray(raw.tracks)
        ? raw.tracks.map((tr) => ({
            trackId: Number(tr.track_id ?? 0),
            sourceEpoch: Number(tr.source_epoch ?? 0),
            playedMs: Number(tr.played_ms ?? 0),
            concealedMs: Number(tr.concealed_ms ?? 0),
            underruns: Number(tr.underruns ?? 0),
            bufferMs: Number(tr.buffer_ms ?? 0),
            packetsLost: Number(tr.packets_lost ?? 0),
            packetsRecovered: Number(tr.packets_recovered ?? 0),
          }))
        : [];
      const stats: StatsReport = {
        seq: Number(raw.seq ?? 0),
        ...(raw.is_final ? { isFinal: true } : {}),
        tracks,
        ...(raw.health
          ? {
              health: {
                maxGlitchMs: Number(raw.health.max_glitch_ms ?? 0),
                uplinkDrops: Number(raw.health.uplink_drops ?? 0),
              },
            }
          : {}),
      };
      return { kind, stats };
    }
    if (kind === SIG_DGRAM_CUSTOM_EVENT) {
      const outPtr = this.ex.mw_signal_out_ptr(this.handle);
      const outLen = this.ex.mw_signal_out_len(this.handle);
      if (outLen === 0) return { kind: SIG_DGRAM_NONE };
      const u8 = this.slab.mem.u8;
      const nlen = u8[outPtr]!;
      if (1 + nlen > outLen) return { kind: SIG_DGRAM_NONE };
      const name = dec.decode(u8.subarray(outPtr + 1, outPtr + 1 + nlen));
      return { kind, event: { name, data: u8.slice(outPtr + 1 + nlen, outPtr + outLen) } };
    }
    return { kind: SIG_DGRAM_NONE };
  }

  networkChanged(nowMs: number): void {
    if (this.handle) this.ex.mw_signal_network_changed(this.handle, toSafeU64(nowMs));
  }

  networkPath(online: boolean, network: string, nowMs: number): void {
    if (!this.handle) return;
    const b = enc.encode(network);
    if (b.byteLength > MAX_SCRATCH_BYTES) return;
    const ptr = b.byteLength > 0 ? this.slab.writeBytes(b) : 0;
    this.ex.mw_signal_network_path(this.handle, online ? 1 : 0, ptr, b.byteLength, toSafeU64(nowMs));
  }

  pollTimers(nowMs: number): void {
    if (this.handle) this.ex.mw_signal_poll_timers(this.handle, toSafeU64(nowMs));
  }

  leave(reason?: string): void {
    if (!this.handle) return;
    const b = reason ? enc.encode(reason) : new Uint8Array(0);
    if (b.byteLength > MAX_SCRATCH_BYTES) return;
    const ptr = b.byteLength > 0 ? this.slab.writeBytes(b) : 0;
    this.ex.mw_signal_leave(this.handle, ptr, b.byteLength);
  }

  pollCommand(): WasmSignalCommand | undefined {
    if (!this.handle) return undefined;
    const kind = this.ex.mw_signal_poll_command(this.handle);
    if (kind <= 0) return undefined;
    const u32 = this.slab.mem.u32;
    const m = this.ex.mw_signal_meta_ptr(this.handle) >>> 2;
    const linkId = u32[m]!;
    const outPtr = this.ex.mw_signal_out_ptr(this.handle);
    const outLen = this.ex.mw_signal_out_len(this.handle);
    const u8 = this.slab.mem.u8;
    switch (kind) {
      case SIG_CMD_DIAL:
        return {
          kind: "dial",
          linkId,
          transport: transportKindFromU32(u32[m + 1]!) ?? TransportKind.Ws,
          url: outLen > 0 ? dec.decode(u8.subarray(outPtr, outPtr + outLen)) : "",
        };
      case SIG_CMD_SEND_STREAM:
        return {
          kind: "send_stream",
          linkId,
          transport: transportKindFromU32(u32[m + 1]!) ?? TransportKind.Ws,
          bytes: outLen > 0 ? u8.slice(outPtr, outPtr + outLen) : new Uint8Array(0),
        };
      case SIG_CMD_SEND_UNI_STREAM:
        return {
          kind: "send_uni_stream",
          linkId,
          bytes: outLen > 0 ? u8.slice(outPtr, outPtr + outLen) : new Uint8Array(0),
        };
      case SIG_CMD_SEND_DATAGRAM:
        return {
          kind: "send_datagram",
          linkId,
          bytes: outLen > 0 ? u8.slice(outPtr, outPtr + outLen) : new Uint8Array(0),
        };
      case SIG_CMD_CLOSE_LINK:
        return { kind: "close_link", linkId };
      case SIG_CMD_REQUEST_TOKEN:
        return {
          kind: "request_token",
          linkId,
          reqLo: u32[m + 2]!,
          reqHi: u32[m + 3]!,
          reason: outLen > 0 ? dec.decode(u8.subarray(outPtr, outPtr + outLen)) : "",
        };
      default:
        return undefined;
    }
  }

  pollEvent(): WasmSignalEvent | undefined {
    if (!this.handle) return undefined;
    const kind = this.ex.mw_signal_poll_event(this.handle);
    if (kind <= 0) return undefined;
    const outPtr = this.ex.mw_signal_out_ptr(this.handle);
    const outLen = this.ex.mw_signal_out_len(this.handle);
    const u8 = this.slab.mem.u8;
    if (kind === SIG_EV_JSON) {
      return {
        kind: "json",
        payload: JSON.parse(dec.decode(u8.subarray(outPtr, outPtr + outLen))) as Record<
          string,
          unknown
        >,
      };
    }
    if (kind === SIG_EV_CUSTOM_EVENT) {
      if (outLen === 0) return undefined;
      const nlen = u8[outPtr]!;
      if (1 + nlen > outLen) return undefined;
      const name = dec.decode(u8.subarray(outPtr + 1, outPtr + 1 + nlen));
      return { kind: "custom_event", name, data: u8.slice(outPtr + 1 + nlen, outPtr + outLen) };
    }
    return undefined;
  }

  resolveSsrcBasic(ssrc: number):
    | {
        receiverId: number;
        participantId: number;
        trackId: number;
        isRtx: boolean;
        layerIndex: number;
      }
    | undefined {
    if (!this.handle) return undefined;
    const outPtr = this.slab.writeAligned(20);
    if (this.ex.mw_signal_resolve_ssrc_basic(this.handle, ssrc >>> 0, outPtr, 5) !== 1) {
      return undefined;
    }
    const u32 = this.slab.mem.u32;
    const o = outPtr >>> 2;
    return {
      receiverId: u32[o]!,
      participantId: u32[o + 1]!,
      trackId: u32[o + 2]!,
      isRtx: u32[o + 3]! !== 0,
      layerIndex: u32[o + 4]!,
    };
  }

  resolveSsrc(ssrc: number, pt: number): ResolvedMediaRoute | undefined {
    if (!this.handle) return undefined;
    const outPtr = this.slab.writeAligned(32);
    if (this.ex.mw_signal_resolve_ssrc(this.handle, ssrc >>> 0, pt & 0xff, outPtr, 8) !== 1) {
      return undefined;
    }
    const u32 = this.slab.mem.u32;
    const o = outPtr >>> 2;
    return {
      payloadType: pt & 0xff,
      receiverId: u32[o]!,
      participantId: u32[o + 1]!,
      trackId: u32[o + 2]!,
      isRtx: u32[o + 3]! !== 0,
      isRed: u32[o + 4]! !== 0,
      trackType: trackTypeFromU32(u32[o + 5]!),
      codec: codecFromU32(u32[o + 6]!),
      layerIndex: u32[o + 7]!,
    };
  }

  dispose(): void {
    if (this.handle) {
      this.ex.mw_signal_free(this.handle);
      this.handle = 0;
    }
    this.slab.dispose();
  }
}

export class WasmMediaEngine {
  private readonly ex: CoreWasmExports;
  private readonly slab: ScratchSlab;
  private handle: number;

  constructor(
    ex: CoreWasmExports,
    ssrc: number,
    rtxSsrc: number,
    pt: number,
    rtxPt: number,
    redPt: number,
  ) {
    this.ex = ex;
    this.slab = new ScratchSlab(ex, 8 * 1024);
    this.handle = ex.mw_media_new(ssrc >>> 0, rtxSsrc >>> 0, pt, rtxPt, redPt);
    if (!this.handle) {
      this.slab.dispose();
      throw new Error("wasm-core: failed to construct MediaEngine");
    }
  }

  private collectPackets(count: number): Uint8Array[] {
    if (count <= 0) return [];
    const base = this.ex.mw_media_out_ptr(this.handle);
    const u8 = this.slab.mem.u8;
    const out: Uint8Array[] = [];
    for (let i = 0; i < count; i++) {
      const off = this.ex.mw_media_packet_offset(this.handle, i);
      const len = this.ex.mw_media_packet_len(this.handle, i);
      out.push(u8.slice(base + off, base + off + len));
    }
    return out;
  }

  configureTx(opts: {
    ssrc: number;
    rtxSsrc: number;
    pt: number;
    rtxPt: number;
    redPt: number;
    red: boolean;
    rtx: boolean;
    publish: boolean;
    dtx: boolean;
    preserveClock: boolean;
    bitrateBps: number;
    initialSeq: number;
    initialRtxSeq: number;
    initialTs: number;
  }): void {
    if (!this.handle) return;
    let flags = 0;
    if (opts.red) flags |= 1 << 0;
    if (opts.rtx) flags |= 1 << 1;
    if (opts.publish) flags |= 1 << 2;
    if (opts.dtx) flags |= 1 << 3;
    if (opts.preserveClock) flags |= 1 << 4;
    this.ex.mw_media_configure_tx(
      this.handle,
      opts.ssrc >>> 0,
      opts.rtxSsrc >>> 0,
      opts.pt,
      opts.rtxPt,
      opts.redPt,
      flags,
      opts.bitrateBps >>> 0,
      opts.initialSeq & 0xffff,
      opts.initialRtxSeq & 0xffff,
      opts.initialTs >>> 0,
    );
  }

  setMuted(muted: boolean): void {
    if (this.handle) this.ex.mw_media_set_muted(this.handle, muted ? 1 : 0);
  }
  onPathChanged(): void {
    if (this.handle) this.ex.mw_media_on_path_changed(this.handle);
  }

  rateAdvice(
    isQuic: boolean,
    nowMs: number,
  ): { bitrateBps: number; redDepth: number; lossHintPct: number } {
    if (!this.handle) return { bitrateBps: 32_000, redDepth: 0, lossHintPct: 0 };
    if (this.ex.mw_media_rate_advice(this.handle, isQuic ? 1 : 0, toSafeU64(nowMs)) !== 1) {
      return { bitrateBps: 32_000, redDepth: 0, lossHintPct: 0 };
    }
    const u32 = this.slab.mem.u32;
    const m = this.ex.mw_media_meta_ptr(this.handle) >>> 2;
    return { bitrateBps: u32[m]!, redDepth: u32[m + 1]!, lossHintPct: u32[m + 2]! };
  }

  pauseTxClock(): void {
    if (this.handle) this.ex.mw_media_pause_tx_clock(this.handle);
  }

  skipTxSamples(samples: number): void {
    if (this.handle && samples > 0) {
      this.ex.mw_media_skip_tx_samples(this.handle, toSafeU32(samples));
    }
  }

  noteTxFallback(redWireLen: number, primaryWireLen: number, dropped: boolean): void {
    if (this.handle) {
      this.ex.mw_media_note_tx_fallback(
        this.handle,
        toSafeU32(redWireLen),
        toSafeU32(primaryWireLen),
        dropped ? 1 : 0,
      );
    }
  }

  pushEncodedOpusExt(
    opus: Uint8Array,
    redDepth: number,
    maxDatagramBytes: number,
    durationSamples: number,
    forceMarker: boolean,
    nowMs: number,
  ): { packet: Uint8Array; fallback?: Uint8Array } | undefined {
    if (!this.handle || opus.byteLength === 0 || opus.byteLength > MAX_SCRATCH_BYTES) {
      return undefined;
    }
    const ptr = this.slab.writeBytes(opus);
    const n = this.ex.mw_media_push_encoded_opus_ext(
      this.handle,
      ptr,
      opus.byteLength,
      redDepth,
      toSafeU32(maxDatagramBytes),
      toSafeU32(durationSamples),
      forceMarker ? 1 : 0,
      toSafeU64(nowMs),
    );
    if (n <= 0) return undefined;
    const pkts = this.collectPackets(n);
    const first = pkts[0];
    if (!first) return undefined;
    return pkts[1] ? { packet: first, fallback: pkts[1] } : { packet: first };
  }

  ingestRtcp(raw: Uint8Array, isQuic: boolean, rttMs: number, nowMs: number): Uint8Array[] {
    if (!this.handle || raw.byteLength === 0 || raw.byteLength > MAX_SCRATCH_BYTES) return [];
    const ptr = this.slab.writeBytes(raw);
    const n = this.ex.mw_media_ingest_rtcp(
      this.handle,
      ptr,
      raw.byteLength,
      isQuic ? 1 : 0,
      toSafeU32(rttMs),
      toSafeU64(nowMs),
    );
    return this.collectPackets(n);
  }

  tickRtcp(nowMs: number, rttMs: number): Uint8Array[] {
    if (!this.handle) return [];
    const n = this.ex.mw_media_tick_rtcp(this.handle, toSafeU64(nowMs), toSafeU32(rttMs));
    return this.collectPackets(n);
  }

  dispose(): void {
    if (this.handle) {
      this.ex.mw_media_free(this.handle);
      this.handle = 0;
    }
    this.slab.dispose();
  }
}
