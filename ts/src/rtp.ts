import { PiccoloError } from "./errors.ts";
import type { RtpPacket } from "./types.ts";

export const MIN_RTP_HEADER = 12;
export const MAX_RTP_DATAGRAM = 1400;
export const RED_PAYLOAD_TYPE = 63;
export const RTX_PAYLOAD_TYPE = 112;

/** Parse an RFC 3550 (+ RFC 8285 extension & padding) RTP packet without copying payload. */
export function parseRtpPacket(raw: Uint8Array): RtpPacket {
  if (raw.length < MIN_RTP_HEADER) {
    throw new PiccoloError("protocol", "truncated RTP header");
  }
  const b0 = raw[0]!;
  const version = b0 >>> 6;
  if (version !== 2) {
    throw new PiccoloError("protocol", `unsupported RTP version ${version}`);
  }
  const padding = (b0 & 0x20) !== 0;
  const extension = (b0 & 0x10) !== 0;
  const csrcCount = b0 & 0x0f;
  const b1 = raw[1]!;
  const marker = (b1 & 0x80) !== 0;
  const payloadType = b1 & 0x7f;

  const view = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  const sequenceNumber = view.getUint16(2, false);
  const timestamp = view.getUint32(4, false);
  const ssrc = view.getUint32(8, false);

  let offset = MIN_RTP_HEADER;
  if (raw.length < offset + csrcCount * 4) {
    throw new PiccoloError("protocol", "truncated RTP CSRC list");
  }
  const csrcs: number[] = [];
  for (let i = 0; i < csrcCount; i++) {
    csrcs.push(view.getUint32(offset, false));
    offset += 4;
  }

  let extensionProfile: number | undefined;
  let extensionData: Uint8Array | undefined;
  if (extension) {
    if (raw.length < offset + 4) {
      throw new PiccoloError("protocol", "truncated RTP extension header");
    }
    extensionProfile = view.getUint16(offset, false);
    const extWords = view.getUint16(offset + 2, false);
    offset += 4;
    const extBytes = extWords * 4;
    if (raw.length < offset + extBytes) {
      throw new PiccoloError("protocol", "truncated RTP extension payload");
    }
    extensionData = raw.subarray(offset, offset + extBytes);
    offset += extBytes;
  }

  let end = raw.length;
  if (padding) {
    if (end <= offset) {
      throw new PiccoloError("protocol", "invalid RTP padding");
    }
    const padLen = raw[end - 1]!;
    if (padLen === 0 || padLen > end - offset) {
      throw new PiccoloError("protocol", `invalid RTP padding length ${padLen}`);
    }
    end -= padLen;
  }

  return {
    version,
    padding,
    extension,
    marker,
    payloadType,
    sequenceNumber,
    timestamp,
    ssrc,
    csrcs,
    extensionProfile,
    extensionData,
    payload: raw.subarray(offset, end),
  };
}

export interface EncodeRtpOptions {
  payloadType: number;
  sequenceNumber: number;
  timestamp: number;
  ssrc: number;
  payload: Uint8Array;
  marker?: boolean;
  csrcs?: readonly number[];
  extensionProfile?: number;
  extensionData?: Uint8Array;
}

/** Serialize an RTP v2 packet (with optional CSRC list and RFC 8285 header extension). */
export function encodeRtpPacket(opts: EncodeRtpOptions): Uint8Array {
  const csrcs = opts.csrcs ?? [];
  if (csrcs.length > 15) {
    throw new PiccoloError("invalid_argument", "RTP CSRC count exceeds 15");
  }
  const hasExt = opts.extensionProfile !== undefined && opts.extensionData !== undefined;
  const extWords = hasExt ? Math.ceil(opts.extensionData!.length / 4) : 0;
  const extTotal = hasExt ? 4 + extWords * 4 : 0;
  const headerLen = MIN_RTP_HEADER + csrcs.length * 4 + extTotal;
  const out = new Uint8Array(headerLen + opts.payload.length);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);

  out[0] = 0x80 | (hasExt ? 0x10 : 0) | csrcs.length;
  out[1] = (opts.marker ? 0x80 : 0) | (opts.payloadType & 0x7f);
  view.setUint16(2, opts.sequenceNumber & 0xffff, false);
  view.setUint32(4, opts.timestamp >>> 0, false);
  view.setUint32(8, opts.ssrc >>> 0, false);

  let off = MIN_RTP_HEADER;
  for (const csrc of csrcs) {
    view.setUint32(off, csrc >>> 0, false);
    off += 4;
  }
  if (hasExt) {
    view.setUint16(off, opts.extensionProfile! & 0xffff, false);
    view.setUint16(off + 2, extWords, false);
    out.set(opts.extensionData!, off + 4);
    off += extTotal;
  }
  out.set(opts.payload, off);
  return out;
}

export interface RedBlock {
  readonly seq: number;
  readonly ts: number;
  readonly pt: number;
  readonly payload: Uint8Array;
  readonly isRecovered: boolean;
}


export function opusPacketDuration48k(payload: Uint8Array): number | undefined {
  if (payload.length === 0) return undefined;
  const toc = payload[0]!;
  const cfg = toc >>> 3;
  let frameSamples: number;
  if (cfg < 12) {
    const sizes = [480, 960, 1920, 2880];
    frameSamples = sizes[cfg & 3]!;
  } else if (cfg < 16) {
    frameSamples = (cfg & 1) === 0 ? 480 : 960;
  } else {
    const sizes = [120, 240, 480, 960];
    frameSamples = sizes[cfg & 3]!;
  }
  const code = toc & 3;
  let frames: number;
  if (code === 0) {
    frames = 1;
  } else if (code === 1 || code === 2) {
    frames = 2;
  } else {
    if (payload.length < 2) return undefined;
    frames = payload[1]! & 0x3f;
    if (frames === 0 || frames > 48) return undefined;
  }
  return frameSamples * frames;
}

/**
 * Unpack an RFC 2198 RED packet (0..3 redundant blocks), returning blocks
 * oldest-first. When `expectedPt` is provided and non-zero, every block must
 * match `expectedPt & 0x7f`. Returns `null` on malformed or overlapping input.
 */
export function unpackRedPacket(pkt: Uint8Array, expectedPt?: number): RedBlock[] | null {
  if (pkt.length <= MIN_RTP_HEADER || pkt.length > MAX_RTP_DATAGRAM) {
    return null;
  }
  let parsed: RtpPacket;
  try {
    parsed = parseRtpPacket(pkt);
  } catch {
    return null;
  }
  const body = parsed.payload;
  const maxRedundantBlocks = 3;
  let n = 0;
  while (4 * n < body.length && (body[4 * n]! & 0x80) !== 0) {
    n++;
    if (n > maxRedundantBlocks) {
      return null;
    }
  }
  const headerEnd = 4 * n + 1;
  if (headerEnd > body.length) {
    return null;
  }
  const view = new DataView(body.buffer, body.byteOffset, body.byteLength);
  let checkAt = headerEnd;
  for (let i = 0; i < n; i++) {
    const size = view.getUint32(4 * i, false) & 0x3ff;
    if (size === 0 || size >= body.length - checkAt) {
      return null;
    }
    checkAt += size;
  }
  if (checkAt >= body.length) {
    return null;
  }
  const filterPt = expectedPt !== undefined && expectedPt !== 0 ? expectedPt & 0x7f : undefined;
  if (filterPt !== undefined) {
    for (let i = 0; i < n; i++) {
      if ((body[4 * i]! & 0x7f) !== filterPt) {
        return null;
      }
    }
    if ((body[4 * n]! & 0x7f) !== filterPt) {
      return null;
    }
  }
  const out: RedBlock[] = [];
  let at = headerEnd;
  let prevOffset = Infinity;
  for (let i = 0; i < n; i++) {
    const h = view.getUint32(4 * i, false);
    const size = h & 0x3ff;
    const offset = (h >>> 10) & 0x3fff;
    const nextOffset = i + 1 < n ? (view.getUint32(4 * (i + 1), false) >>> 10) & 0x3fff : 0;
    const blockPt = body[4 * i]! & 0x7f;
    const payload = body.subarray(at, at + size);
    if (offset === 0 || offset >= prevOffset || offset <= nextOffset) {
      return null;
    }
    if (blockPt !== 0 && blockPt !== 8) {
      const dur = opusPacketDuration48k(payload);
      if (dur === undefined || dur > offset - nextOffset) {
        return null;
      }
    }
    prevOffset = offset;
    out.push({
      seq: (parsed.sequenceNumber - (n - i)) & 0xffff,
      ts: (parsed.timestamp - offset) >>> 0,
      pt: blockPt,
      payload,
      isRecovered: true,
    });
    at += size;
  }
  out.push({
    seq: parsed.sequenceNumber,
    ts: parsed.timestamp,
    pt: body[4 * n]! & 0x7f,
    payload: body.subarray(at),
    isRecovered: false,
  });
  return out;
}


export interface UnwrappedRtx {
  readonly origSeq: number;
  readonly ts: number;
  readonly marker: boolean;
  readonly payload: Uint8Array;
  readonly rtp: Uint8Array;
}


export function unwrapRtxPacket(
  pkt: Uint8Array,
  primarySsrc: number,
  primaryPt: number,
): UnwrappedRtx | null {
  let parsed: RtpPacket;
  try {
    parsed = parseRtpPacket(pkt);
  } catch {
    return null;
  }
  if (parsed.payload.length < 2) {
    return null;
  }
  const origSeq = (parsed.payload[0]! << 8) | parsed.payload[1]!;
  const payload = parsed.payload.subarray(2);
  const rtp = new Uint8Array(MIN_RTP_HEADER + payload.length);
  const view = new DataView(rtp.buffer, rtp.byteOffset, rtp.byteLength);
  rtp[0] = 0x80;
  rtp[1] = (parsed.marker ? 0x80 : 0) | (primaryPt & 0x7f);
  view.setUint16(2, origSeq, false);
  view.setUint32(4, parsed.timestamp >>> 0, false);
  view.setUint32(8, primarySsrc >>> 0, false);
  rtp.set(payload, MIN_RTP_HEADER);
  return {
    origSeq,
    ts: parsed.timestamp,
    marker: parsed.marker,
    payload: rtp.subarray(MIN_RTP_HEADER),
    rtp,
  };
}



/**
 * Encode a compound RTCP packet `[empty RR][RFC 4585 Generic NACK PT=205 FMT=1]`.
 * Returns an empty `Uint8Array` when `seqs` is empty.
 */
export function encodeNackCompound(
  senderSsrc: number,
  mediaSsrc: number,
  seqs: readonly number[],
): Uint8Array {
  if (seqs.length === 0) {
    return new Uint8Array(0);
  }
  const unique: number[] = [];
  const seen = new Set<number>();
  for (const raw of seqs) {
    const s = raw & 0xffff;
    if (!seen.has(s)) {
      seen.add(s);
      unique.push(s);
    }
  }
  const pairs: Array<{ pid: number; blp: number }> = [];
  const used = new Uint8Array(unique.length);
  for (let i = 0; i < unique.length; i++) {
    if (used[i]) continue;
    const pid = unique[i]!;
    used[i] = 1;
    let blp = 0;
    for (let j = i + 1; j < unique.length; j++) {
      if (used[j]) continue;
      const diff = (unique[j]! - pid) & 0xffff;
      if (diff >= 1 && diff <= 16) {
        blp |= 1 << (diff - 1);
        used[j] = 1;
      }
    }
    pairs.push({ pid, blp });
  }
  // 8B empty RR + 12B NACK header + 4B per PID/BLP entry.
  const nackWords = 2 + pairs.length;
  const out = new Uint8Array(8 + (nackWords + 1) * 4);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  // Empty Receiver Report (V=2, RC=0, PT=201, length=1).
  out[0] = 0x80;
  out[1] = 201;
  view.setUint16(2, 1, false);
  view.setUint32(4, senderSsrc >>> 0, false);
  // Generic NACK (V=2, FMT=1, PT=205).
  out[8] = 0x81;
  out[9] = 205;
  view.setUint16(10, nackWords, false);
  view.setUint32(12, senderSsrc >>> 0, false);
  view.setUint32(16, mediaSsrc >>> 0, false);
  let off = 20;
  for (const p of pairs) {
    view.setUint16(off, p.pid, false);
    view.setUint16(off + 2, p.blp, false);
    off += 4;
  }
  return out;
}


export interface NackTrackerOptions {
  maxGapWindow?: number;
  maxSeqsPerNack?: number;
  minIntervalMs?: number;
  retryIntervalMs?: number;
  maxRetries?: number;
}

/**
 * Bounded, rate-limited RTP sequence gap tracker that emits up to 16 missing
 * primary sequence numbers per Generic NACK burst.
 */
export class NackTracker {
  private readonly maxGapWindow: number;
  private readonly maxSeqsPerNack: number;
  private readonly minIntervalMs: number;
  private readonly retryIntervalMs: number;
  private readonly maxRetries: number;
  private initialized = false;
  private maxSeq = 0;
  private lastSentMs = -Infinity;
  private readonly pending = new Map<number, { retries: number; lastSentMs: number }>();

  constructor(opts?: NackTrackerOptions) {
    this.maxGapWindow = Math.min(64, Math.max(1, opts?.maxGapWindow ?? 64));
    this.maxSeqsPerNack = Math.min(16, Math.max(1, opts?.maxSeqsPerNack ?? 16));
    this.minIntervalMs = Math.max(0, opts?.minIntervalMs ?? 20);
    this.retryIntervalMs = Math.max(0, opts?.retryIntervalMs ?? 40);
    this.maxRetries = Math.max(1, opts?.maxRetries ?? 3);
  }

  record(seq: number, nowMs = Date.now()): number[] {
    this.recordSeq(seq);
    return this.collect(nowMs);
  }

  recordSeq(seq: number): void {
    const s = seq & 0xffff;
    if (!this.initialized) {
      this.initialized = true;
      this.maxSeq = s;
      return;
    }
    let diff = (s - this.maxSeq) & 0xffff;
    if (diff >= 0x8000) diff -= 0x10000;
    if (diff > 0) {
      if (diff > 3000) {
        this.reset();
        this.initialized = true;
        this.maxSeq = s;
        return;
      }
      if (diff > 1) {
        const missingCount = Math.min(diff - 1, this.maxGapWindow);
        const startSeq = (s - missingCount) & 0xffff;
        for (let i = 0; i < missingCount; i++) {
          const m = (startSeq + i) & 0xffff;
          if (!this.pending.has(m)) {
            if (this.pending.size >= this.maxGapWindow) {
              const oldest = this.pending.keys().next().value;
              if (oldest !== undefined) this.pending.delete(oldest);
            }
            this.pending.set(m, { retries: 0, lastSentMs: -Infinity });
          }
        }
      }
      this.maxSeq = s;
      for (const m of [...this.pending.keys()]) {
        const ago = (this.maxSeq - m) & 0xffff;
        if (ago >= this.maxGapWindow) {
          this.pending.delete(m);
        }
      }
    } else {
      const ago = -diff;
      if (ago > 3000) {
        this.reset();
        this.initialized = true;
        this.maxSeq = s;
        return;
      }
      this.pending.delete(s);
    }
  }

  collect(nowMs = Date.now()): number[] {
    if (this.pending.size === 0 || nowMs - this.lastSentMs < this.minIntervalMs) {
      return [];
    }
    const out: number[] = [];
    for (const [m, entry] of [...this.pending.entries()]) {
      if (out.length >= this.maxSeqsPerNack) break;
      if (entry.retries > 0 && nowMs - entry.lastSentMs < this.retryIntervalMs) continue;
      out.push(m);
      const next = entry.retries + 1;
      if (next >= this.maxRetries) {
        this.pending.delete(m);
      } else {
        this.pending.set(m, { retries: next, lastSentMs: nowMs });
      }
    }
    if (out.length > 0) {
      this.lastSentMs = nowMs;
    }
    return out;
  }

  /** Mark a sequence number as recovered (e.g. via RED or RTX) without emitting NACKs. */
  markReceived(seq: number): void {
    this.pending.delete(seq & 0xffff);
  }

  reset(): void {
    this.initialized = false;
    this.maxSeq = 0;
    this.lastSentMs = -Infinity;
    this.pending.clear();
  }
}
