import { parseRtcpCompound, reportOffsets, type ParsedRtcpNack } from "./rtcp.ts";
import { PiccoloError } from "./errors.ts";
import type { RtpPacket } from "./types.ts";

export const MIN_RTP_HEADER = 12;
export const MAX_RTP_DATAGRAM = 1400;
export const RED_PAYLOAD_TYPE = 63;
export const RTX_PAYLOAD_TYPE = 112;

/** RFC 5761 RTP/RTCP demultiplexing (second byte in 192..=223 means RTCP). */
export function isRtcp(packet: Uint8Array): boolean {
  return packet.length >= 2 && packet[1]! >= 192 && packet[1]! <= 223;
}

/** RFC 5761: payload types 64..=95 conflict with RTCP. */
export function isPayloadTypeMuxSafe(pt: number): boolean {
  return Number.isInteger(pt) && pt >= 0 && pt < 128 && (pt < 64 || pt > 95);
}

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

/** Return a copy of `raw` with its RTP SSRC overwritten. */
export function rewriteRtpSsrc(raw: Uint8Array, ssrc: number): Uint8Array {
  if (raw.length < MIN_RTP_HEADER) {
    throw new PiccoloError("protocol", "truncated RTP header");
  }
  const out = raw.slice();
  new DataView(out.buffer, out.byteOffset, out.byteLength).setUint32(8, ssrc >>> 0, false);
  return out;
}

/** Stateful RTP audio packetizer with wrapping 16-bit sequence and 32-bit sample timestamp. */
export class RtpAudioPacketizer {
  readonly ssrc: number;
  readonly payloadType: number;
  private seq: number;
  private ts: number;

  constructor(options: {
    ssrc: number;
    payloadType: number;
    initialSequence?: number;
    initialTimestamp?: number;
  }) {
    this.ssrc = options.ssrc >>> 0;
    this.payloadType = options.payloadType & 0x7f;
    this.seq = (options.initialSequence ?? 1) & 0xffff;
    this.ts = (options.initialTimestamp ?? 0) >>> 0;
  }

  packetize(payload: Uint8Array, durationSamples = 960, marker = false): Uint8Array {
    const pkt = encodeRtpPacket({
      payloadType: this.payloadType,
      sequenceNumber: this.seq,
      timestamp: this.ts,
      ssrc: this.ssrc,
      payload,
      marker,
    });
    this.seq = (this.seq + 1) & 0xffff;
    this.ts = (this.ts + (durationSamples >>> 0)) >>> 0;
    return pkt;
  }

  /** Advance the media clock over audio that was never sent, leaving the sequence contiguous. */
  skip(durationSamples: number): void {
    this.ts = (this.ts + (durationSamples >>> 0)) >>> 0;
  }

  get nextSequence(): number {
    return this.seq;
  }

  get nextTimestamp(): number {
    return this.ts;
  }
}

export interface PackRedOptions {
  redPt?: number;
  primaryPt: number;
  marker?: boolean;
  seq: number;
  ts: number;
  ssrc: number;
  prevTs: number;
  prevPayload: Uint8Array;
  currPayload: Uint8Array;
}

export interface RedBlock {
  readonly seq: number;
  readonly ts: number;
  readonly pt: number;
  readonly payload: Uint8Array;
  readonly isRecovered: boolean;
}

/**
 * Pack 1 redundant previous frame + 1 primary frame using RFC 2198 RED.
 * Returns `null` if timestamp delta >= 16384, previous payload exceeds 1023 B,
 * either payload is empty, or the resulting packet exceeds `MAX_RTP_DATAGRAM`.
 */
export function packRedPacket(opts: PackRedOptions): Uint8Array | null {
  const prevLen = opts.prevPayload.length;
  const currLen = opts.currPayload.length;
  if (prevLen === 0 || prevLen > 1023 || currLen === 0) {
    return null;
  }
  const tsOffset = (opts.ts - opts.prevTs) >>> 0;
  if (tsOffset === 0 || tsOffset >= 16384) {
    return null;
  }
  const redPt = (opts.redPt ?? RED_PAYLOAD_TYPE) & 0x7f;
  const primaryPt = opts.primaryPt & 0x7f;
  const total = MIN_RTP_HEADER + 4 + 1 + prevLen + currLen;
  if (total > MAX_RTP_DATAGRAM) {
    return null;
  }
  const out = new Uint8Array(total);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  out[0] = 0x80;
  out[1] = (opts.marker ? 0x80 : 0) | redPt;
  view.setUint16(2, opts.seq & 0xffff, false);
  view.setUint32(4, opts.ts >>> 0, false);
  view.setUint32(8, opts.ssrc >>> 0, false);
  const hdr = (((0x80 | primaryPt) << 24) | ((tsOffset & 0x3fff) << 10) | (prevLen & 0x3ff)) >>> 0;
  view.setUint32(MIN_RTP_HEADER, hdr, false);
  out[MIN_RTP_HEADER + 4] = primaryPt;
  out.set(opts.prevPayload, MIN_RTP_HEADER + 5);
  out.set(opts.currPayload, MIN_RTP_HEADER + 5 + prevLen);
  return out;
}

export interface RedPrevFrame {
  readonly ts: number;
  readonly payload: Uint8Array;
}

export interface PackRedMultiOptions {
  redPt?: number;
  primaryPt: number;
  marker?: boolean;
  seq: number;
  ts: number;
  ssrc: number;
  prev: readonly RedPrevFrame[];
  currPayload: Uint8Array;
  maxBytes?: number;
}

/**
 * Pack up to 3 consecutive redundant frames (ordered oldest-first: n-k .. n-1)
 * plus primary frame using RFC 2198 RED. Drops any oldest prefix that exceeds
 * the 14-bit timestamp offset, 10-bit length, or `maxBytes` (clamped to MAX_RTP_DATAGRAM).
 */
export function packRedMultiPacket(opts: PackRedMultiOptions): Uint8Array | null {
  const currLen = opts.currPayload.length;
  if (currLen === 0) return null;
  const maxBytes =
    opts.maxBytes !== undefined && opts.maxBytes > 0
      ? Math.min(opts.maxBytes, MAX_RTP_DATAGRAM)
      : MAX_RTP_DATAGRAM;
  const minIdx = Math.max(0, opts.prev.length - 3);
  let chosenStart = opts.prev.length;
  let prevOffset = 0;
  for (let i = opts.prev.length - 1; i >= minIdx; i--) {
    const p = opts.prev[i]!;
    const offset = (opts.ts - p.ts) >>> 0;
    if (p.payload.length === 0 || p.payload.length > 1023 || offset === 0 || offset >= 16384) {
      break;
    }
    if (chosenStart < opts.prev.length && offset <= prevOffset) {
      break;
    }
    chosenStart = i;
    prevOffset = offset;
  }
  let chosen = opts.prev.slice(chosenStart);
  let total = 0;
  while (true) {
    if (chosen.length === 0) return null;
    const hdrLen = 4 * chosen.length + 1;
    let dataLen = 0;
    for (const b of chosen) dataLen += b.payload.length;
    total = MIN_RTP_HEADER + hdrLen + dataLen + currLen;
    if (total <= maxBytes) break;
    chosen = chosen.slice(1);
  }
  const redPt = (opts.redPt ?? RED_PAYLOAD_TYPE) & 0x7f;
  const primaryPt = opts.primaryPt & 0x7f;
  const out = new Uint8Array(total);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  out[0] = 0x80;
  out[1] = (opts.marker ? 0x80 : 0) | redPt;
  view.setUint16(2, opts.seq & 0xffff, false);
  view.setUint32(4, opts.ts >>> 0, false);
  view.setUint32(8, opts.ssrc >>> 0, false);
  let pos = MIN_RTP_HEADER;
  for (const b of chosen) {
    const tsOffset = (opts.ts - b.ts) >>> 0;
    const hdr =
      (((0x80 | primaryPt) << 24) | ((tsOffset & 0x3fff) << 10) | (b.payload.length & 0x3ff)) >>> 0;
    view.setUint32(pos, hdr, false);
    pos += 4;
  }
  out[pos++] = primaryPt;
  for (const b of chosen) {
    out.set(b.payload, pos);
    pos += b.payload.length;
  }
  out.set(opts.currPayload, pos);
  return out;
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

export interface PackRtxOptions {
  rtxPt?: number;
  marker?: boolean;
  rtxSeq: number;
  ts: number;
  rtxSsrc: number;
  origSeq: number;
  origPayload: Uint8Array;
}

export interface UnwrappedRtx {
  readonly origSeq: number;
  readonly ts: number;
  readonly marker: boolean;
  readonly payload: Uint8Array;
  readonly rtp: Uint8Array;
}

/**
 * Pack an RFC 4588 RTX packet:
 * `[RTP hdr w/ rtxPt, rtxSeq, ts, rtxSsrc][2B BE OSN][origPayload]`.
 */
export function packRtxPacket(opts: PackRtxOptions): Uint8Array | null {
  if (opts.origPayload.length === 0) {
    return null;
  }
  const total = MIN_RTP_HEADER + 2 + opts.origPayload.length;
  if (total > MAX_RTP_DATAGRAM) {
    return null;
  }
  const rtxPt = (opts.rtxPt ?? RTX_PAYLOAD_TYPE) & 0x7f;
  const out = new Uint8Array(total);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  out[0] = 0x80;
  out[1] = (opts.marker ? 0x80 : 0) | rtxPt;
  view.setUint16(2, opts.rtxSeq & 0xffff, false);
  view.setUint32(4, opts.ts >>> 0, false);
  view.setUint32(8, opts.rtxSsrc >>> 0, false);
  view.setUint16(MIN_RTP_HEADER, opts.origSeq & 0xffff, false);
  out.set(opts.origPayload, MIN_RTP_HEADER + 2);
  return out;
}

/**
 * Validate and unwrap an RFC 4588 RTX packet into a clean primary RTP v2 packet.
 * Requires `payload.length >= 2`. Returns `null` on malformed input.
 */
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

export type ParsedNack = ParsedRtcpNack;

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

/** Parse all RFC 4585 Generic NACK entries (PT=205, FMT=1) from a compound RTCP packet. */
export function parseNacks(compound: Uint8Array): ParsedNack[] {
  return parseRtcpCompound(compound)?.nacks ?? [];
}

/** Parse RFC 3550 RR/SR `fraction_lost` values (0..255) matching `mediaSsrc`. */
export function parseReceiverReportLoss(compound: Uint8Array, mediaSsrc: number): number[] {
  return reportOffsets(compound, mediaSsrc).map((rb) => compound[rb + 4]!);
}

/**
 * Adaptive RFC 2198 RED depth controller (0..3 redundant prior frames).
 * Starts at 0 on clean links, steps up immediately on NACK or RTCP RR fraction_lost,
 * and holds each tier independently (6 s for tier 1, 4 s for tiers 2-3).
 */
export class AdaptiveRed {
  static readonly MAX_DEPTH = 3;
  static readonly BURST_WINDOW_MS = 1_000;
  static readonly HOLD_MS = 6_000;
  static readonly BURST_HOLD_MS = 4_000;
  static readonly MED_LOSS_FRAC = 13;
  static readonly HIGH_LOSS_FRAC = 26;

  private readonly tierUntilMs = [0, 0, 0];
  private nacksInWindow = 0;
  private windowStartMs = 0;

  private expire(nowMs: number): void {
    for (let i = 0; i < this.tierUntilMs.length; i++) {
      if (this.tierUntilMs[i]! !== 0 && nowMs >= this.tierUntilMs[i]!) {
        this.tierUntilMs[i] = 0;
      }
    }
  }

  private raiseTo(target: number, nowMs: number): void {
    const clamped = Math.min(Math.max(0, target), AdaptiveRed.MAX_DEPTH);
    for (let d = 1; d <= clamped; d++) {
      const hold = d === 1 ? AdaptiveRed.HOLD_MS : AdaptiveRed.BURST_HOLD_MS;
      const until = nowMs + hold;
      if (until > this.tierUntilMs[d - 1]!) {
        this.tierUntilMs[d - 1] = until;
      }
    }
  }

  onNack(lostCount: number, nowMs: number): void {
    if (lostCount <= 0) return;
    this.expire(nowMs);
    if (this.nacksInWindow === 0 || (nowMs >= this.windowStartMs ? nowMs - this.windowStartMs : 0) > AdaptiveRed.BURST_WINDOW_MS) {
      this.windowStartMs = nowMs;
      this.nacksInWindow = 1;
    } else if (this.nacksInWindow < 255) {
      this.nacksInWindow++;
    }
    const target =
      lostCount >= 3 || this.nacksInWindow >= 4
        ? AdaptiveRed.MAX_DEPTH
        : lostCount >= 2 || this.nacksInWindow >= 2
          ? 2
          : 1;
    this.raiseTo(target, nowMs);
  }

  onReceiverReport(fractionLost: number, nowMs: number): void {
    if (fractionLost <= 0) return;
    this.expire(nowMs);
    const target =
      fractionLost >= AdaptiveRed.HIGH_LOSS_FRAC
        ? AdaptiveRed.MAX_DEPTH
        : fractionLost >= AdaptiveRed.MED_LOSS_FRAC
          ? 2
          : 1;
    this.raiseTo(target, nowMs);
  }

  /**
   * RED depth for this frame, at least `base`. When a retransmission would miss its playout
   * deadline (`rtxTooLate`), recent loss raises the depth to 2, since RED is then the only repair.
   */
  depth(nowMs: number, base = 0, rtxTooLate = false): number {
    this.expire(nowMs);
    const safeBase = Number.isFinite(base) ? Math.trunc(base) : 0;
    let d = Math.min(3, Math.max(0, safeBase));
    if (rtxTooLate && this.tierUntilMs[0]! > nowMs) {
      d = Math.max(d, 2);
    }
    for (let i = 0; i < this.tierUntilMs.length; i++) {
      if (this.tierUntilMs[i]! > nowMs) {
        d = Math.max(d, i + 1);
      }
    }
    return d;
  }

  reset(): void {
    this.tierUntilMs[0] = 0;
    this.tierUntilMs[1] = 0;
    this.tierUntilMs[2] = 0;
    this.nacksInWindow = 0;
    this.windowStartMs = 0;
  }
}

export interface RateDecision {
  readonly opusBitrateBps: number;
  readonly redDepth: number;
}

export function redCoupledBitrateBps(baseBps: number, redDepth: number): number {
  const base = Math.max(12_000, baseBps);
  const scaled =
    redDepth <= 1
      ? base
      : redDepth === 2
        ? Math.floor((base * 5) / 8)
        : Math.floor(base / 2);
  return Math.min(base, Math.max(12_000, scaled));
}

/**
 * Delay-gradient and loss-based rate controller with RED coupling, matching
 * Rust `media_rtp::bwe::BitrateController`.
 */
export class BitrateController {
  static readonly MIN_OPUS_BPS = 12_000;
  static readonly MAX_OPUS_BPS = 64_000;
  static readonly DEFAULT_OPUS_BPS = 32_000;
  static readonly MIN_WIRE_BPS = 32_000;
  static readonly OVERHEAD_BPS = 16_000;
  static readonly RTT_WINDOW_MS = 10_000;
  static readonly QUEUE_HIGH_MS = 50;
  static readonly QUEUE_LOW_MS = 25;
  static readonly CONGESTION_HOLD_MS = 3_500;
  static readonly BACKOFF_COOLDOWN_MS = 400;
  static readonly PROBE_STEP_MS = 500;
  static readonly PROBE_INC_BPS = 6_000;
  /** How long the RTT baseline settles before the spare RED frame is added. */
  static readonly SPARE_RED_SETTLE_MS = 1_000;
  /** How long depth 1 shares a reduced rate after startup/retry; also applies while spare RED is held back. */
  static readonly SPARE_RED_PROBE_MS = 4_000;
  /** How long a queue keeps the spare RED frame off; doubles on each failed retry. */
  static readonly SPARE_RED_HOLD_MS = 60_000;
  static readonly SPARE_RED_MAX_HOLD_MS = 960_000;

  private baseBitrateBps: number;
  private maxWireBps: number;
  private _wireBudgetBps: number;
  private smoothedRttMs = 0;
  private minRttMs: number | undefined;
  private minRttAtMs = 0;
  private lastRttSampleMs: number | undefined;
  private lastQDelayMs = 0;
  private lastBackoffMs: number | undefined;
  private lastProbeMs: number | undefined;
  private congestedUntilMs = 0;
  private spareRedAtMs = Infinity;
  private spareRedHoldMs = BitrateController.SPARE_RED_HOLD_MS;

  constructor(baseBitrateBps = BitrateController.DEFAULT_OPUS_BPS) {
    this.baseBitrateBps = Math.min(
      BitrateController.MAX_OPUS_BPS,
      Math.max(BitrateController.MIN_OPUS_BPS, baseBitrateBps),
    );
    this.maxWireBps = Math.max(96_000, this.baseBitrateBps * 4);
    this._wireBudgetBps = this.maxWireBps;
  }

  get wireBudgetBps(): number {
    return this._wireBudgetBps;
  }

  setBaseBitrate(bps: number): void {
    this.baseBitrateBps = Math.min(
      BitrateController.MAX_OPUS_BPS,
      Math.max(BitrateController.MIN_OPUS_BPS, bps),
    );
    this.maxWireBps = Math.max(96_000, this.baseBitrateBps * 4);
    if (this._wireBudgetBps > this.maxWireBps) {
      this._wireBudgetBps = this.maxWireBps;
    }
  }

  reset(): void {
    this._wireBudgetBps = this.maxWireBps;
    this.onPathChanged();
  }

  onPathChanged(): void {
    this.lastBackoffMs = undefined;
    this.lastProbeMs = undefined;
    this.minRttMs = undefined;
    this.minRttAtMs = 0;
    this.lastRttSampleMs = undefined;
    this.lastQDelayMs = 0;
    this.congestedUntilMs = 0;
    this.spareRedAtMs = Infinity;
    this.spareRedHoldMs = BitrateController.SPARE_RED_HOLD_MS;
  }

  private holdSpareRed(nowMs: number): void {
    let hold = BitrateController.SPARE_RED_HOLD_MS;
    if (nowMs >= this.spareRedAtMs) {
      hold = this.spareRedHoldMs;
      this.spareRedHoldMs = Math.min(hold * 2, BitrateController.SPARE_RED_MAX_HOLD_MS);
    }
    this.spareRedAtMs = Math.max(this.spareRedAtMs, nowMs + hold);
  }

  /** RED depth to send without any loss: one spare frame, unless it recently filled a queue. */
  baseRedDepth(nowMs: number): number {
    return nowMs >= this.spareRedAtMs ? 1 : 0;
  }

  onRtt(sampleMs: number, nowMs: number, fractionLost = 0): boolean {
    if (!Number.isFinite(sampleMs) || sampleMs <= 0) return false;
    if (this.minRttMs === undefined) {
      const settled = nowMs + BitrateController.SPARE_RED_SETTLE_MS;
      this.spareRedAtMs = this.spareRedAtMs === Infinity ? settled : Math.max(this.spareRedAtMs, settled);
    }
    const rttMs = this.minRttMs === undefined
      ? sampleMs
      : Math.floor((2 * this.smoothedRttMs + sampleMs + 1) / 3);
    this.smoothedRttMs = rttMs;
    this.lastRttSampleMs = nowMs;
    if (
      this.minRttMs === undefined ||
      rttMs <= this.minRttMs ||
      nowMs - this.minRttAtMs >= BitrateController.RTT_WINDOW_MS
    ) {
      this.minRttMs = rttMs;
      this.minRttAtMs = nowMs;
    }
    this.lastQDelayMs = Math.max(0, Math.min(sampleMs, rttMs) - this.minRttMs);
    if (
      this.lastQDelayMs >= BitrateController.QUEUE_HIGH_MS &&
      (this.lastBackoffMs === undefined ||
        nowMs - this.lastBackoffMs >= BitrateController.BACKOFF_COOLDOWN_MS)
    ) {
      const budget = this.lastQDelayMs >= 2 * BitrateController.QUEUE_HIGH_MS || nowMs < this.congestedUntilMs
        ? Math.min(this._wireBudgetBps, this.baseBitrateBps + BitrateController.OVERHEAD_BPS)
        : this._wireBudgetBps;
      const num = fractionLost >= 13 ? 2 : 3;
      const den = fractionLost >= 13 ? 3 : 4;
      this._wireBudgetBps = Math.max(
        BitrateController.MIN_WIRE_BPS,
        Math.floor((budget * num) / den),
      );
      this.holdSpareRed(nowMs);
      this.lastBackoffMs = nowMs;
      this.congestedUntilMs = Math.max(
        this.congestedUntilMs,
        nowMs + BitrateController.CONGESTION_HOLD_MS,
      );
      return true;
    }
    return false;
  }

  onFeedback(fractionLost: number, rttMs: number | undefined, nowMs: number): void {
    const backedOff =
      rttMs !== undefined && rttMs > 0 ? this.onRtt(rttMs, nowMs, fractionLost) : false;
    if (
      this.lastRttSampleMs === undefined ||
      nowMs - this.lastRttSampleMs > BitrateController.RTT_WINDOW_MS
    ) {
      this.lastQDelayMs = 0;
    }
    const canBackoff =
      this.lastBackoffMs === undefined ||
      nowMs - this.lastBackoffMs >= BitrateController.BACKOFF_COOLDOWN_MS;
    if (!backedOff && canBackoff && fractionLost >= 64) {
      this._wireBudgetBps = Math.max(
        BitrateController.MIN_WIRE_BPS,
        Math.floor((this._wireBudgetBps * 7) / 8),
      );
      this.lastBackoffMs = nowMs;
      this.congestedUntilMs = Math.max(this.congestedUntilMs, nowMs + 2_500);
    } else if (
      fractionLost <= 5 &&
      this.lastQDelayMs < BitrateController.QUEUE_LOW_MS &&
      nowMs >= this.congestedUntilMs &&
      (this.lastProbeMs === undefined || nowMs - this.lastProbeMs >= BitrateController.PROBE_STEP_MS)
    ) {
      this._wireBudgetBps = Math.min(
        this.maxWireBps,
        this._wireBudgetBps + BitrateController.PROBE_INC_BPS,
      );
      this.lastProbeMs = nowMs;
    }
  }

  evaluate(requestedRedDepth: number, nowMs: number): RateDecision {
    const payloadBps = Math.max(0, this._wireBudgetBps - BitrateController.OVERHEAD_BPS);
    const req = Number.isFinite(requestedRedDepth) ? Math.trunc(requestedRedDepth) : 0;
    let cap = Math.min(3, Math.max(0, req));
    if (nowMs < this.congestedUntilMs && this._wireBudgetBps <= 72_000) {
      cap = Math.min(cap, 1);
      if (this._wireBudgetBps <= 44_000) {
        cap = 0;
      }
    }
    let chosenDepth = 0;
    for (let d = cap; d >= 0; d--) {
      if (Math.floor(payloadBps / (1 + d)) >= BitrateController.MIN_OPUS_BPS) {
        chosenDepth = d;
        break;
      }
    }
    const share = Math.floor(payloadBps / (1 + chosenDepth));
    let coupled = redCoupledBitrateBps(this.baseBitrateBps, chosenDepth);
    if (chosenDepth === 1 && nowMs < this.spareRedAtMs + BitrateController.SPARE_RED_PROBE_MS) {
      coupled = Math.floor((coupled * 3) / 4);
    }
    return {
      opusBitrateBps: Math.min(this.baseBitrateBps, Math.max(BitrateController.MIN_OPUS_BPS, Math.min(share, coupled))),
      redDepth: chosenDepth,
    };
  }
}

export interface RtxHistoryEntry {
  readonly seq: number;
  readonly ts: number;
  readonly marker: boolean;
  readonly payload: Uint8Array;
  nacked?: boolean;
  lastRtxSentMs?: number;
}

/** Bounded 64-slot ring buffer storing plain primary Opus packets for RFC 4588 RTX. */
export class RtxHistory {
  static readonly SIZE = 64;
  private readonly slots: Array<RtxHistoryEntry | undefined> = new Array(RtxHistory.SIZE);

  store(seq: number, ts: number, marker: boolean, payload: Uint8Array): void {
    if (payload.length === 0 || payload.length > MAX_RTP_DATAGRAM) {
      return;
    }
    const s = seq & 0xffff;
    this.slots[s & (RtxHistory.SIZE - 1)] = {
      seq: s,
      ts: ts >>> 0,
      marker,
      payload: new Uint8Array(payload),
      nacked: false,
    };
  }

  markNacked(seq: number): boolean {
    const s = seq & 0xffff;
    const entry = this.slots[s & (RtxHistory.SIZE - 1)];
    if (!entry || entry.seq !== s || entry.nacked) {
      return false;
    }
    entry.nacked = true;
    return true;
  }

  lookup(seq: number): RtxHistoryEntry | undefined {
    const s = seq & 0xffff;
    const entry = this.slots[s & (RtxHistory.SIZE - 1)];
    if (!entry || entry.seq !== s) {
      return undefined;
    }
    return entry;
  }

  clear(): void {
    this.slots.fill(undefined);
  }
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
  private hi = 0;
  private lo = 0;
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
      this.hi = 0;
      this.lo = 1;
      return;
    }
    let diff = (s - this.maxSeq) & 0xffff;
    if (diff >= 0x8000) diff -= 0x10000;
    if (diff > 0) {
      if (diff > 3000) {
        this.reset();
        this.initialized = true;
        this.maxSeq = s;
        this.lo = 1;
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
      if (diff >= 64) {
        this.hi = 0;
        this.lo = 1;
      } else if (diff >= 32) {
        this.hi = (this.lo << (diff - 32)) >>> 0;
        this.lo = 1;
      } else {
        this.hi = ((this.hi << diff) | (this.lo >>> (32 - diff))) >>> 0;
        this.lo = ((this.lo << diff) | 1) >>> 0;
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
        this.lo = 1;
        return;
      }
      if (ago < 64) {
        if (ago >= 32) {
          this.hi = (this.hi | (1 << (ago - 32))) >>> 0;
        } else {
          this.lo = (this.lo | (1 << ago)) >>> 0;
        }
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
    const s = seq & 0xffff;
    this.pending.delete(s);
    if (!this.initialized) return;
    let diff = (s - this.maxSeq) & 0xffff;
    if (diff >= 0x8000) diff -= 0x10000;
    if (diff <= 0) {
      const ago = -diff;
      if (ago < 32) {
        this.lo = (this.lo | (1 << ago)) >>> 0;
      } else if (ago < 64) {
        this.hi = (this.hi | (1 << (ago - 32))) >>> 0;
      }
    }
  }

  reset(): void {
    this.initialized = false;
    this.maxSeq = 0;
    this.hi = 0;
    this.lo = 0;
    this.lastSentMs = -Infinity;
    this.pending.clear();
  }
}
