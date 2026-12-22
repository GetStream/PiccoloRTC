import { PiccoloError } from "./errors.ts";
import type { RtpPacket } from "./types.ts";

export const MIN_RTP_HEADER = 12;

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

  get nextSequence(): number {
    return this.seq;
  }

  get nextTimestamp(): number {
    return this.ts;
  }
}
