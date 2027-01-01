import {
  MAX_RTP_DATAGRAM,
  MIN_RTP_HEADER,
  RED_PAYLOAD_TYPE,
  RTX_PAYLOAD_TYPE,
} from "../../src/rtp.ts";
import { parseRtcpCompound, type ParsedRtcpNack } from "./rtcp.ts";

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
  maxBytes?: number;
}

/** Pack a single-redundant-block RFC 2198 RED packet for test fixtures. */
export function packRedPacket(opts: PackRedOptions): Uint8Array | null {
  if (opts.currPayload.length === 0 || opts.prevPayload.length === 0 || opts.prevPayload.length > 0x3ff) {
    return null;
  }
  const offset = (opts.ts - opts.prevTs) >>> 0;
  if (offset === 0 || offset > 0x3fff) return null;
  const maxBytes = opts.maxBytes ?? MAX_RTP_DATAGRAM;
  const total = MIN_RTP_HEADER + 5 + opts.prevPayload.length + opts.currPayload.length;
  if (total > maxBytes) return null;
  const out = new Uint8Array(total);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  out[0] = 0x80;
  out[1] = (opts.marker ? 0x80 : 0) | ((opts.redPt ?? RED_PAYLOAD_TYPE) & 0x7f);
  view.setUint16(2, opts.seq & 0xffff, false);
  view.setUint32(4, opts.ts >>> 0, false);
  view.setUint32(8, opts.ssrc >>> 0, false);
  const pt = opts.primaryPt & 0x7f;
  view.setUint32(MIN_RTP_HEADER, (0x8000_0000 | (pt << 24) | (offset << 10) | opts.prevPayload.length) >>> 0, false);
  out[MIN_RTP_HEADER + 4] = pt;
  out.set(opts.prevPayload, MIN_RTP_HEADER + 5);
  out.set(opts.currPayload, MIN_RTP_HEADER + 5 + opts.prevPayload.length);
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

/** Pack an RFC 4588 RTX packet for test fixtures. */
export function packRtxPacket(opts: PackRtxOptions): Uint8Array | null {
  if (opts.origPayload.length === 0) return null;
  const total = MIN_RTP_HEADER + 2 + opts.origPayload.length;
  if (total > MAX_RTP_DATAGRAM) return null;
  const out = new Uint8Array(total);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  out[0] = 0x80;
  out[1] = (opts.marker ? 0x80 : 0) | ((opts.rtxPt ?? RTX_PAYLOAD_TYPE) & 0x7f);
  view.setUint16(2, opts.rtxSeq & 0xffff, false);
  view.setUint32(4, opts.ts >>> 0, false);
  view.setUint32(8, opts.rtxSsrc >>> 0, false);
  view.setUint16(MIN_RTP_HEADER, opts.origSeq & 0xffff, false);
  out.set(opts.origPayload, MIN_RTP_HEADER + 2);
  return out;
}

/** Parse all RFC 4585 Generic NACK entries (PT=205, FMT=1) from a compound RTCP packet. */
export function parseNacks(compound: Uint8Array): ParsedRtcpNack[] {
  return parseRtcpCompound(compound)?.nacks ?? [];
}
