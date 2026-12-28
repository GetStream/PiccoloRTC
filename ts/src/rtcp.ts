export interface ParsedRtcpNack {
  readonly mediaSsrc: number;
  readonly seq: number;
}

export interface ParsedRtcpCompound {
  readonly reports: number[];
  readonly reportSenders: number[];
  readonly nacks: ParsedRtcpNack[];
}

/**
 * Validate an entire RFC 3550 / RFC 4585 compound RTCP packet before returning
 * any matching report block offsets or Generic NACK entries.
 */
export function parseRtcpCompound(
  compound: Uint8Array,
  mediaSsrc?: number,
): ParsedRtcpCompound | null {
  if (compound.length < 4 || (compound.length & 3) !== 0) return null;
  const reports: number[] = [];
  const reportSenders: number[] = [];
  const nacks: ParsedRtcpNack[] = [];
  const target = mediaSsrc !== undefined ? mediaSsrc >>> 0 : undefined;
  const view = new DataView(compound.buffer, compound.byteOffset, compound.byteLength);
  let off = 0;
  let first = true;
  while (off + 4 <= compound.length) {
    const b0 = compound[off]!;
    if (b0 >>> 6 !== 2) return null;
    const hasPadding = (b0 & 0x20) !== 0;
    const rc = b0 & 0x1f;
    const pt = compound[off + 1]!;
    if (first) {
      if (pt !== 200 && pt !== 201 && pt !== 205) return null;
      first = false;
    }
    const lenBytes = (view.getUint16(off + 2, false) + 1) * 4;
    if (off + lenBytes > compound.length) return null;
    let payloadEnd = lenBytes;
    if (hasPadding) {
      // RFC 3550 section 6.4.1: padding is only allowed on the final sub-packet and must be 32-bit aligned.
      if (off + lenBytes !== compound.length || lenBytes <= 4) return null;
      const pad = compound[off + lenBytes - 1]!;
      if (pad < 1 || pad > lenBytes - 4 || (pad & 3) !== 0) return null;
      payloadEnd = lenBytes - pad;
    }
    if (pt === 200 || pt === 201) {
      const expected = (pt === 200 ? 28 : 8) + rc * 24;
      if (payloadEnd !== expected) return null;
      if (target !== undefined) {
        const senderSsrc = view.getUint32(off + 4, false);
        const rbStart = off + (pt === 200 ? 28 : 8);
        for (let i = 0; i < rc; i++) {
          const rb = rbStart + i * 24;
          if (view.getUint32(rb, false) === target) {
            reports.push(rb);
            reportSenders.push(senderSsrc);
          }
        }
      }
    } else if (pt === 202) {
      let cur = off + 4;
      const end = off + payloadEnd;
      for (let i = 0; i < rc; i++) {
        if (cur + 4 > end) return null;
        cur += 4;
        let foundEnd = false;
        while (cur < end) {
          const itemType = compound[cur]!;
          if (itemType === 0) {
            cur++;
            while (((cur - off) & 3) !== 0) {
              if (cur >= end || compound[cur] !== 0) return null;
              cur++;
            }
            foundEnd = true;
            break;
          }
          if (cur + 2 > end) return null;
          const itemLen = compound[cur + 1]!;
          if (cur + 2 + itemLen > end) return null;
          cur += 2 + itemLen;
        }
        if (!foundEnd) return null;
      }
      if (cur !== end) return null;
    } else if (pt === 203) {
      const ssrcEnd = 4 + rc * 4;
      if (payloadEnd < ssrcEnd) return null;
      if (payloadEnd > ssrcEnd) {
        const reasonLen = compound[off + ssrcEnd]!;
        const reasonTotal = ssrcEnd + 1 + reasonLen;
        if (reasonTotal > payloadEnd) return null;
        const paddedEnd = (reasonTotal + 3) & ~3;
        if (paddedEnd !== payloadEnd) return null;
      }
    } else if (pt === 205) {
      if (payloadEnd < 12) return null;
      if (rc === 1) {
        if (payloadEnd < 16) return null;
        const nackSsrc = view.getUint32(off + 8, false);
        for (let fci = off + 12; fci + 4 <= off + payloadEnd; fci += 4) {
          const pid = view.getUint16(fci, false);
          const blp = view.getUint16(fci + 2, false);
          nacks.push({ mediaSsrc: nackSsrc, seq: pid });
          for (let bit = 0; bit < 16; bit++) {
            if ((blp & (1 << bit)) !== 0) {
              nacks.push({ mediaSsrc: nackSsrc, seq: (pid + bit + 1) & 0xffff });
            }
          }
        }
      }
    }
    off += lenBytes;
  }
  return off === compound.length && !first ? { reports, reportSenders, nacks } : null;
}

/** Return matching report block offsets only after validating the whole compound. */
export function reportOffsets(compound: Uint8Array, mediaSsrc: number): number[] {
  return parseRtcpCompound(compound, mediaSsrc)?.reports ?? [];
}

function compactNtp(ms: number): number {
  return Math.floor(ms * 65536 / 1000) >>> 0;
}

export function reportRtt(view: DataView, rb: number, nowMs: number): number | undefined {
  const last = view.getUint32(rb + 16);
  if (!last) return undefined;
  const ticks = (compactNtp(nowMs) - last - view.getUint32(rb + 20)) >>> 0;
  const ms = Math.floor(ticks * 1000 / 65536);
  return ms > 0 && ms <= 10_000 ? ms : undefined;
}
