import { PiccoloError } from "../../src/errors.ts";
import {
  MAX_STATS_TRACKS,
  STATS_FLAG_FINAL,
  STATS_VERSION,
  type AudioHealthStats,
  type StatsReport,
  type TrackRxStats,
} from "../../src/types.ts";

export const MAX_STATS_FRAME = 600;
export const STATS_FLAG_HAS_EXT = 0x02;
export const STATS_EXT_AUDIO_HEALTH = 1;

/** RFC 9000 §16 QUIC variable-length integer encoding. */
export function putQuicVarint(value: number | bigint, dst: number[]): void {
  const v = typeof value === "bigint" ? value : BigInt(value);
  if (v < 0n || v > 4_611_686_018_427_387_903n) {
    throw new PiccoloError("invalid_argument", `QUIC varint out of range: ${v}`);
  }
  if (v <= 63n) {
    dst.push(Number(v));
  } else if (v <= 16_383n) {
    const x = Number(v) | 0x4000;
    dst.push((x >>> 8) & 0xff, x & 0xff);
  } else if (v <= 1_073_741_823n) {
    const x = Number(v) | 0x8000_0000;
    dst.push((x >>> 24) & 0xff, (x >>> 16) & 0xff, (x >>> 8) & 0xff, x & 0xff);
  } else {
    const x = v | 0xc000_0000_0000_0000n;
    for (let shift = 56n; shift >= 0n; shift -= 8n) {
      dst.push(Number((x >> shift) & 0xffn));
    }
  }
}

/** RFC 9000 §16 QUIC variable-length integer decoding. */
export function getQuicVarint(buf: Uint8Array, offset = 0): { value: bigint; consumed: number } {
  if (!Number.isInteger(offset) || offset < 0 || offset >= buf.length) {
    throw new PiccoloError("protocol", "truncated QUIC varint");
  }
  const first = buf[offset]!;
  const len = 1 << (first >>> 6);
  if (offset + len > buf.length) {
    throw new PiccoloError("protocol", "truncated QUIC varint");
  }
  let v = BigInt(first & 0x3f);
  for (let i = 1; i < len; i++) {
    v = (v << 8n) | BigInt(buf[offset + i]!);
  }
  return { value: v, consumed: len };
}

export function quicVarintLen(value: number | bigint): number {
  const v = typeof value === "bigint" ? value : BigInt(value);
  if (v <= 63n) return 1;
  if (v <= 16_383n) return 2;
  if (v <= 1_073_741_823n) return 4;
  return 8;
}

/** Encode a `QST1` audio-only stats frame matching Rust `media-protocol` and Go `quicmedia`. */
export function encodeStatsReport(report: StatsReport): Uint8Array {
  if (!Number.isSafeInteger(report.seq) || report.seq <= 0) {
    throw new PiccoloError("invalid_argument", "QST1 seq must be a safe integer > 0");
  }
  if (report.tracks.length > MAX_STATS_TRACKS) {
    throw new PiccoloError("invalid_argument", `QST1 track count exceeds ${MAX_STATS_TRACKS}`);
  }
  const seen = new Set<number>();
  for (const t of report.tracks) {
    if (seen.has(t.trackId)) {
      throw new PiccoloError("invalid_argument", `duplicate QST1 trackId ${t.trackId}`);
    }
    seen.add(t.trackId);
  }

  const health = report.health;
  const hasHealth = health !== undefined && (health.maxGlitchMs > 0 || health.uplinkDrops > 0);
  let flags = report.isFinal ? STATS_FLAG_FINAL : 0;
  if (hasHealth) flags |= STATS_FLAG_HAS_EXT;

  const out: number[] = [(STATS_VERSION << 4) | flags];
  putQuicVarint(report.seq, out);
  out.push(report.tracks.length);

  for (const t of report.tracks) {
    const concealed = Math.min(t.concealedMs >>> 0, t.playedMs >>> 0);
    for (const v of [
      t.trackId >>> 0,
      t.sourceEpoch >>> 0,
      t.playedMs >>> 0,
      concealed,
      t.underruns >>> 0,
      t.bufferMs >>> 0,
      t.packetsLost >>> 0,
      t.packetsRecovered >>> 0,
    ]) {
      putQuicVarint(v, out);
    }
  }

  if (hasHealth) {
    const mg = health.maxGlitchMs >>> 0;
    const ud = health.uplinkDrops >>> 0;
    const extLen = quicVarintLen(mg) + quicVarintLen(ud);
    putQuicVarint(STATS_EXT_AUDIO_HEALTH, out);
    putQuicVarint(extLen, out);
    putQuicVarint(mg, out);
    putQuicVarint(ud, out);
  }

  if (out.length > MAX_STATS_FRAME) {
    throw new PiccoloError("protocol", `QST1 frame too large: ${out.length} bytes`);
  }
  return Uint8Array.from(out);
}

/** Decode and strictly validate a `QST1` frame, skipping unknown extension TLVs. */
export function decodeStatsReport(raw: Uint8Array): StatsReport {
  if (raw.length < 3 || raw.length > MAX_STATS_FRAME) {
    throw new PiccoloError("protocol", `invalid QST1 frame length ${raw.length}`);
  }
  const verFlags = raw[0]!;
  if ((verFlags >>> 4) !== STATS_VERSION) {
    throw new PiccoloError("protocol", `unsupported QST1 version ${verFlags >>> 4}`);
  }
  const flags = verFlags & 0x0f;
  const knownFlags = STATS_FLAG_FINAL | STATS_FLAG_HAS_EXT;
  if ((flags & ~knownFlags) !== 0) {
    throw new PiccoloError("protocol", `unknown QST1 flags 0x${flags.toString(16)}`);
  }
  const isFinal = (flags & STATS_FLAG_FINAL) !== 0;
  const hasExt = (flags & STATS_FLAG_HAS_EXT) !== 0;

  let off = 1;
  const seqRead = getQuicVarint(raw, off);
  off += seqRead.consumed;
  if (seqRead.value === 0n || seqRead.value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new PiccoloError("protocol", "QST1 seq out of safe integer range");
  }
  if (off >= raw.length) {
    throw new PiccoloError("protocol", "truncated QST1 track count");
  }
  const count = raw[off++]!;
  if (count > MAX_STATS_TRACKS) {
    throw new PiccoloError("protocol", `QST1 track count ${count} exceeds ${MAX_STATS_TRACKS}`);
  }

  const readU32 = (): number => {
    const r = getQuicVarint(raw, off);
    off += r.consumed;
    if (r.value > 0xffff_ffffn) {
      throw new PiccoloError("protocol", "QST1 field overflows uint32");
    }
    return Number(r.value);
  };

  const tracks: TrackRxStats[] = [];
  const seen = new Set<number>();
  for (let i = 0; i < count; i++) {
    const trackId = readU32();
    if (seen.has(trackId)) {
      throw new PiccoloError("protocol", `duplicate QST1 trackId ${trackId}`);
    }
    seen.add(trackId);
    const sourceEpoch = readU32();
    const playedMs = readU32();
    const concealedMs = readU32();
    const underruns = readU32();
    const bufferMs = readU32();
    const packetsLost = readU32();
    const packetsRecovered = readU32();
    if (concealedMs > playedMs) {
      throw new PiccoloError("protocol", "QST1 concealedMs exceeds playedMs");
    }
    tracks.push({
      trackId,
      sourceEpoch,
      playedMs,
      concealedMs,
      underruns,
      bufferMs,
      packetsLost,
      packetsRecovered,
    });
  }

  let health: AudioHealthStats | undefined;
  if (hasExt) {
    if (off >= raw.length) {
      throw new PiccoloError("protocol", "QST1 HAS_EXT set with no extension TLVs");
    }
    while (off < raw.length) {
      const typeR = getQuicVarint(raw, off);
      off += typeR.consumed;
      const lenR = getQuicVarint(raw, off);
      off += lenR.consumed;
      const extLen = Number(lenR.value);
      if (lenR.value > BigInt(raw.length - off)) {
        throw new PiccoloError("protocol", "truncated QST1 extension TLV");
      }
      const end = off + extLen;
      if (typeR.value === BigInt(STATS_EXT_AUDIO_HEALTH)) {
        const mgR = getQuicVarint(raw, off);
        off += mgR.consumed;
        const udR = getQuicVarint(raw, off);
        off += udR.consumed;
        if (off !== end || mgR.value > 0xffff_ffffn || udR.value > 0xffff_ffffn) {
          throw new PiccoloError("protocol", "invalid QST1 AudioHealth TLV");
        }
        health = { maxGlitchMs: Number(mgR.value), uplinkDrops: Number(udR.value) };
      } else {
        off = end;
      }
    }
  } else if (off !== raw.length) {
    throw new PiccoloError("protocol", "unexpected trailing bytes in QST1 frame");
  }

  const report: StatsReport = {
    seq: Number(seqRead.value),
    tracks,
    ...(isFinal ? { isFinal: true } : {}),
    ...(health !== undefined ? { health } : {}),
  };
  return report;
}
