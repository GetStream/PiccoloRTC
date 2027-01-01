import { PiccoloError } from "./errors.ts";
import { FLOW_EPHEMERAL, MAX_MESSAGE_BYTES } from "./types.ts";

const MAX_UVARINT_LEN = 10;

export function encodeUvarint(value: number | bigint): Uint8Array {
  const out: number[] = [];
  let v = typeof value === "bigint" ? BigInt.asUintN(64, value) : BigInt(value >>> 0);
  while (v >= 0x80n) {
    out.push(Number((v & 0x7fn) | 0x80n));
    v >>= 7n;
  }
  out.push(Number(v));
  return Uint8Array.from(out);
}

export type UvarintRead =
  | { kind: "complete"; value: bigint; consumed: number }
  | { kind: "incomplete" }
  | { kind: "overflow" };

/** Decode unsigned LEB128 varint matching Go `binary.ReadUvarint` and Rust `decode_uvarint`. */
export function decodeUvarint(buf: Uint8Array, offset = 0): UvarintRead {
  if (!Number.isInteger(offset) || offset < 0) return { kind: "incomplete" };
  let x = 0n;
  let s = 0n;
  for (let i = 0; offset + i < buf.length; i++) {
    const b = buf[offset + i]!;
    if (i === MAX_UVARINT_LEN) return { kind: "overflow" };
    if (i === MAX_UVARINT_LEN - 1 && b > 1) return { kind: "overflow" };
    if (b < 0x80) {
      if (i > 0 && b === 0) return { kind: "overflow" };
      return { kind: "complete", value: x | (BigInt(b) << s), consumed: i + 1 };
    }
    x |= BigInt(b & 0x7f) << s;
    s += 7n;
  }
  return { kind: "incomplete" };
}

/** Frame `[uvarint len][payload]`, enforcing `1..=maxBytes`. */
export function encodeVarintFrame(payload: Uint8Array, maxBytes = MAX_MESSAGE_BYTES): Uint8Array {
  if (payload.length === 0 || payload.length > maxBytes) {
    throw new PiccoloError("protocol", `invalid frame length ${payload.length}`);
  }
  const lenBytes = encodeUvarint(payload.length);
  const out = new Uint8Array(lenBytes.length + payload.length);
  out.set(lenBytes, 0);
  out.set(payload, lenBytes.length);
  return out;
}

/** Incremental bounded LEB128 length-prefixed frame reader for reliable streams. */
export class VarintFrameReader {
  private buf = new Uint8Array(0);
  private pos = 0;
  private end = 0;
  private readonly max: number;
  private readonly maxBuf: number;

  constructor(max = MAX_MESSAGE_BYTES) {
    this.max = max;
    this.maxBuf = 2 * (max + MAX_UVARINT_LEN);
  }

  get bufferedBytes(): number {
    return this.end - this.pos;
  }

  push(chunk: Uint8Array): void {
    if (chunk.length === 0) return;
    if (this.pos === this.end) {
      this.pos = 0;
      this.end = 0;
    }
    const avail = this.end - this.pos;
    if (avail + chunk.length > this.maxBuf) {
      throw new PiccoloError("protocol", `stream buffer exceeded ${this.maxBuf} bytes`);
    }
    if (this.end + chunk.length > this.buf.length) {
      if (
        this.pos > 0 &&
        avail + chunk.length <= this.buf.length &&
        (this.pos >= avail || this.buf.length >= this.maxBuf)
      ) {
        this.buf.copyWithin(0, this.pos, this.end);
        this.pos = 0;
        this.end = avail;
      } else {
        let cap = Math.min(this.maxBuf, Math.max(4096, this.buf.length));
        const need = avail + chunk.length;
        while (cap < need) {
          cap = Math.min(this.maxBuf, cap * 2);
        }
        const next = new Uint8Array(cap);
        if (avail > 0) next.set(this.buf.subarray(this.pos, this.end), 0);
        this.buf = next;
        this.pos = 0;
        this.end = avail;
      }
    }
    this.buf.set(chunk, this.end);
    this.end += chunk.length;
  }

  nextFrame(): Uint8Array | undefined {
    const avail = this.end - this.pos;
    if (avail === 0) return undefined;
    const lenRead = decodeUvarint(this.buf.subarray(this.pos, this.end), 0);
    if (lenRead.kind === "incomplete") return undefined;
    if (lenRead.kind === "overflow") {
      throw new PiccoloError("protocol", "frame length varint overflow");
    }
    if (lenRead.value === 0n || lenRead.value > BigInt(this.max)) {
      throw new PiccoloError("protocol", `invalid frame length ${lenRead.value}`);
    }
    const frameLen = Number(lenRead.value);
    const total = lenRead.consumed + frameLen;
    if (avail < total) return undefined;
    const start = this.pos + lenRead.consumed;
    const frame = this.buf.slice(start, start + frameLen);
    this.pos += total;
    if (this.pos === this.end) {
      this.pos = 0;
      this.end = 0;
      if (this.buf.length > 65_536) this.buf = new Uint8Array(0);
    } else if (this.pos >= 65_536 && this.pos * 2 >= this.buf.length) {
      const rem = this.end - this.pos;
      this.buf.copyWithin(0, this.pos, this.end);
      this.pos = 0;
      this.end = rem;
    }
    return frame;
  }

  reset(): void {
    this.buf = new Uint8Array(0);
    this.pos = 0;
    this.end = 0;
  }
}

/** Encode canonical 1-byte `[flow_id (0x00..=0x03)][payload]`. */
export function encodeFlow(flowId: number, payload: Uint8Array): Uint8Array {
  if (!Number.isInteger(flowId) || flowId < 0 || flowId > FLOW_EPHEMERAL) {
    throw new PiccoloError("protocol", `invalid flow id ${flowId}`);
  }
  if (payload.length === 0) {
    throw new PiccoloError("protocol", "empty flow payload");
  }
  const out = new Uint8Array(1 + payload.length);
  out[0] = flowId;
  out.set(payload, 1);
  return out;
}

/** Decode canonical 1-byte `[flow_id (0x00..=0x03)][payload]`, rejecting non-canonical encodings. */
export function decodeFlow(datagram: Uint8Array): { flowId: number; payload: Uint8Array } {
  if (datagram.length < 2) {
    throw new PiccoloError("protocol", `invalid flow datagram length ${datagram.length}`);
  }
  const flowId = datagram[0]!;
  if (flowId > FLOW_EPHEMERAL) {
    throw new PiccoloError("protocol", `invalid flow id ${flowId}`);
  }
  return { flowId, payload: datagram.subarray(1) };
}
