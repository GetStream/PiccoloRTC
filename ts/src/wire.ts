import { PiccoloError } from "./errors.ts";
import {
  FLOW_EPHEMERAL,
  FRAGMENT_FLAG_MORE,
  FRAGMENT_HEADER_BYTES,
  FRAME_FRAGMENT,
  MAX_CUSTOM_EVENT_DATA,
  MAX_CUSTOM_EVENT_NAME,
  MAX_INFLIGHT_FRAGMENT_BYTES,
  MAX_INFLIGHT_FRAGMENTS,
  MAX_MESSAGE_BYTES,
  MAX_TUNNEL_FRAGMENT_PAYLOAD,
  MAX_UNRELIABLE_CUSTOM_EVENT_DATA,
  MAX_WIRE_FRAGMENTS,
  type CustomEvent,
} from "./types.ts";

export const MAX_UVARINT_LEN = 10;
export const MAX_READER_BUF = 2 * (MAX_MESSAGE_BYTES + MAX_UVARINT_LEN);

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: true });

export function encodeUvarint(value: number | bigint): Uint8Array {
  const out: number[] = [];
  writeUvarintInto(value, out);
  return Uint8Array.from(out);
}

export function writeUvarintInto(value: number | bigint, dst: number[]): void {
  let v = typeof value === "bigint" ? BigInt.asUintN(64, value) : BigInt(value >>> 0);
  while (v >= 0x80n) {
    dst.push(Number((v & 0x7fn) | 0x80n));
    v >>= 7n;
  }
  dst.push(Number(v));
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

/** Validate `CustomEvent` bounds (non-empty UTF-8 name, 1..64 B, no NUL, bounded payload). */
export function validateCustomEvent(name: string, data: Uint8Array, reliable: boolean): boolean {
  const nameBytes = textEncoder.encode(name);
  const max = reliable ? MAX_CUSTOM_EVENT_DATA : MAX_UNRELIABLE_CUSTOM_EVENT_DATA;
  if (nameBytes.length === 0 || nameBytes.length > MAX_CUSTOM_EVENT_NAME) return false;
  if (nameBytes.includes(0)) return false;
  return data.length <= max;
}

/** Encode `[u8 name_len][utf8 name][data]`. */
export function encodeCustomEventPayload(
  name: string,
  data: Uint8Array,
  reliable: boolean,
): Uint8Array {
  const nameBytes = textEncoder.encode(name);
  const max = reliable ? MAX_CUSTOM_EVENT_DATA : MAX_UNRELIABLE_CUSTOM_EVENT_DATA;
  if (
    nameBytes.length === 0 ||
    nameBytes.length > MAX_CUSTOM_EVENT_NAME ||
    nameBytes.includes(0) ||
    data.length > max
  ) {
    throw new PiccoloError("invalid_argument", "invalid custom event name or payload size");
  }
  const out = new Uint8Array(1 + nameBytes.length + data.length);
  out[0] = nameBytes.length;
  out.set(nameBytes, 1);
  out.set(data, 1 + nameBytes.length);
  return out;
}

/** Encode `[frameType][u8 name_len][utf8 name][data]`. */
export function encodeCustomEventFrame(
  frameType: number,
  name: string,
  data: Uint8Array,
): Uint8Array {
  const payload = encodeCustomEventPayload(name, data, true);
  const out = new Uint8Array(1 + payload.length);
  out[0] = frameType;
  out.set(payload, 1);
  return out;
}

/** Decode `[u8 name_len][utf8 name][data]` strictly. */
export function decodeCustomEvent(payload: Uint8Array, reliable: boolean): CustomEvent {
  if (payload.length === 0) {
    throw new PiccoloError("protocol", "empty custom event payload");
  }
  const nameLen = payload[0]!;
  if (nameLen === 0 || nameLen > MAX_CUSTOM_EVENT_NAME) {
    throw new PiccoloError("protocol", `invalid custom event name length ${nameLen}`);
  }
  if (payload.length < 1 + nameLen) {
    throw new PiccoloError("protocol", "truncated custom event name");
  }
  const nameBytes = payload.subarray(1, 1 + nameLen);
  if (nameBytes.includes(0)) {
    throw new PiccoloError("protocol", "custom event name contains NUL");
  }
  let name: string;
  try {
    name = textDecoder.decode(nameBytes);
  } catch {
    throw new PiccoloError("protocol", "custom event name is invalid UTF-8");
  }
  const data = payload.slice(1 + nameLen);
  const max = reliable ? MAX_CUSTOM_EVENT_DATA : MAX_UNRELIABLE_CUSTOM_EVENT_DATA;
  if (data.length > max) {
    throw new PiccoloError("protocol", `custom event data exceeds ${max} bytes`);
  }
  return { name, data };
}

/** Split raw `[frameType][payload]` into `0x30` `FrameFragment` wire frames (max 4 KiB slices). */
export function splitWireFragments(
  raw: Uint8Array,
  nextMsgId: () => number,
  chunkSize = MAX_TUNNEL_FRAGMENT_PAYLOAD,
): Uint8Array[] {
  if (raw.length === 0 || raw[0] === FRAME_FRAGMENT) {
    throw new PiccoloError("invalid_argument", "invalid frame for fragmentation");
  }
  const cap = chunkSize > 0 && chunkSize <= MAX_TUNNEL_FRAGMENT_PAYLOAD
    ? chunkSize
    : MAX_TUNNEL_FRAGMENT_PAYLOAD;
  const count = Math.ceil(raw.length / cap);
  if (count > MAX_WIRE_FRAGMENTS) {
    throw new PiccoloError("invalid_argument", `message requires ${count} fragments (max ${MAX_WIRE_FRAGMENTS})`);
  }
  const msgId = nextMsgId() >>> 0;
  if (msgId === 0) {
    throw new PiccoloError("invalid_argument", "fragment msgId must be non-zero");
  }
  const out: Uint8Array[] = [];
  for (let i = 0; i < count; i++) {
    const start = i * cap;
    const end = Math.min(raw.length, start + cap);
    const slice = raw.subarray(start, end);
    const frame = new Uint8Array(1 + FRAGMENT_HEADER_BYTES + slice.length);
    const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
    frame[0] = FRAME_FRAGMENT;
    view.setUint32(1, msgId, false);
    frame[5] = i;
    frame[6] = i < count - 1 ? FRAGMENT_FLAG_MORE : 0;
    frame.set(slice, 1 + FRAGMENT_HEADER_BYTES);
    out.push(frame);
  }
  return out;
}

interface FragmentEntry {
  nextIdx: number;
  bytes: number;
  chunks: Uint8Array[];
}

/** Bounded per-link `0x30` fragment reassembler (max 4 in-flight, 512 KiB total, non-nesting). */
export class WireFragmentAssembler {
  private readonly maxMessageBytes: number;
  private readonly allowedType: number;
  private readonly entries = new Map<number, FragmentEntry>();
  private totalBytes = 0;

  constructor(maxMessageBytes: number, allowedType = 0) {
    this.maxMessageBytes = maxMessageBytes;
    this.allowedType = allowedType;
  }

  /** Push one `0x30` payload (excluding leading `0x30` byte). Returns assembled frame when complete. */
  push(payload: Uint8Array): Uint8Array | undefined {
    if (payload.length <= FRAGMENT_HEADER_BYTES) {
      throw new PiccoloError("protocol", "truncated wire fragment");
    }
    const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
    const msgId = view.getUint32(0, false);
    const chunkIdx = payload[4]!;
    const flags = payload[5]!;
    const slice = payload.subarray(FRAGMENT_HEADER_BYTES);
    if (
      msgId === 0 ||
      (flags & ~FRAGMENT_FLAG_MORE) !== 0 ||
      slice.length > MAX_TUNNEL_FRAGMENT_PAYLOAD ||
      chunkIdx >= MAX_WIRE_FRAGMENTS
    ) {
      throw new PiccoloError("protocol", "invalid wire fragment header");
    }
    const more = (flags & FRAGMENT_FLAG_MORE) !== 0;

    let entry = this.entries.get(msgId);
    if (!entry) {
      if (chunkIdx !== 0) {
        throw new PiccoloError("protocol", `out-of-order initial fragment index ${chunkIdx}`);
      }
      const firstType = slice[0]!;
      if (firstType === FRAME_FRAGMENT || (this.allowedType !== 0 && firstType !== this.allowedType)) {
        throw new PiccoloError("protocol", `disallowed fragmented frame type 0x${firstType.toString(16)}`);
      }
      if (this.entries.size >= MAX_INFLIGHT_FRAGMENTS) {
        throw new PiccoloError("protocol", "too many concurrent wire fragment sequences");
      }
      entry = { nextIdx: 0, bytes: 0, chunks: [] };
      this.entries.set(msgId, entry);
    }
    if (chunkIdx !== entry.nextIdx) {
      this.drop(msgId);
      throw new PiccoloError("protocol", `expected fragment index ${entry.nextIdx}, got ${chunkIdx}`);
    }
    if (entry.bytes + slice.length > this.maxMessageBytes) {
      this.drop(msgId);
      throw new PiccoloError("protocol", "reassembled fragment exceeds message limit");
    }
    if (this.totalBytes + slice.length > MAX_INFLIGHT_FRAGMENT_BYTES) {
      this.drop(msgId);
      throw new PiccoloError("protocol", "wire fragment memory budget exceeded");
    }
    const copy = slice.slice();
    entry.chunks.push(copy);
    entry.bytes += copy.length;
    entry.nextIdx++;
    this.totalBytes += copy.length;

    if (more) return undefined;
    this.entries.delete(msgId);
    this.totalBytes -= entry.bytes;
    const full = new Uint8Array(entry.bytes);
    let off = 0;
    for (const c of entry.chunks) {
      full.set(c, off);
      off += c.length;
    }
    return full;
  }

  private drop(msgId: number): void {
    const entry = this.entries.get(msgId);
    if (entry) {
      this.totalBytes -= entry.bytes;
      this.entries.delete(msgId);
    }
  }

  reset(): void {
    this.entries.clear();
    this.totalBytes = 0;
  }
}
