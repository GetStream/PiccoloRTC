import { PiccoloError } from "../../src/errors.ts";
import type { CustomEvent } from "../../src/types.ts";

export const FRAME_CLIENT_EVENT = 0x14;
export const FRAME_SERVER_EVENT = 0x25;
export const FRAME_FRAGMENT = 0x30;

export const FRAGMENT_HEADER_BYTES = 6;
export const FRAGMENT_FLAG_MORE = 0x01;
export const MAX_CUSTOM_EVENT_NAME = 64;
export const MAX_TUNNEL_FRAGMENT_PAYLOAD = 4 * 1024;
export const MAX_CUSTOM_EVENT_DATA = 256 * 1024;
export const MAX_WIRE_FRAGMENTS = 65;
export const MAX_INFLIGHT_FRAGMENTS = 4;
export const MAX_INFLIGHT_FRAGMENT_BYTES = 512 * 1024;
export const MAX_UNRELIABLE_CUSTOM_EVENT_DATA = 1100;

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: true });

export function writeUvarintInto(value: number | bigint, dst: number[]): void {
  let v = typeof value === "bigint" ? BigInt.asUintN(64, value) : BigInt(value >>> 0);
  while (v >= 0x80n) {
    dst.push(Number((v & 0x7fn) | 0x80n));
    v >>= 7n;
  }
  dst.push(Number(v));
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
