import { PiccoloError } from "../../src/errors.ts";
import {
  MAX_MESSAGE_BYTES,
  type AudioBitrate,
  type CallGrants,
  type ClientDetails,
  type CloseCode,
  type CodecId,
  type Encoding,
  type InboundTrack,
  type InboundTracks,
  type Layer,
  type ParticipantMetadata,
  type PublishLayer,
  type PublishOption,
  type RemoteMute,
  type SessionUpdate,
  type Track,
  type TrackSubscription,
  type TrackType,
} from "../../src/types.ts";
import { decodeUvarint } from "../../src/wire.ts";
import { writeUvarintInto } from "./wire.ts";

export const FRAME_ATTACH = 0x10;
export const FRAME_PUBLISH = 0x11;
export const FRAME_SUBSCRIBE = 0x12;
export const FRAME_CLIENT_CLOSE = 0x13;
export const FRAME_ATTACHED = 0x20;
export const FRAME_CALL_STATE = 0x21;
export const FRAME_SESSION_UPDATE = 0x22;
export const FRAME_MIGRATE = 0x23;
export const FRAME_SERVER_CLOSE = 0x24;

export const MAX_PROTO_DEPTH = 16;
export const MAX_TRACKS_PER_LIST = 16;
export const MAX_ENCODINGS_PER_TRACK = 8;
export const MAX_LAYERS_PER_TRACK = 4;
export const MAX_SUBSCRIPTIONS = 256;
export const MAX_PARTICIPANTS_PER_FRAME = 1024;
export const MAX_INBOUND_TRACKS_PER_FRAME = 1024;
export const MAX_REMOTE_MUTES_PER_FRAME = 64;
export const MAX_PUBLISH_OPTIONS_PER_FRAME = 64;
export const MAX_CODECS_PER_FRAME = 32;
export const MAX_ROLES_PER_FRAME = 32;
export const MAX_ACTIVE_RIDS_PER_FRAME = 16;
export const MAX_U32_LIST_PER_FRAME = 2048;
export const MAX_DECODED_BYTES_PER_FRAME = 2 * 1024 * 1024;

export const GoAwayReason = {
  Unspecified: 0,
  ShuttingDown: 1,
  Rebalance: 2,
} as const;
export type GoAwayReason = (typeof GoAwayReason)[keyof typeof GoAwayReason] | (number & {});

export interface Join {
  token: Uint8Array;
  callCid: string;
  unifiedSessionId?: string;
  clientDetails?: ClientDetails;
}

export interface Resume {
  token: Uint8Array;
  epoch: number;
  stateVersion: number;
}

export interface Attach {
  join?: Join;
  resume?: Resume;
  generation: number;
  includeMetadata?: boolean;
  e2ee?: boolean;
  codecs?: CodecId[];
  activeTracks?: Track[];
  subscribe?: TrackSubscription[];
}

export interface Attached {
  sessionId: string;
  resumeToken: Uint8Array;
  resumeTtlSeconds: number;
  selfParticipantId: number;
  epoch: number;
  startedAtUnix: number;
  e2eeEnabled: boolean;
  sessionUpdate?: SessionUpdate;
}

export interface ParticipantCount {
  total: number;
  anonymous: number;
}

export interface Participant {
  participantId: number;
  backstage: boolean;
  userId: string;
  sessionId: string;
  tracks?: Track[];
  metadata?: ParticipantMetadata;
}

export interface CallState {
  epoch: number;
  version: number;
  isSnapshot: boolean;
  chunkIndex: number;
  moreChunks: boolean;
  truncated: boolean;
  participantCount?: ParticipantCount;
  pins?: number[];
  removedParticipantIds: number[];
  participants: Participant[];
}

export interface Migrate {
  url: string;
  resumeToken: Uint8Array;
  deadlineMs: number;
  reason: GoAwayReason;
}

export interface Close {
  code: CloseCode;
}

export type SfuRequest =
  | { type: "attach"; attach: Attach }
  | { type: "publish"; tracks: Track[] }
  | { type: "subscribe"; subscriptions: TrackSubscription[] }
  | { type: "close"; code: CloseCode };

export type SfuEvent =
  | { type: "attached"; attached: Attached }
  | { type: "call_state"; callState: CallState }
  | { type: "session_update"; sessionUpdate: SessionUpdate }
  | { type: "migrate"; migrate: Migrate }
  | { type: "close"; code: CloseCode };

const WT_VARINT = 0;
const WT_64BIT = 1;
const WT_BYTES = 2;
const WT_32BIT = 5;
const MAX_FIELD_NUMBER = (1 << 29) - 1;

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: true });

// -----------------------------------------------------------------------------
// Single-pass length-backpatched writer
// -----------------------------------------------------------------------------

class Writer {
  readonly buf: number[] = [];

  private putTag(field: number, wt: number): void {
    writeUvarintInto((field << 3) | wt, this.buf);
  }

  u32(field: number, value: number | undefined): void {
    if (!value) return;
    this.putTag(field, WT_VARINT);
    writeUvarintInto(value >>> 0, this.buf);
  }

  enumVal(field: number, value: number | undefined): void {
    if (!value) return;
    this.putTag(field, WT_VARINT);
    writeUvarintInto(BigInt.asUintN(64, BigInt(value | 0)), this.buf);
  }

  fixed32(field: number, value: number | undefined): void {
    if (!value) return;
    const v = value >>> 0;
    this.putTag(field, WT_32BIT);
    this.buf.push(v & 0xff, (v >>> 8) & 0xff, (v >>> 16) & 0xff, (v >>> 24) & 0xff);
  }

  bool(field: number, value: boolean | undefined): void {
    if (!value) return;
    this.putTag(field, WT_VARINT);
    this.buf.push(1);
  }

  bytes(field: number, value: Uint8Array | undefined, always = false): void {
    if (!value || (!always && value.length === 0)) return;
    this.putTag(field, WT_BYTES);
    writeUvarintInto(value.length, this.buf);
    for (let i = 0; i < value.length; i++) this.buf.push(value[i]!);
  }

  str(field: number, value: string | undefined, always = false): void {
    if (!value && !always) return;
    this.bytes(field, textEncoder.encode(value ?? ""), always);
  }

  packedU32(field: number, values: readonly number[]): void {
    if (values.length === 0) return;
    const mark = this.beginMsg(field);
    for (const v of values) writeUvarintInto(v >>> 0, this.buf);
    this.endMsg(mark);
  }

  packedEnum(field: number, values: readonly number[]): void {
    if (values.length === 0) return;
    const mark = this.beginMsg(field);
    for (const v of values) writeUvarintInto(BigInt.asUintN(64, BigInt(v | 0)), this.buf);
    this.endMsg(mark);
  }

  msg(field: number, fn: () => void): void {
    const mark = this.beginMsg(field);
    fn();
    this.endMsg(mark);
  }

  private beginMsg(field: number): number {
    this.putTag(field, WT_BYTES);
    const lenPos = this.buf.length;
    this.buf.push(0); // 1-byte placeholder; shifted only if varint > 127.
    return lenPos;
  }

  private endMsg(lenPos: number): void {
    const len = this.buf.length - (lenPos + 1);
    if (len < 0x80) {
      this.buf[lenPos] = len;
      return;
    }
    const lenBytes: number[] = [];
    writeUvarintInto(len, lenBytes);
    this.buf.splice(lenPos, 1, ...lenBytes);
  }

  finish(): Uint8Array {
    return Uint8Array.from(this.buf);
  }
}

// -----------------------------------------------------------------------------
// Bounded reader
// -----------------------------------------------------------------------------

interface Budget {
  used: number;
}

function charge(budget: Budget, n: number): void {
  budget.used += n;
  if (budget.used > MAX_DECODED_BYTES_PER_FRAME) {
    throw new PiccoloError("protocol", "decoded frame memory limit exceeded");
  }
}

function checkCap(len: number, max: number, label: string): void {
  if (len >= max) {
    throw new PiccoloError("protocol", `${label} count exceeds ${max}`);
  }
}

function checkDepth(depth: number): number {
  if (depth >= MAX_PROTO_DEPTH) {
    throw new PiccoloError("protocol", "proto nesting depth exceeded");
  }
  return depth + 1;
}

class Reader {
  private readonly buf: Uint8Array;
  private pos = 0;

  constructor(buf: Uint8Array) {
    this.buf = buf;
  }

  get empty(): boolean {
    return this.pos >= this.buf.length;
  }

  readVarint(): bigint {
    const r = decodeUvarint(this.buf, this.pos);
    if (r.kind !== "complete") {
      throw new PiccoloError("protocol", "invalid proto varint");
    }
    this.pos += r.consumed;
    return r.value;
  }

  readTag(): { field: number; wt: number } {
    const v = this.readVarint();
    if (v === 0n) throw new PiccoloError("protocol", "invalid proto tag 0");
    const field = v >> 3n;
    if (field === 0n || field > BigInt(MAX_FIELD_NUMBER)) {
      throw new PiccoloError("protocol", "invalid proto field number");
    }
    return { field: Number(field), wt: Number(v & 7n) };
  }

  private checkU32(v: bigint, allowSignedEnum = false): number {
    if (v <= 0xffff_ffffn) return Number(v);
    if (allowSignedEnum && v >= 0xffff_ffff_8000_0000n) return Number(v & 0xffff_ffffn);
    throw new PiccoloError("protocol", "proto uint32 overflow");
  }

  u32(wt: number): number {
    if (wt !== WT_VARINT) throw new PiccoloError("protocol", `expected varint, got wire type ${wt}`);
    return this.checkU32(this.readVarint(), false);
  }

  enumVal(wt: number): number {
    if (wt !== WT_VARINT) throw new PiccoloError("protocol", `expected varint, got wire type ${wt}`);
    return this.checkU32(this.readVarint(), true);
  }

  bool(wt: number): boolean {
    return this.u32(wt) !== 0;
  }

  fixed32(wt: number): number {
    if (wt !== WT_32BIT) throw new PiccoloError("protocol", `expected fixed32, got wire type ${wt}`);
    if (this.pos + 4 > this.buf.length) throw new PiccoloError("protocol", "truncated fixed32");
    const v = new DataView(this.buf.buffer, this.buf.byteOffset + this.pos, 4).getUint32(0, true);
    this.pos += 4;
    return v;
  }

  bytes(wt: number): Uint8Array {
    if (wt !== WT_BYTES) throw new PiccoloError("protocol", `expected bytes, got wire type ${wt}`);
    const lenBig = this.readVarint();
    const rem = this.buf.length - this.pos;
    if (lenBig > BigInt(rem)) {
      throw new PiccoloError("protocol", "length-delimited field exceeds buffer");
    }
    const len = Number(lenBig);
    const out = this.buf.subarray(this.pos, this.pos + len);
    this.pos += len;
    return out;
  }

  str(wt: number, budget: Budget): string {
    const b = this.bytes(wt);
    charge(budget, b.length);
    try {
      return textDecoder.decode(b);
    } catch {
      throw new PiccoloError("protocol", "invalid UTF-8 in proto string");
    }
  }

  bytesCopy(wt: number, budget: Budget): Uint8Array {
    const b = this.bytes(wt);
    charge(budget, b.length);
    return b.slice();
  }

  u32List(wt: number, dst: number[], max: number, budget: Budget, allowSignedEnum = false): void {
    if (wt === WT_VARINT) {
      checkCap(dst.length, max, "u32 list");
      charge(budget, 4);
      dst.push(this.checkU32(this.readVarint(), allowSignedEnum));
      return;
    }
    const packed = new Reader(this.bytes(wt));
    while (!packed.empty) {
      checkCap(dst.length, max, "u32 list");
      charge(budget, 4);
      dst.push(this.checkU32(packed.readVarint(), allowSignedEnum));
    }
  }

  skip(wt: number): void {
    switch (wt) {
      case WT_VARINT:
        this.readVarint();
        return;
      case WT_64BIT:
        if (this.pos + 8 > this.buf.length) throw new PiccoloError("protocol", "truncated fixed64");
        this.pos += 8;
        return;
      case WT_BYTES:
        this.bytes(wt);
        return;
      case WT_32BIT:
        this.fixed32(wt);
        return;
      default:
        throw new PiccoloError("protocol", `unsupported wire type ${wt}`);
    }
  }
}

// -----------------------------------------------------------------------------
// Encoders
// -----------------------------------------------------------------------------

function writeClientDetails(w: Writer, d: ClientDetails): void {
  w.str(1, d.sdk);
  w.str(2, d.sdkVersion);
  w.str(3, d.os);
  w.str(4, d.device);
}

function writeJoin(w: Writer, j: Join): void {
  w.bytes(1, j.token);
  w.str(2, j.callCid);
  w.str(3, j.unifiedSessionId);
  if (j.clientDetails) w.msg(4, () => writeClientDetails(w, j.clientDetails!));
}

function writeResume(w: Writer, r: Resume): void {
  w.bytes(1, r.token);
  w.fixed32(2, r.epoch);
  w.u32(3, r.stateVersion);
}

function writeEncoding(w: Writer, e: Encoding): void {
  w.enumVal(1, e.codec);
  w.u32(2, e.payloadType);
  w.u32(3, e.rtxPayloadType);
  w.u32(4, e.redPayloadType);
  w.u32(5, e.clockRate);
  w.u32(6, e.channels);
  w.bool(7, e.dtx);
  w.str(8, e.fmtp);
}

function writeLayer(w: Writer, l: Layer): void {
  w.fixed32(1, l.ssrc);
  w.fixed32(2, l.rtxSsrc);
  w.str(3, l.rid);
  w.u32(4, l.width);
  w.u32(5, l.height);
  w.u32(6, l.fps);
  w.u32(7, l.maxBitrateBps);
  w.bool(8, l.inactive);
}

function writeTrack(w: Writer, t: Track): void {
  w.u32(1, t.trackId);
  w.enumVal(2, t.trackType);
  w.bool(3, t.muted);
  w.bool(4, t.paused);
  for (const e of t.encodings) w.msg(5, () => writeEncoding(w, e));
  for (const l of t.layers) w.msg(6, () => writeLayer(w, l));
}

function writeTrackSubscription(w: Writer, s: TrackSubscription): void {
  w.u32(1, s.participantId);
  w.u32(2, s.trackId);
  w.str(3, s.rid);
  w.u32(4, s.width);
  w.u32(5, s.height);
  w.u32(6, s.maxFps);
  w.str(7, s.sessionId);
  w.enumVal(8, s.trackType);
}

function writeAttach(w: Writer, a: Attach): void {
  // Emit regular fields before oneof `mode` to match vtproto and Rust byte order.
  w.u32(3, a.generation);
  w.bool(4, a.includeMetadata);
  w.bool(5, a.e2ee);
  if (a.codecs && a.codecs.length > 0) w.packedEnum(6, a.codecs);
  if (a.activeTracks !== undefined) {
    w.msg(7, () => {
      for (const tr of a.activeTracks!) w.msg(1, () => writeTrack(w, tr));
    });
  }
  if (a.subscribe !== undefined) {
    w.msg(8, () => {
      for (const s of a.subscribe!) w.msg(1, () => writeTrackSubscription(w, s));
    });
  }
  if (a.join !== undefined) w.msg(1, () => writeJoin(w, a.join!));
  else if (a.resume !== undefined) w.msg(2, () => writeResume(w, a.resume!));
}

function writeCallGrants(w: Writer, g: CallGrants): void {
  w.bool(1, g.canPublishAudio);
  w.bool(2, g.canPublishVideo);
  w.bool(3, g.canScreenshare);
}

function writePublishLayer(w: Writer, l: PublishLayer): void {
  w.str(1, l.rid);
  w.bool(2, l.active);
  w.u32(3, l.maxBitrateBps);
  w.fixed32(4, l.scaleResolutionDownByBits);
  w.str(5, l.scalabilityMode);
}

function writePublishOption(w: Writer, o: PublishOption): void {
  w.enumVal(1, o.trackType);
  w.enumVal(2, o.codec);
  w.u32(3, o.maxBitrateBps);
  w.u32(4, o.maxWidth);
  w.u32(5, o.maxHeight);
  w.u32(6, o.maxFps);
  w.bool(7, o.paused);
  for (const l of o.layers) w.msg(8, () => writePublishLayer(w, l));
  w.u32(9, o.trackId);
  for (const ab of o.audioBitrates) {
    w.msg(10, () => {
      w.u32(1, ab.profile);
      w.u32(2, ab.maxBitrateBps);
    });
  }
  w.u32(11, o.degradationPreference);
}

function writeInboundTracks(w: Writer, it: InboundTracks): void {
  w.bool(1, it.isSnapshot);
  for (const t of it.tracks) {
    w.msg(2, () => {
      w.u32(1, t.receiverId);
      w.u32(2, t.participantId);
      w.u32(3, t.trackId);
      w.bool(4, t.paused);
      w.fixed32(5, t.ssrc);
      w.fixed32(6, t.rtxSsrc);
    });
  }
  w.packedU32(3, it.removedReceiverIds);
}

function writeSessionUpdate(w: Writer, u: SessionUpdate): void {
  if (u.grants) w.msg(1, () => writeCallGrants(w, u.grants!));
  if (u.publishOptions !== undefined) {
    w.msg(2, () => {
      for (const o of u.publishOptions!) w.msg(1, () => writePublishOption(w, o));
    });
  }
  for (const m of u.remoteMutes) {
    w.msg(3, () => {
      w.u32(1, m.trackId);
      w.enumVal(2, m.reason);
    });
  }
  if (u.inboundTracks) w.msg(4, () => writeInboundTracks(w, u.inboundTracks!));
  w.bytes(5, u.resumeToken);
  w.u32(6, u.resumeTtlSeconds);
}

function writeParticipantMetadata(w: Writer, m: ParticipantMetadata): void {
  w.str(1, m.name);
  w.str(2, m.image);
  for (const role of m.roles) w.str(3, role, true);
  w.bytes(4, m.custom);
  w.u32(5, m.joinedAtOffsetSeconds);
}

function writeParticipant(w: Writer, p: Participant): void {
  w.u32(1, p.participantId);
  w.bool(2, p.backstage);
  w.str(3, p.userId);
  w.str(4, p.sessionId);
  if (p.tracks !== undefined) {
    w.msg(5, () => {
      for (const tr of p.tracks!) w.msg(1, () => writeTrack(w, tr));
    });
  }
  if (p.metadata !== undefined) {
    w.msg(6, () => writeParticipantMetadata(w, p.metadata!));
  }
}

function writeCallState(w: Writer, cs: CallState): void {
  w.fixed32(1, cs.epoch);
  w.u32(2, cs.version);
  w.bool(3, cs.isSnapshot);
  w.u32(4, cs.chunkIndex);
  w.bool(5, cs.moreChunks);
  w.bool(6, cs.truncated);
  if (cs.participantCount) {
    w.msg(7, () => {
      w.u32(1, cs.participantCount!.total);
      w.u32(2, cs.participantCount!.anonymous);
    });
  }
  if (cs.pins !== undefined) {
    w.msg(8, () => w.packedU32(1, cs.pins!));
  }
  w.packedU32(9, cs.removedParticipantIds);
  for (const p of cs.participants) w.msg(10, () => writeParticipant(w, p));
}

function checkFrameSize(out: Uint8Array): Uint8Array {
  if (out.length === 0 || out.length > MAX_MESSAGE_BYTES) {
    throw new PiccoloError("protocol", `frame size ${out.length} exceeds ${MAX_MESSAGE_BYTES}`);
  }
  return out;
}

export function encodeRequest(req: SfuRequest): Uint8Array {
  const w = new Writer();
  switch (req.type) {
    case "attach":
      w.buf.push(FRAME_ATTACH);
      writeAttach(w, req.attach);
      break;
    case "publish":
      w.buf.push(FRAME_PUBLISH);
      for (const tr of req.tracks) w.msg(1, () => writeTrack(w, tr));
      break;
    case "subscribe":
      w.buf.push(FRAME_SUBSCRIBE);
      for (const s of req.subscriptions) w.msg(1, () => writeTrackSubscription(w, s));
      break;
    case "close":
      w.buf.push(FRAME_CLIENT_CLOSE);
      w.enumVal(1, req.code);
      break;
  }
  return checkFrameSize(w.finish());
}

export function encodeEvent(ev: SfuEvent): Uint8Array {
  const w = new Writer();
  switch (ev.type) {
    case "attached":
      w.buf.push(FRAME_ATTACHED);
      w.str(1, ev.attached.sessionId);
      w.bytes(2, ev.attached.resumeToken);
      w.u32(3, ev.attached.resumeTtlSeconds);
      w.u32(4, ev.attached.selfParticipantId);
      w.fixed32(5, ev.attached.epoch);
      w.fixed32(6, ev.attached.startedAtUnix);
      w.bool(7, ev.attached.e2eeEnabled);
      if (ev.attached.sessionUpdate) {
        w.msg(8, () => writeSessionUpdate(w, ev.attached.sessionUpdate!));
      }
      break;
    case "call_state":
      w.buf.push(FRAME_CALL_STATE);
      writeCallState(w, ev.callState);
      break;
    case "session_update":
      w.buf.push(FRAME_SESSION_UPDATE);
      writeSessionUpdate(w, ev.sessionUpdate);
      break;
    case "migrate":
      w.buf.push(FRAME_MIGRATE);
      w.str(1, ev.migrate.url);
      w.bytes(2, ev.migrate.resumeToken);
      w.u32(3, ev.migrate.deadlineMs);
      w.enumVal(4, ev.migrate.reason);
      break;
    case "close":
      w.buf.push(FRAME_SERVER_CLOSE);
      w.enumVal(1, ev.code);
      break;
  }
  return checkFrameSize(w.finish());
}

// -----------------------------------------------------------------------------
// Decoders
// -----------------------------------------------------------------------------

function readCallGrants(buf: Uint8Array, depth: number): CallGrants {
  checkDepth(depth);
  const r = new Reader(buf);
  const g: CallGrants = { canPublishAudio: false, canPublishVideo: false, canScreenshare: false };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    if (field === 1) g.canPublishAudio = r.bool(wt);
    else if (field === 2) g.canPublishVideo = r.bool(wt);
    else if (field === 3) g.canScreenshare = r.bool(wt);
    else r.skip(wt);
  }
  return g;
}

function readEncoding(buf: Uint8Array, depth: number, budget: Budget): Encoding {
  checkDepth(depth);
  const r = new Reader(buf);
  const e: Encoding = { codec: 0, payloadType: 0 };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: e.codec = r.enumVal(wt) as CodecId; break;
      case 2: e.payloadType = r.u32(wt); break;
      case 3: e.rtxPayloadType = r.u32(wt); break;
      case 4: e.redPayloadType = r.u32(wt); break;
      case 5: e.clockRate = r.u32(wt); break;
      case 6: e.channels = r.u32(wt); break;
      case 7: e.dtx = r.bool(wt); break;
      case 8: e.fmtp = r.str(wt, budget); break;
      default: r.skip(wt);
    }
  }
  return e;
}

function readLayer(buf: Uint8Array, depth: number, budget: Budget): Layer {
  checkDepth(depth);
  const r = new Reader(buf);
  const l: Layer = { ssrc: 0 };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: l.ssrc = r.fixed32(wt); break;
      case 2: l.rtxSsrc = r.fixed32(wt); break;
      case 3: l.rid = r.str(wt, budget); break;
      case 4: l.width = r.u32(wt); break;
      case 5: l.height = r.u32(wt); break;
      case 6: l.fps = r.u32(wt); break;
      case 7: l.maxBitrateBps = r.u32(wt); break;
      case 8: l.inactive = r.bool(wt); break;
      default: r.skip(wt);
    }
  }
  return l;
}

function readTrack(buf: Uint8Array, depth: number, budget: Budget): Track {
  const next = checkDepth(depth);
  const r = new Reader(buf);
  const t: Track = { trackId: 0, trackType: 0, encodings: [], layers: [] };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: t.trackId = r.u32(wt); break;
      case 2: t.trackType = r.enumVal(wt) as TrackType; break;
      case 3: t.muted = r.bool(wt); break;
      case 4: t.paused = r.bool(wt); break;
      case 5:
        checkCap(t.encodings.length, MAX_ENCODINGS_PER_TRACK, "encoding");
        charge(budget, 48);
        t.encodings.push(readEncoding(r.bytes(wt), next, budget));
        break;
      case 6:
        checkCap(t.layers.length, MAX_LAYERS_PER_TRACK, "layer");
        charge(budget, 48);
        t.layers.push(readLayer(r.bytes(wt), next, budget));
        break;
      default: r.skip(wt);
    }
  }
  return t;
}

function readTrackList(buf: Uint8Array, depth: number, budget: Budget): Track[] {
  const next = checkDepth(depth);
  const r = new Reader(buf);
  const tracks: Track[] = [];
  while (!r.empty) {
    const { field, wt } = r.readTag();
    if (field === 1) {
      checkCap(tracks.length, MAX_TRACKS_PER_LIST, "track");
      charge(budget, 64);
      tracks.push(readTrack(r.bytes(wt), next, budget));
    } else r.skip(wt);
  }
  return tracks;
}

function readTrackSubscription(buf: Uint8Array, depth: number, budget: Budget): TrackSubscription {
  checkDepth(depth);
  const r = new Reader(buf);
  const s: TrackSubscription = {};
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: s.participantId = r.u32(wt); break;
      case 2: s.trackId = r.u32(wt); break;
      case 3: s.rid = r.str(wt, budget); break;
      case 4: s.width = r.u32(wt); break;
      case 5: s.height = r.u32(wt); break;
      case 6: s.maxFps = r.u32(wt); break;
      case 7: s.sessionId = r.str(wt, budget); break;
      case 8: s.trackType = r.enumVal(wt) as TrackType; break;
      default: r.skip(wt);
    }
  }
  return s;
}

function readPublishLayer(buf: Uint8Array, depth: number, budget: Budget): PublishLayer {
  checkDepth(depth);
  const r = new Reader(buf);
  const l: PublishLayer = {
    rid: "",
    active: false,
    maxBitrateBps: 0,
    scaleResolutionDownByBits: 0,
    scalabilityMode: "",
  };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: l.rid = r.str(wt, budget); break;
      case 2: l.active = r.bool(wt); break;
      case 3: l.maxBitrateBps = r.u32(wt); break;
      case 4: l.scaleResolutionDownByBits = r.fixed32(wt); break;
      case 5: l.scalabilityMode = r.str(wt, budget); break;
      default: r.skip(wt);
    }
  }
  return l;
}

function readAudioBitrate(buf: Uint8Array, depth: number): AudioBitrate {
  checkDepth(depth);
  const r = new Reader(buf);
  const ab: AudioBitrate = { profile: 0, maxBitrateBps: 0 };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    if (field === 1) ab.profile = r.enumVal(wt);
    else if (field === 2) ab.maxBitrateBps = r.u32(wt);
    else r.skip(wt);
  }
  return ab;
}

function readPublishOption(buf: Uint8Array, depth: number, budget: Budget): PublishOption {
  const next = checkDepth(depth);
  const r = new Reader(buf);
  const o: PublishOption = {
    trackType: 0,
    codec: 0,
    maxBitrateBps: 0,
    maxWidth: 0,
    maxHeight: 0,
    maxFps: 0,
    paused: false,
    layers: [],
    trackId: 0,
    audioBitrates: [],
    degradationPreference: 0,
  };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: o.trackType = r.enumVal(wt) as TrackType; break;
      case 2: o.codec = r.enumVal(wt) as CodecId; break;
      case 3: o.maxBitrateBps = r.u32(wt); break;
      case 4: o.maxWidth = r.u32(wt); break;
      case 5: o.maxHeight = r.u32(wt); break;
      case 6: o.maxFps = r.u32(wt); break;
      case 7: o.paused = r.bool(wt); break;
      case 8:
        checkCap(o.layers.length, MAX_ACTIVE_RIDS_PER_FRAME, "publish layer");
        charge(budget, 48);
        o.layers.push(readPublishLayer(r.bytes(wt), next, budget));
        break;
      case 9: o.trackId = r.u32(wt); break;
      case 10:
        checkCap(o.audioBitrates.length, 8, "audio bitrate");
        charge(budget, 16);
        o.audioBitrates.push(readAudioBitrate(r.bytes(wt), next));
        break;
      case 11: o.degradationPreference = r.enumVal(wt); break;
      default: r.skip(wt);
    }
  }
  return o;
}

function readInboundTracks(buf: Uint8Array, depth: number, budget: Budget): InboundTracks {
  const next = checkDepth(depth);
  const r = new Reader(buf);
  const it: InboundTracks = { isSnapshot: false, tracks: [], removedReceiverIds: [] };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    if (field === 1) it.isSnapshot = r.bool(wt);
    else if (field === 2) {
      checkCap(it.tracks.length, MAX_INBOUND_TRACKS_PER_FRAME, "inbound track");
      charge(budget, 32);
      const ir = new Reader(r.bytes(wt));
      const tr: InboundTrack = {
        receiverId: 0,
        participantId: 0,
        trackId: 0,
        paused: false,
        ssrc: 0,
        rtxSsrc: 0,
      };
      checkDepth(next);
      while (!ir.empty) {
        const { field: f2, wt: wt2 } = ir.readTag();
        switch (f2) {
          case 1: tr.receiverId = ir.u32(wt2); break;
          case 2: tr.participantId = ir.u32(wt2); break;
          case 3: tr.trackId = ir.u32(wt2); break;
          case 4: tr.paused = ir.bool(wt2); break;
          case 5: tr.ssrc = ir.fixed32(wt2); break;
          case 6: tr.rtxSsrc = ir.fixed32(wt2); break;
          default: ir.skip(wt2);
        }
      }
      it.tracks.push(tr);
    } else if (field === 3) {
      r.u32List(wt, it.removedReceiverIds, MAX_U32_LIST_PER_FRAME, budget);
    } else r.skip(wt);
  }
  return it;
}

function readSessionUpdate(buf: Uint8Array, depth: number, budget: Budget): SessionUpdate {
  const next = checkDepth(depth);
  const r = new Reader(buf);
  const u: SessionUpdate = { remoteMutes: [] };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: u.grants = readCallGrants(r.bytes(wt), next); break;
      case 2: {
        const opts = u.publishOptions ?? [];
        const lr = new Reader(r.bytes(wt));
        checkDepth(next);
        while (!lr.empty) {
          const { field: f2, wt: wt2 } = lr.readTag();
          if (f2 === 1) {
            checkCap(opts.length, MAX_PUBLISH_OPTIONS_PER_FRAME, "publish option");
            charge(budget, 64);
            opts.push(readPublishOption(lr.bytes(wt2), next + 1, budget));
          } else lr.skip(wt2);
        }
        u.publishOptions = opts;
        break;
      }
      case 3: {
        checkCap(u.remoteMutes.length, MAX_REMOTE_MUTES_PER_FRAME, "remote mute");
        const mr = new Reader(r.bytes(wt));
        const rm: RemoteMute = { trackId: 0, reason: 0 };
        checkDepth(next);
        while (!mr.empty) {
          const { field: f2, wt: wt2 } = mr.readTag();
          if (f2 === 1) rm.trackId = mr.u32(wt2);
          else if (f2 === 2) rm.reason = mr.enumVal(wt2);
          else mr.skip(wt2);
        }
        u.remoteMutes.push(rm);
        break;
      }
      case 4: u.inboundTracks = readInboundTracks(r.bytes(wt), next, budget); break;
      case 5: u.resumeToken = r.bytesCopy(wt, budget); break;
      case 6: u.resumeTtlSeconds = r.u32(wt); break;
      default: r.skip(wt);
    }
  }
  return u;
}

function readParticipantMetadata(buf: Uint8Array, depth: number, budget: Budget): ParticipantMetadata {
  checkDepth(depth);
  const r = new Reader(buf);
  const m: ParticipantMetadata = { roles: [] };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: m.name = r.str(wt, budget); break;
      case 2: m.image = r.str(wt, budget); break;
      case 3:
        checkCap(m.roles.length, MAX_ROLES_PER_FRAME, "role");
        m.roles.push(r.str(wt, budget));
        break;
      case 4: m.custom = r.bytesCopy(wt, budget); break;
      case 5: m.joinedAtOffsetSeconds = r.u32(wt); break;
      default: r.skip(wt);
    }
  }
  return m;
}

function readParticipant(buf: Uint8Array, depth: number, budget: Budget): Participant {
  const next = checkDepth(depth);
  const r = new Reader(buf);
  const p: Participant = { participantId: 0, backstage: false, userId: "", sessionId: "" };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: p.participantId = r.u32(wt); break;
      case 2: p.backstage = r.bool(wt); break;
      case 3: p.userId = r.str(wt, budget); break;
      case 4: p.sessionId = r.str(wt, budget); break;
      case 5: p.tracks = readTrackList(r.bytes(wt), next, budget); break;
      case 6: p.metadata = readParticipantMetadata(r.bytes(wt), next, budget); break;
      default: r.skip(wt);
    }
  }
  return p;
}

function readCallState(buf: Uint8Array, depth: number, budget: Budget): CallState {
  const next = checkDepth(depth);
  const r = new Reader(buf);
  const cs: CallState = {
    epoch: 0,
    version: 0,
    isSnapshot: false,
    chunkIndex: 0,
    moreChunks: false,
    truncated: false,
    removedParticipantIds: [],
    participants: [],
  };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: cs.epoch = r.fixed32(wt); break;
      case 2: cs.version = r.u32(wt); break;
      case 3: cs.isSnapshot = r.bool(wt); break;
      case 4: cs.chunkIndex = r.u32(wt); break;
      case 5: cs.moreChunks = r.bool(wt); break;
      case 6: cs.truncated = r.bool(wt); break;
      case 7: {
        const cr = new Reader(r.bytes(wt));
        const pc: ParticipantCount = { total: 0, anonymous: 0 };
        checkDepth(next);
        while (!cr.empty) {
          const { field: f2, wt: wt2 } = cr.readTag();
          if (f2 === 1) pc.total = cr.u32(wt2);
          else if (f2 === 2) pc.anonymous = cr.u32(wt2);
          else cr.skip(wt2);
        }
        cs.participantCount = pc;
        break;
      }
      case 8: {
        const pr = new Reader(r.bytes(wt));
        const pins = cs.pins ?? [];
        checkDepth(next);
        while (!pr.empty) {
          const { field: f2, wt: wt2 } = pr.readTag();
          if (f2 === 1) pr.u32List(wt2, pins, MAX_U32_LIST_PER_FRAME, budget);
          else pr.skip(wt2);
        }
        cs.pins = pins;
        break;
      }
      case 9:
        r.u32List(wt, cs.removedParticipantIds, MAX_U32_LIST_PER_FRAME, budget);
        break;
      case 10:
        checkCap(cs.participants.length, MAX_PARTICIPANTS_PER_FRAME, "participant");
        charge(budget, 96);
        cs.participants.push(readParticipant(r.bytes(wt), next, budget));
        break;
      default: r.skip(wt);
    }
  }
  return cs;
}

function readAttached(buf: Uint8Array, depth: number, budget: Budget): Attached {
  const next = checkDepth(depth);
  const r = new Reader(buf);
  const a: Attached = {
    sessionId: "",
    resumeToken: new Uint8Array(0),
    resumeTtlSeconds: 0,
    selfParticipantId: 0,
    epoch: 0,
    startedAtUnix: 0,
    e2eeEnabled: false,
  };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: a.sessionId = r.str(wt, budget); break;
      case 2: a.resumeToken = r.bytesCopy(wt, budget); break;
      case 3: a.resumeTtlSeconds = r.u32(wt); break;
      case 4: a.selfParticipantId = r.u32(wt); break;
      case 5: a.epoch = r.fixed32(wt); break;
      case 6: a.startedAtUnix = r.fixed32(wt); break;
      case 7: a.e2eeEnabled = r.bool(wt); break;
      case 8: a.sessionUpdate = readSessionUpdate(r.bytes(wt), next, budget); break;
      default: r.skip(wt);
    }
  }
  return a;
}

function readAttach(buf: Uint8Array, depth: number, budget: Budget): Attach {
  const next = checkDepth(depth);
  const r = new Reader(buf);
  const a: Attach = { generation: 0 };
  while (!r.empty) {
    const { field, wt } = r.readTag();
    switch (field) {
      case 1: {
        const jr = new Reader(r.bytes(wt));
        const j: Join = { token: new Uint8Array(0), callCid: "" };
        checkDepth(next);
        while (!jr.empty) {
          const { field: f2, wt: wt2 } = jr.readTag();
          switch (f2) {
            case 1: j.token = jr.bytesCopy(wt2, budget); break;
            case 2: j.callCid = jr.str(wt2, budget); break;
            case 3: j.unifiedSessionId = jr.str(wt2, budget); break;
            case 4: {
              const dr = new Reader(jr.bytes(wt2));
              const d: ClientDetails = {};
              checkDepth(next + 1);
              while (!dr.empty) {
                const { field: f3, wt: wt3 } = dr.readTag();
                if (f3 === 1) d.sdk = dr.str(wt3, budget);
                else if (f3 === 2) d.sdkVersion = dr.str(wt3, budget);
                else if (f3 === 3) d.os = dr.str(wt3, budget);
                else if (f3 === 4) d.device = dr.str(wt3, budget);
                else dr.skip(wt3);
              }
              j.clientDetails = d;
              break;
            }
            default: jr.skip(wt2);
          }
        }
        delete a.resume;
        a.join = j;
        break;
      }
      case 2: {
        const rr = new Reader(r.bytes(wt));
        const res: Resume = { token: new Uint8Array(0), epoch: 0, stateVersion: 0 };
        checkDepth(next);
        while (!rr.empty) {
          const { field: f2, wt: wt2 } = rr.readTag();
          if (f2 === 1) res.token = rr.bytesCopy(wt2, budget);
          else if (f2 === 2) res.epoch = rr.fixed32(wt2);
          else if (f2 === 3) res.stateVersion = rr.u32(wt2);
          else rr.skip(wt2);
        }
        delete a.join;
        a.resume = res;
        break;
      }
      case 3: a.generation = r.u32(wt); break;
      case 4: a.includeMetadata = r.bool(wt); break;
      case 5: a.e2ee = r.bool(wt); break;
      case 6: {
        const codecs = a.codecs ?? [];
        r.u32List(wt, codecs, MAX_CODECS_PER_FRAME, budget, true);
        a.codecs = codecs as CodecId[];
        break;
      }
      case 7: a.activeTracks = readTrackList(r.bytes(wt), next, budget); break;
      case 8: {
        const sr = new Reader(r.bytes(wt));
        const subs = a.subscribe ?? [];
        checkDepth(next);
        while (!sr.empty) {
          const { field: f2, wt: wt2 } = sr.readTag();
          if (f2 === 1) {
            checkCap(subs.length, MAX_SUBSCRIPTIONS, "subscription");
            charge(budget, 48);
            subs.push(readTrackSubscription(sr.bytes(wt2), next + 1, budget));
          } else sr.skip(wt2);
        }
        a.subscribe = subs;
        break;
      }
      default: r.skip(wt);
    }
  }
  return a;
}

export function decodeRequest(frame: Uint8Array): SfuRequest {
  if (frame.length === 0 || frame.length > MAX_MESSAGE_BYTES) {
    throw new PiccoloError("protocol", `invalid request frame length ${frame.length}`);
  }
  const budget: Budget = { used: 0 };
  const body = frame.subarray(1);
  switch (frame[0]!) {
    case FRAME_ATTACH:
      return { type: "attach", attach: readAttach(body, 0, budget) };
    case FRAME_PUBLISH: {
      const r = new Reader(body);
      const tracks: Track[] = [];
      while (!r.empty) {
        const { field, wt } = r.readTag();
        if (field === 1) {
          checkCap(tracks.length, MAX_TRACKS_PER_LIST, "track");
          charge(budget, 64);
          tracks.push(readTrack(r.bytes(wt), 1, budget));
        } else r.skip(wt);
      }
      return { type: "publish", tracks };
    }
    case FRAME_SUBSCRIBE: {
      const r = new Reader(body);
      const subscriptions: TrackSubscription[] = [];
      while (!r.empty) {
        const { field, wt } = r.readTag();
        if (field === 1) {
          checkCap(subscriptions.length, MAX_SUBSCRIPTIONS, "subscription");
          charge(budget, 48);
          subscriptions.push(readTrackSubscription(r.bytes(wt), 1, budget));
        } else r.skip(wt);
      }
      return { type: "subscribe", subscriptions };
    }
    case FRAME_CLIENT_CLOSE: {
      const r = new Reader(body);
      let code = 0;
      while (!r.empty) {
        const { field, wt } = r.readTag();
        if (field === 1) code = r.enumVal(wt);
        else r.skip(wt);
      }
      return { type: "close", code };
    }
    default:
      throw new PiccoloError("protocol", `unknown request frame type 0x${frame[0]!.toString(16)}`);
  }
}

export function decodeEvent(frame: Uint8Array): SfuEvent {
  if (frame.length === 0 || frame.length > MAX_MESSAGE_BYTES) {
    throw new PiccoloError("protocol", `invalid event frame length ${frame.length}`);
  }
  const budget: Budget = { used: 0 };
  const body = frame.subarray(1);
  switch (frame[0]!) {
    case FRAME_ATTACHED:
      return { type: "attached", attached: readAttached(body, 0, budget) };
    case FRAME_CALL_STATE:
      return { type: "call_state", callState: readCallState(body, 0, budget) };
    case FRAME_SESSION_UPDATE:
      return { type: "session_update", sessionUpdate: readSessionUpdate(body, 0, budget) };
    case FRAME_MIGRATE: {
      const r = new Reader(body);
      const m: Migrate = { url: "", resumeToken: new Uint8Array(0), deadlineMs: 0, reason: 0 };
      while (!r.empty) {
        const { field, wt } = r.readTag();
        if (field === 1) m.url = r.str(wt, budget);
        else if (field === 2) m.resumeToken = r.bytesCopy(wt, budget);
        else if (field === 3) m.deadlineMs = r.u32(wt);
        else if (field === 4) m.reason = r.enumVal(wt);
        else r.skip(wt);
      }
      return { type: "migrate", migrate: m };
    }
    case FRAME_SERVER_CLOSE: {
      const r = new Reader(body);
      let code = 0;
      while (!r.empty) {
        const { field, wt } = r.readTag();
        if (field === 1) code = r.enumVal(wt);
        else r.skip(wt);
      }
      return { type: "close", code };
    }
    default:
      throw new PiccoloError("protocol", `unknown event frame type 0x${frame[0]!.toString(16)}`);
  }
}
