import { PiccoloError } from "./errors.ts";
import {
  CodecId,
  MAX_PENDING_BYTES,
  MAX_PENDING_CHUNKS,
  MAX_TRACKED_PARTICIPANTS,
  MAX_TRACKED_RECEIVERS,
  type Attached,
  type CallSnapshot,
  type CallState,
  type CallStateDelta,
  type InboundTrack,
  type InboundTracks,
  type Participant,
  type ParticipantView,
  type ResolvedMediaRoute,
  type Track,
  type TrackRoute,
} from "./types.ts";

export function validateAttached(att: Attached): void {
  if (!att.sessionId) throw new PiccoloError("protocol", "empty attached session_id");
  if (att.epoch === 0) throw new PiccoloError("protocol", "zero attached epoch");
  if (att.selfParticipantId === 0) throw new PiccoloError("protocol", "zero self_participant_id");
}

function estimateCallStateBytes(cs: CallState): number {
  let bytes = 64 + (cs.pins?.length ?? 0) * 4 + cs.removedParticipantIds.length * 4;
  for (const p of cs.participants) {
    bytes += 96 + p.userId.length + p.sessionId.length;
    if (p.tracks) {
      for (const tr of p.tracks) {
        bytes += 48 + tr.encodings.length * 48 + tr.layers.length * 48;
      }
    }
    if (p.metadata) {
      bytes +=
        (p.metadata.name?.length ?? 0) +
        (p.metadata.image?.length ?? 0) +
        (p.metadata.custom?.length ?? 0) +
        p.metadata.roles.reduce((n, r) => n + 16 + r.length, 0);
    }
  }
  return bytes;
}

export type ApplyResult =
  | { outcome: "incomplete"; epochChanged: boolean }
  | { outcome: "committed"; epochChanged: boolean; delta: CallStateDelta; snapshot: CallSnapshot }
  | { outcome: "resync_needed"; epochChanged: boolean };

interface PendingSeq {
  epoch: number;
  epochChanged: boolean;
  version: number;
  isSnapshot: boolean;
  truncated: boolean;
  nextChunkIndex: number;
  bytes: number;
  chunks: CallState[];
}

/**
 * Materialized `CallStateStore` with atomic multi-chunk commit semantics,
 * opaque (unordered) SFU epoch handling, inbound epoch scoping, and O(1) lookup.
 */
export class CallStateStore {
  sessionId = "";
  selfParticipantId = 0;
  epoch = 0;
  version = 0;
  truncated = false;
  total = 0;
  anonymous = 0;
  needsResync = false;

  private inboundEpoch = 0;
  private pins: number[] = [];
  private readonly byId = new Map<number, ParticipantView>();
  private readonly bySession = new Map<string, number>();
  private readonly inboundById = new Map<number, InboundTrack>();
  private readonly ssrcIndex = new Map<number, TrackRoute>();
  private pending: PendingSeq | undefined;
  private hasSnapshot = false;

  /** Returns the committed `(epoch, version)` resume cursor, or `(0, 0)` when resync is needed. */
  cursor(): { epoch: number; version: number } {
    if (this.needsResync || !this.hasSnapshot || this.epoch === 0) {
      return { epoch: 0, version: 0 };
    }
    return { epoch: this.epoch, version: this.version };
  }

  markNeedsResync(): void {
    this.needsResync = true;
    this.pending = undefined;
  }

  private clearCallState(): void {
    this.version = 0;
    this.truncated = false;
    this.total = 0;
    this.anonymous = 0;
    this.pins = [];
    this.byId.clear();
    this.bySession.clear();
    this.pending = undefined;
    this.hasSnapshot = false;
    this.needsResync = false;
  }

  /**
   * Atomically transition store state on a committed `Attached`.
   * - Clears pending chunks unconditionally.
   * - When `epoch` differs from committed non-zero `epoch`, wipes call state and inbound bindings.
   * - When `sessionId` changes within the same epoch (cold rejoin), wipes subscriber-scoped inbound bindings.
   * - Applies `upd` (if present) and rebuilds the SSRC index.
   */
  applyAttachedSession(
    epoch: number,
    sessionId: string,
    selfParticipantId: number,
    upd?: InboundTracks,
  ): boolean {
    const prevSession = this.sessionId;
    const epochChanged = epoch !== 0 && this.epoch !== 0 && epoch !== this.epoch;
    this.pending = undefined;

    if (epochChanged) {
      this.clearCallState();
      this.inboundById.clear();
      this.epoch = epoch;
      this.inboundEpoch = epoch;
    } else {
      if (epoch !== 0 && this.inboundEpoch !== 0 && epoch !== this.inboundEpoch) {
        this.inboundById.clear();
      }
      if (prevSession && sessionId && prevSession !== sessionId) {
        // Cold rejoin in the same epoch replaces the subscriber session.
        this.inboundById.clear();
      }
      if (epoch !== 0) {
        if (this.epoch === 0) this.epoch = epoch;
        this.inboundEpoch = epoch;
      }
    }

    if (sessionId) this.sessionId = sessionId;
    if (selfParticipantId !== 0) this.selfParticipantId = selfParticipantId;

    if (upd) {
      this.applyInboundTracksLocked(upd);
    }
    this.rebuildSsrcIndex();
    return epochChanged;
  }

  apply(cs: CallState): ApplyResult {
    if (cs.epoch === 0) {
      this.markNeedsResync();
      return { outcome: "resync_needed", epochChanged: false };
    }
    // `epoch` is an opaque non-zero SFU instance ID, never ordered with `<` or `>`.
    const epochChanged = this.epoch !== 0 && cs.epoch !== this.epoch;
    if (epochChanged && !cs.isSnapshot) {
      this.markNeedsResync();
      return { outcome: "resync_needed", epochChanged: true };
    }
    if (!cs.isSnapshot && (!this.hasSnapshot || this.needsResync)) {
      this.markNeedsResync();
      return { outcome: "resync_needed", epochChanged };
    }
    if (!epochChanged && this.hasSnapshot && !cs.isSnapshot && cs.version <= this.version) {
      return { outcome: "incomplete", epochChanged };
    }
    if (!epochChanged && this.hasSnapshot && cs.isSnapshot && cs.version < this.version) {
      return { outcome: "incomplete", epochChanged };
    }
    if (!this.pending || (cs.isSnapshot && cs.chunkIndex === 0)) {
      if (cs.chunkIndex !== 0) {
        this.markNeedsResync();
        return { outcome: "resync_needed", epochChanged };
      }
      this.pending = {
        epoch: cs.epoch,
        epochChanged,
        version: cs.version,
        isSnapshot: cs.isSnapshot,
        truncated: cs.truncated,
        nextChunkIndex: 0,
        bytes: 0,
        chunks: [],
      };
    } else if (
      this.pending.epoch !== cs.epoch ||
      this.pending.version !== cs.version ||
      this.pending.isSnapshot !== cs.isSnapshot ||
      this.pending.nextChunkIndex !== cs.chunkIndex
    ) {
      this.markNeedsResync();
      return { outcome: "resync_needed", epochChanged };
    }

    const est = estimateCallStateBytes(cs);
    if (
      this.pending.chunks.length >= MAX_PENDING_CHUNKS ||
      this.pending.bytes + est > MAX_PENDING_BYTES
    ) {
      this.markNeedsResync();
      return { outcome: "resync_needed", epochChanged };
    }
    this.pending.chunks.push(cs);
    this.pending.bytes += est;
    this.pending.nextChunkIndex++;
    if (cs.truncated) this.pending.truncated = true;
    if (cs.moreChunks) {
      return { outcome: "incomplete", epochChanged };
    }

    const seq = this.pending;
    this.pending = undefined;
    return this.commit(seq);
  }

  private commit(seq: PendingSeq): ApplyResult {
    const epochChanged = seq.epochChanged;
    const reset = epochChanged || seq.isSnapshot;
    const stagedUpserts = new Map<number, ParticipantView>();
    const stagedDeletes = new Set<number>();
    const removedSet = new Set<number>();
    let total = reset ? 0 : this.total;
    let anonymous = reset ? 0 : this.anonymous;
    let pins = reset ? [] : this.pins;
    let pinsChanged = false;
    let nextSize = reset ? 0 : this.byId.size;

    const getCurrent = (pid: number): ParticipantView | undefined => {
      if (stagedUpserts.has(pid)) return stagedUpserts.get(pid);
      if (stagedDeletes.has(pid) || reset) return undefined;
      return this.byId.get(pid);
    };

    for (const chunk of seq.chunks) {
      if (chunk.participantCount) {
        total = chunk.participantCount.total;
        anonymous = chunk.participantCount.anonymous;
      }
      if (chunk.pins !== undefined) {
        pins = chunk.pins.slice();
        pinsChanged = true;
      }
      for (const pid of chunk.removedParticipantIds) {
        const existedInLive = !reset && this.byId.has(pid);
        if (stagedUpserts.delete(pid)) {
          nextSize--;
        } else if (!reset && !stagedDeletes.has(pid) && existedInLive) {
          nextSize--;
        }
        if (existedInLive) {
          removedSet.add(pid);
        }
        stagedDeletes.add(pid);
      }
      for (const p of chunk.participants) {
        const existing = getCurrent(p.participantId);
        if (!existing && !p.userId) {
          this.markNeedsResync();
          return { outcome: "resync_needed", epochChanged };
        }
        const merged = this.mergeParticipantView(existing, p);
        if (!existing) nextSize++;
        stagedDeletes.delete(merged.participantId);
        stagedUpserts.set(merged.participantId, merged);
      }
    }

    if (nextSize > MAX_TRACKED_PARTICIPANTS) {
      this.markNeedsResync();
      return { outcome: "resync_needed", epochChanged };
    }

    if (epochChanged) {
      this.clearCallState();
      if (this.inboundEpoch !== seq.epoch) {
        this.inboundById.clear();
        this.inboundEpoch = seq.epoch;
      }
      this.epoch = seq.epoch;
    }

    if (seq.isSnapshot) {
      this.byId.clear();
      this.bySession.clear();
      this.pins = [];
      this.total = 0;
      this.anonymous = 0;
      this.truncated = seq.truncated;
      this.hasSnapshot = true;
      this.needsResync = false;
    }

    this.total = total;
    this.anonymous = anonymous;
    this.pins = pins;

    if (!reset) {
      for (const pid of stagedDeletes) {
        const prev = this.byId.get(pid);
        if (prev) {
          this.byId.delete(pid);
          if (prev.sessionId && this.bySession.get(prev.sessionId) === pid) {
            this.bySession.delete(prev.sessionId);
          }
        }
      }
    }

    for (const view of stagedUpserts.values()) {
      const prev = this.byId.get(view.participantId);
      if (prev?.sessionId && prev.sessionId !== view.sessionId) {
        if (this.bySession.get(prev.sessionId) === view.participantId) {
          this.bySession.delete(prev.sessionId);
        }
      }
      this.byId.set(view.participantId, view);
      if (view.sessionId) {
        this.bySession.set(view.sessionId, view.participantId);
      }
    }

    this.version = seq.version;
    this.epoch = seq.epoch;
    this.rebuildSsrcIndex();

    const upserted = [...stagedUpserts.values()];
    const removed = [...removedSet].filter((pid) => stagedDeletes.has(pid));
    const snapshot = this.snapshot();
    const delta: CallStateDelta = {
      epoch: this.epoch,
      version: this.version,
      isSnapshot: seq.isSnapshot,
      truncated: this.truncated,
      total: this.total,
      anonymous: this.anonymous,
      pinsChanged,
      pins: this.pins.slice(),
      upserted,
      removed,
    };
    return { outcome: "committed", epochChanged, delta, snapshot };
  }

  private mergeParticipantView(existing: ParticipantView | undefined, p: Participant): ParticipantView {
    const isFull = p.userId !== "";
    return {
      participantId: p.participantId,
      backstage: p.backstage,
      userId: p.userId || existing?.userId || "",
      sessionId: isFull ? p.sessionId : (p.sessionId || existing?.sessionId || ""),
      tracks: isFull ? p.tracks : p.tracks !== undefined ? p.tracks : existing?.tracks,
      metadata: isFull ? p.metadata : p.metadata !== undefined ? p.metadata : existing?.metadata,
    };
  }

  applyInboundTracks(epoch: number, upd: InboundTracks): void {
    if (epoch !== 0 && this.inboundEpoch !== 0 && epoch !== this.inboundEpoch) {
      this.inboundById.clear();
    }
    if (epoch !== 0) {
      this.inboundEpoch = epoch;
    }
    this.applyInboundTracksLocked(upd);
    this.rebuildSsrcIndex();
  }

  private applyInboundTracksLocked(upd: InboundTracks): void {
    if (upd.isSnapshot) {
      this.inboundById.clear();
    }
    for (const rid of upd.removedReceiverIds) {
      this.inboundById.delete(rid);
    }
    for (const tr of upd.tracks) {
      if (tr.receiverId === 0) {
        continue;
      }
      if (tr.participantId === 0 || tr.trackId === 0) {
        this.inboundById.delete(tr.receiverId);
        continue;
      }
      if (this.inboundById.size >= MAX_TRACKED_RECEIVERS && !this.inboundById.has(tr.receiverId)) {
        continue;
      }
      this.inboundById.set(tr.receiverId, tr);
    }
  }

  private rebuildSsrcIndex(): void {
    this.ssrcIndex.clear();
    const inheritedPrimary = new Map<string, number>();
    const inheritedRtx = new Map<string, number>();
    for (const it of this.inboundById.values()) {
      const key = `${it.participantId}:${it.trackId}`;
      if (it.ssrc === 0) {
        const prev = inheritedPrimary.get(key) ?? 0;
        if (it.receiverId > prev) inheritedPrimary.set(key, it.receiverId);
      } else {
        this.ssrcIndex.set(it.ssrc >>> 0, {
          participantId: it.participantId,
          trackId: it.trackId,
          receiverId: it.receiverId,
          layerIndex: 0,
          isRtx: false,
        });
      }
      if (it.rtxSsrc === 0) {
        const prev = inheritedRtx.get(key) ?? 0;
        if (it.receiverId > prev) inheritedRtx.set(key, it.receiverId);
      } else {
        this.ssrcIndex.set(it.rtxSsrc >>> 0, {
          participantId: it.participantId,
          trackId: it.trackId,
          receiverId: it.receiverId,
          layerIndex: 0,
          isRtx: true,
        });
      }
    }
    for (const p of this.byId.values()) {
      if (!p.tracks) continue;
      for (const tr of p.tracks) {
        const key = `${p.participantId}:${tr.trackId}`;
        const rxPrimary = inheritedPrimary.get(key) ?? 0;
        const rxRtx = inheritedRtx.get(key) ?? 0;
        for (let idx = 0; idx < tr.layers.length; idx++) {
          const l = tr.layers[idx]!;
          if (l.ssrc !== 0 && !this.ssrcIndex.has(l.ssrc >>> 0)) {
            this.ssrcIndex.set(l.ssrc >>> 0, {
              participantId: p.participantId,
              trackId: tr.trackId,
              receiverId: rxPrimary,
              layerIndex: idx,
              isRtx: false,
            });
          }
          if (l.rtxSsrc && !this.ssrcIndex.has(l.rtxSsrc >>> 0)) {
            this.ssrcIndex.set(l.rtxSsrc >>> 0, {
              participantId: p.participantId,
              trackId: tr.trackId,
              receiverId: rxRtx,
              layerIndex: idx,
              isRtx: true,
            });
          }
        }
      }
    }
  }

  participantById(pid: number): ParticipantView | undefined {
    return this.byId.get(pid);
  }

  participantBySession(sessionId: string): ParticipantView | undefined {
    const pid = this.bySession.get(sessionId);
    return pid !== undefined ? this.byId.get(pid) : undefined;
  }

  inboundTrack(receiverId: number): InboundTrack | undefined {
    return this.inboundById.get(receiverId);
  }

  inboundTracks(): InboundTrack[] {
    return [...this.inboundById.values()].sort((a, b) => a.receiverId - b.receiverId);
  }

  resolveSSRC(ssrc: number): TrackRoute | undefined {
    return this.ssrcIndex.get(ssrc >>> 0);
  }

  resolveSSRCMedia(ssrc: number, payloadType: number): ResolvedMediaRoute | undefined {
    return resolveSSRCMediaIn(this.ssrcIndex, this.byId, ssrc, payloadType);
  }

  /** Capture an O(S) snapshot of active SSRC routes and only their referenced participants. */
  snapshotRoutes(): RouteSnapshot {
    const bySSRC = new Map(this.ssrcIndex);
    const byId = new Map<number, ParticipantView>();
    for (const r of bySSRC.values()) {
      if (!byId.has(r.participantId)) {
        const p = this.byId.get(r.participantId);
        if (p) byId.set(r.participantId, p);
      }
    }
    return new RouteSnapshot(bySSRC, byId);
  }

  snapshot(): CallSnapshot {
    const participants = [...this.byId.values()].sort((a, b) => a.participantId - b.participantId);
    return {
      epoch: this.epoch,
      version: this.version,
      truncated: this.truncated,
      total: this.total,
      anonymous: this.anonymous,
      pins: this.pins.slice(),
      participants,
    };
  }
}

export class RouteSnapshot {
  private readonly bySSRC: Map<number, TrackRoute>;
  private readonly byId: Map<number, ParticipantView>;

  constructor(bySSRC: Map<number, TrackRoute>, byId: Map<number, ParticipantView>) {
    this.bySSRC = bySSRC;
    this.byId = byId;
  }

  resolveSSRC(ssrc: number): TrackRoute | undefined {
    return this.bySSRC.get(ssrc >>> 0);
  }

  resolveSSRCMedia(ssrc: number, payloadType: number): ResolvedMediaRoute | undefined {
    return resolveSSRCMediaIn(this.bySSRC, this.byId, ssrc, payloadType);
  }

  publisherSession(participantId: number, ssrc?: number): string | undefined {
    if (ssrc !== undefined) {
      const dr = this.bySSRC.get(ssrc >>> 0);
      if (dr) return this.byId.get(dr.participantId)?.sessionId || undefined;
    }
    return this.byId.get(participantId)?.sessionId || undefined;
  }
}

function resolveSSRCMediaIn(
  ssrcIndex: Map<number, TrackRoute>,
  byId: Map<number, ParticipantView>,
  ssrc: number,
  payloadType: number,
): ResolvedMediaRoute | undefined {
  const route = ssrcIndex.get(ssrc >>> 0);
  if (!route) return undefined;
  const pt = payloadType & 0x7f;
  const p = byId.get(route.participantId);
  const track: Track | undefined = p?.tracks?.find((t) => t.trackId === route.trackId);
  let codec: CodecId = CodecId.Unspecified;
  let isRed = false;
  let isRtx = route.isRtx;
  if (track && track.encodings.length > 0) {
    let matched = false;
    for (const e of track.encodings) {
      if (route.isRtx) {
        if (e.rtxPayloadType && e.rtxPayloadType === pt) {
          codec = e.codec;
          isRtx = true;
          isRed = false;
          matched = true;
          break;
        }
        continue;
      }
      if (e.payloadType === pt && (pt !== 0 || e.codec === CodecId.Pcmu)) {
        codec = e.codec;
        isRtx = false;
        isRed = false;
        matched = true;
        break;
      }
      if (e.redPayloadType && e.redPayloadType === pt) {
        codec = e.codec;
        isRtx = false;
        isRed = true;
        matched = true;
        break;
      }
    }
    if (!matched) return undefined;
  } else {
    codec = pt === 0 ? CodecId.Pcmu : pt === 8 ? CodecId.Pcma : CodecId.Unspecified;
  }
  if (codec === CodecId.Unspecified && (pt === 96 || pt === 111)) {
    codec = CodecId.Opus;
  }
  return {
    participantId: route.participantId,
    trackId: route.trackId,
    receiverId: route.receiverId,
    layerIndex: route.layerIndex,
    isRtx,
    isRed,
    trackType: track?.trackType ?? 0,
    codec,
    payloadType: pt,
  };
}
