import { PiccoloError } from "./errors.ts";
import {
  MAX_ENCODINGS_PER_TRACK,
  MAX_LAYERS_PER_TRACK,
  MAX_SUBSCRIPTIONS,
  MAX_TRACKS_PER_LIST,
  WS_PATH,
  type Track,
  type TrackSubscription,
} from "./types.ts";
import type { CallStateStore } from "./state.ts";

export interface ParsedTarget {
  hostPort: string;
  host: string;
  wsUrl: string;
  httpsUrl: string | undefined;
  wsOnly: boolean;
}

/** Parse `host:port`, `[::1]:443`, `https://...`, `wss://...`, or `ws://...`, rejecting userinfo and unknown schemes. */
export function parseConnectorTarget(target: string, defaultWsPath = WS_PATH): ParsedTarget {
  if (!target) throw new PiccoloError("invalid_argument", "empty target");
  const schemeIdx = target.indexOf("://");
  if (schemeIdx >= 0) {
    const scheme = target.slice(0, schemeIdx).toLowerCase();
    if (scheme !== "ws" && scheme !== "wss" && scheme !== "https") {
      throw new PiccoloError("invalid_argument", `unsupported target scheme "${scheme}"`);
    }
    let u: URL;
    try {
      u = new URL(target);
    } catch {
      throw new PiccoloError("invalid_argument", `invalid target URL "${target}"`);
    }
    if (u.username || u.password) {
      throw new PiccoloError("invalid_argument", "target URL must not contain userinfo");
    }
    const defaultPort = scheme === "ws" ? "80" : "443";
    const port = u.port || defaultPort;
    const isWsOnly = scheme === "ws";
    const wsObj = new URL(u.toString());
    if (scheme === "https") wsObj.protocol = "wss:";
    const httpsUrl = isWsOnly
      ? undefined
      : (() => {
          const hObj = new URL(u.toString());
          hObj.protocol = "https:";
          return hObj.toString();
        })();
    return {
      hostPort: `${u.hostname}:${port}`,
      host: u.hostname.replace(/^\[|\]$/g, ""),
      wsUrl: wsObj.toString(),
      httpsUrl,
      wsOnly: isWsOnly,
    };
  }

  if (/[\s@/\\?#]/.test(target)) {
    throw new PiccoloError("invalid_argument", `invalid target "${target}"`);
  }
  const bracketEnd = target.lastIndexOf("]");
  const colonIdx = target.lastIndexOf(":");
  if (colonIdx <= 0 || (target.startsWith("[") && colonIdx < bracketEnd)) {
    throw new PiccoloError("invalid_argument", `target must include host:port: "${target}"`);
  }
  const hostRaw = target.slice(0, colonIdx);
  const port = target.slice(colonIdx + 1);
  if (!/^\d+$/.test(port) || Number(port) < 1 || Number(port) > 65_535) {
    throw new PiccoloError("invalid_argument", `invalid target port in "${target}"`);
  }
  const isBracketed = hostRaw.startsWith("[") && hostRaw.endsWith("]");
  const host = isBracketed ? hostRaw.slice(1, -1) : hostRaw;
  if (!host) throw new PiccoloError("invalid_argument", `empty host in "${target}"`);
  if (isBracketed) {
    if (!/^[0-9a-fA-F:.]+$/.test(host)) {
      throw new PiccoloError("invalid_argument", `invalid IPv6 host in "${target}"`);
    }
  } else if (!/^[a-zA-Z0-9.-]+$/.test(host) || host.startsWith(".") || host.includes("..")) {
    throw new PiccoloError("invalid_argument", `invalid host in "${target}"`);
  }
  const wsUrl = `wss://${target}${defaultWsPath}`;
  const httpsUrl = `https://${target}${defaultWsPath}`;
  try {
    new URL(wsUrl);
  } catch {
    throw new PiccoloError("invalid_argument", `invalid target "${target}"`);
  }
  return {
    hostPort: target,
    host,
    wsUrl,
    httpsUrl,
    wsOnly: false,
  };
}

export function sameHost(a: string, b: string): boolean {
  try {
    return parseConnectorTarget(a).host.toLowerCase() === parseConnectorTarget(b).host.toLowerCase();
  } catch {
    return false;
  }
}

/** Rejects malformed migrate URLs and blocks downgrading from TLS/QUIC to plaintext `ws://`. */
export function isValidMigrateUrl(activeUrl: string, migrateUrl: string): boolean {
  if (!migrateUrl) return true;
  try {
    const parsed = parseConnectorTarget(migrateUrl);
    if (parsed.wsOnly) {
      return activeUrl.toLowerCase().startsWith("ws://");
    }
    return true;
  } catch {
    return false;
  }
}

export function validatePublishTracks(tracks: readonly Track[]): void {
  if (tracks.length > MAX_TRACKS_PER_LIST) {
    throw new PiccoloError("invalid_argument", `publish track count exceeds ${MAX_TRACKS_PER_LIST}`);
  }
  const ids = new Set<number>();
  for (const t of tracks) {
    if (t.trackId === 0) throw new PiccoloError("invalid_argument", "trackId must be non-zero");
    if (ids.has(t.trackId)) throw new PiccoloError("invalid_argument", `duplicate trackId ${t.trackId}`);
    ids.add(t.trackId);
    if (t.encodings.length > MAX_ENCODINGS_PER_TRACK) {
      throw new PiccoloError("invalid_argument", `track encodings exceed ${MAX_ENCODINGS_PER_TRACK}`);
    }
    if (t.layers.length > MAX_LAYERS_PER_TRACK) {
      throw new PiccoloError("invalid_argument", `track layers exceed ${MAX_LAYERS_PER_TRACK}`);
    }
  }
}

export function validateSubscriptions(subs: readonly TrackSubscription[]): void {
  if (subs.length > MAX_SUBSCRIPTIONS) {
    throw new PiccoloError("invalid_argument", `subscription count exceeds ${MAX_SUBSCRIPTIONS}`);
  }
}

function wireKey(subs: readonly TrackSubscription[]): string {
  return subs
    .map(
      (s) =>
        `${s.participantId ?? 0}:${s.trackId ?? 0}:${s.rid ?? ""}:${s.width ?? 0}x${s.height ?? 0}@${s.maxFps ?? 0}:${s.sessionId ?? ""}:${s.trackType ?? 0}`,
    )
    .sort()
    .join("|");
}

function allInboundBound(store: CallStateStore, subs: readonly TrackSubscription[]): boolean {
  if (subs.length === 0) return true;
  const inbound = store.inboundTracks();
  return subs.every((s) => {
    if (!s.participantId || !s.trackId) return false;
    return inbound.some((it) => it.participantId === s.participantId && it.trackId === s.trackId);
  });
}

/** Tracks desired subscriptions with `sessionId` intent preservation and same-epoch track auto-rebind. */
export class SubscriptionTracker {
  private intents: TrackSubscription[] = [];
  private lastWireKey = "";
  private hasSent = false;

  set(subs: readonly TrackSubscription[]): void {
    validateSubscriptions(subs);
    this.intents = subs.map((s) => ({ ...s }));
  }

  get raw(): readonly TrackSubscription[] {
    return this.intents;
  }

  get isSet(): boolean {
    return this.hasSent || this.intents.length > 0;
  }

  markSent(wire: readonly TrackSubscription[]): void {
    this.lastWireKey = wireKey(wire);
    this.hasSent = true;
  }

  /** Resolve intents for `Attach.subscribe`, emitting `participantId: 0` when `sessionId` is present. */
  resolveForAttach(store: CallStateStore): TrackSubscription[] | undefined {
    if (!this.isSet) return undefined;
    return this.resolveList(store).map((sub) => {
      if (sub.sessionId) {
        return { ...sub, participantId: 0 };
      }
      return sub;
    });
  }

  /** Resolve intents for mid-call `Subscribe`, stripping `sessionId`/`trackType` from resolved entries. */
  resolveForSubscribe(store: CallStateStore): TrackSubscription[] | undefined {
    if (!this.isSet) return undefined;
    return this.resolveList(store).map((sub) => {
      if (sub.participantId) {
        const { sessionId: _sid, trackType: _tt, ...rest } = sub;
        return rest;
      }
      return sub;
    });
  }

  /** Re-sync `sessionId` and `trackType` onto intents from the current snapshot before epoch rollover. */
  captureSessionIds(store: CallStateStore): void {
    for (const s of this.intents) {
      if (!s.sessionId && s.participantId) {
        const p = store.participantById(s.participantId);
        if (p?.sessionId) s.sessionId = p.sessionId;
        if (!s.trackType && s.trackId && p?.tracks) {
          const matched = p.tracks.find((tr) => tr.trackId === s.trackId);
          if (matched) s.trackType = matched.trackType;
        }
      }
    }
  }

  /**
   * Reconcile desired subscriptions after a `CallState` commit.
   * Returns a resolved wire list when either epoch rolled over (and inbound bindings
   * are not already satisfied) or same-epoch track replacement changed the resolved target.
   */
  reconcileAfterCommit(
    store: CallStateStore,
    epochChanged: boolean,
  ): TrackSubscription[] | undefined {
    if (this.intents.length === 0) return undefined;
    const resolved = this.resolveForSubscribe(store) ?? [];
    const key = wireKey(resolved);
    if (key !== this.lastWireKey) {
      return resolved;
    }
    if (epochChanged && !allInboundBound(store, resolved)) {
      return resolved;
    }
    return undefined;
  }

  private resolveList(store: CallStateStore): TrackSubscription[] {
    const out: TrackSubscription[] = [];
    for (const s of this.intents) {
      const next: TrackSubscription = { ...s };
      const participant = s.sessionId
        ? store.participantBySession(s.sessionId)
        : s.participantId ? store.participantById(s.participantId) : undefined;
      if (s.sessionId) {
        if (participant) next.participantId = participant.participantId;
        else delete next.participantId;
      }
      if (s.trackType && participant?.tracks) {
        const exact = participant.tracks.find((tr) => tr.trackId === s.trackId && tr.trackType === s.trackType);
        const matched = exact ?? participant.tracks.find((tr) => tr.trackType === s.trackType);
        if (matched) next.trackId = matched.trackId;
      }
      out.push(next);
    }
    return out;
  }
}
