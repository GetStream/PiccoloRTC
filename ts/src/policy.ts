import { PiccoloError } from "./errors.ts";
import {
  MAX_ENCODINGS_PER_TRACK,
  MAX_LAYERS_PER_TRACK,
  MAX_SUBSCRIPTIONS,
  MAX_TRACKS_PER_LIST,
  TrackType,
  WS_PATH,
  type Track,
  type TrackSubscription,
} from "./types.ts";
import type { CallStateStore } from "./state.ts";

export interface ParsedTarget {
  hostPort: string;
  host: string;
  wsUrl: string;
  wsOnly: boolean;
}

/** Parse `host:port`, `[::1]:443`, `wss://...`, or `ws://...`, rejecting userinfo and unknown schemes. */
export function parseConnectorTarget(target: string, defaultWsPath = WS_PATH): ParsedTarget {
  if (!target) throw new PiccoloError("invalid_argument", "empty target");
  const schemeIdx = target.indexOf("://");
  if (schemeIdx >= 0) {
    const scheme = target.slice(0, schemeIdx).toLowerCase();
    if (scheme !== "ws" && scheme !== "wss") {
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
    return {
      hostPort: `${u.hostname}:${port}`,
      host: u.hostname.replace(/^\[|\]$/g, ""),
      wsUrl: u.toString(),
      wsOnly: scheme === "ws",
    };
  }

  if (/\s/.test(target) || target.includes("@") || target.includes("/")) {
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
  const host = hostRaw.startsWith("[") && hostRaw.endsWith("]")
    ? hostRaw.slice(1, -1)
    : hostRaw;
  if (!host) throw new PiccoloError("invalid_argument", `empty host in "${target}"`);
  return {
    hostPort: target,
    host,
    wsUrl: `wss://${target}${defaultWsPath}`,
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

/** Tracks desired subscriptions with `sessionId` intent preservation across epoch changes. */
export class SubscriptionTracker {
  private intents: TrackSubscription[] = [];

  set(subs: readonly TrackSubscription[]): void {
    validateSubscriptions(subs);
    this.intents = subs.map((s) => ({ ...s }));
  }

  get raw(): readonly TrackSubscription[] {
    return this.intents;
  }

  /** Resolve intents for the current `CallStateStore`, preserving unresolved `sessionId` entries. */
  resolveForAttach(store: CallStateStore): TrackSubscription[] | undefined {
    if (this.intents.length === 0) return undefined;
    const out: TrackSubscription[] = [];
    for (const s of this.intents) {
      const next: TrackSubscription = { ...s };
      if (s.sessionId) {
        const p = store.participantBySession(s.sessionId);
        if (p) {
          next.participantId = p.participantId;
          if (s.trackType && s.trackType !== TrackType.Unspecified && p.tracks) {
            const matched = p.tracks.find((tr) => tr.trackType === s.trackType);
            if (matched) next.trackId = matched.trackId;
          }
        }
      } else if (s.participantId && s.trackType && s.trackType !== TrackType.Unspecified) {
        const p = store.participantById(s.participantId);
        const matched = p?.tracks?.find((tr) => tr.trackType === s.trackType);
        if (matched) next.trackId = matched.trackId;
      }
      out.push(next);
    }
    return out;
  }

  /** Re-sync `sessionId` onto intents learned from the current snapshot before epoch rollover. */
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
}
