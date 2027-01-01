import { PiccoloError } from "./errors.ts";
import { WS_PATH } from "./types.ts";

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
    let httpsUrl: string | undefined;
    if (!isWsOnly) {
      u.protocol = "https:";
      httpsUrl = u.toString();
      u.protocol = "wss:";
    }
    return {
      hostPort: `${u.hostname}:${port}`,
      host: u.hostname.replace(/^\[|\]$/g, ""),
      wsUrl: u.toString(),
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
