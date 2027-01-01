export * from "./index.ts";
export { BrowserNetworkWatcher } from "./network-browser.ts";
export { BrowserAudioAdapter, createToneSource, type BrowserAudioAdapterOptions } from "./audio-browser.ts";
export {
  loadMediaWasm,
  WasmJitterBuffer,
  WasmLevelTracker,
  type MediaWasm,
} from "./wasm-media.ts";

import { BrowserAudioAdapter, createToneSource, type BrowserAudioAdapterOptions } from "./audio-browser.ts";
import { PiccoloCall, type PiccoloCallConfig } from "./call.ts";
import { PiccoloError } from "./errors.ts";
import { BrowserNetworkWatcher } from "./network-browser.ts";
import { PiccoloPeer, type PiccoloPeerConfig } from "./peer.ts";
import { parseConnectorTarget } from "./policy.ts";
import { WebSocketConnector, type WebSocketConnectorOptions } from "./transports/websocket.ts";
import {
  WebTransportConnector,
  type WebTransportCertificateHash,
  type WebTransportConstructor,
} from "./transports/webtransport.ts";
import { TransportMode, WS_PATH, type Connector, type TransportLink } from "./types.ts";

/** Drops unset keys, as `exactOptionalPropertyTypes` rejects an explicit `undefined`. */
function definedOptions<T extends object>(opts: {
  [K in keyof T]-?: T[K] | undefined;
}): T {
  return Object.fromEntries(Object.entries(opts).filter(([, v]) => v !== undefined)) as T;
}

export interface BrowserConnectorOptions extends WebSocketConnectorOptions {
  /** Prefer HTTP/3 WebTransport datagrams and fall back to WSS (`"auto"`, default). */
  transportMode?: TransportMode;
  /** Override `globalThis.WebTransport` (useful in tests). */
  WebTransport?: WebTransportConstructor;
  /** Timeout for WebTransport dial attempts in `"auto"`/`"quic"` mode (default 2500 ms). */
  quicTimeoutMs?: number;
  /** Optional TLS leaf cert SHA-256 hashes for dev/self-signed WebTransport endpoints. */
  serverCertificateHashes?: WebTransportCertificateHash[];
}

/** Browser connector supporting WebTransport datagrams with automatic WebSocket fallback. */
export class BrowserConnector implements Connector {
  private readonly mode: TransportMode;
  private readonly wsPath: string;
  private readonly ws: WebSocketConnector;
  private readonly wt: WebTransportConnector;
  private readonly hasWt: boolean;

  constructor(options?: BrowserConnectorOptions) {
    this.mode = options?.transportMode ?? TransportMode.Auto;
    this.wsPath = options?.wsPath ?? WS_PATH;
    this.ws = new WebSocketConnector(
      definedOptions({
        wsPath: options?.wsPath,
        dialTimeoutMs: options?.dialTimeoutMs,
        WebSocket: options?.WebSocket,
        transformUrl: options?.transformUrl,
      }),
    );
    this.wt = new WebTransportConnector(
      definedOptions({
        wsPath: options?.wsPath,
        dialTimeoutMs: options?.quicTimeoutMs,
        WebTransport: options?.WebTransport,
        serverCertificateHashes: options?.serverCertificateHashes,
        transformUrl: options?.transformUrl,
      }),
    );
    this.hasWt = Boolean(
      options?.WebTransport ??
        (options?.WebSocket
          ? undefined
          : (globalThis as unknown as { WebTransport?: WebTransportConstructor }).WebTransport),
    );
  }

  async connect(target: string, signal: AbortSignal): Promise<TransportLink> {
    if (signal.aborted) throw new PiccoloError("closed", "dial aborted");
    if (this.mode === TransportMode.Tcp) {
      throw new PiccoloError("invalid_argument", "TransportMode.Tcp is not supported in browser");
    }
    const parsed = parseConnectorTarget(target, this.wsPath);
    if (this.mode === TransportMode.Quic) {
      if (parsed.wsOnly) {
        throw new PiccoloError("invalid_argument", `TransportMode.Quic requires TLS target: "${target}"`);
      }
      return this.wt.connect(target, signal);
    }
    if (this.mode === TransportMode.Ws || parsed.wsOnly || !this.hasWt) {
      return this.ws.connect(target, signal);
    }
    try {
      return await this.wt.connect(target, signal);
    } catch (err) {
      if (signal.aborted) throw new PiccoloError("closed", "dial aborted");
      if (err instanceof PiccoloError && err.code === "invalid_argument") throw err;
      return this.ws.connect(target, signal);
    }
  }
}

function splitConnectorOptions<T extends BrowserConnectorOptions>(config: T) {
  const {
    wsPath,
    dialTimeoutMs,
    WebSocket,
    transformUrl,
    transportMode,
    WebTransport,
    quicTimeoutMs,
    serverCertificateHashes,
    ...rest
  } = config;
  const connector = new BrowserConnector(
    definedOptions({
      wsPath,
      dialTimeoutMs,
      WebSocket,
      transformUrl,
      transportMode,
      WebTransport,
      quicTimeoutMs,
      serverCertificateHashes,
    }),
  );
  return { connector, rest };
}

export interface BrowserPeerConfig
  extends Omit<PiccoloPeerConfig, "connector">,
    BrowserConnectorOptions {}

export function createBrowserPeer(config: BrowserPeerConfig): PiccoloPeer {
  const { connector, rest } = splitConnectorOptions(config);
  return new PiccoloPeer({ ...rest, connector });
}

export interface BrowserCallConfig
  extends Omit<PiccoloCallConfig, "connector" | "networkWatcher" | "wasm">,
    BrowserConnectorOptions {
  /** Watch browser online/offline & visibility changes (default `true`). */
  watchNetwork?: boolean;
  /** Optional custom `media-web` WASM module/bytes, or `false` to disable WASM DSP. */
  wasm?: BrowserAudioAdapterOptions["wasm"];
}

export function createBrowserCall(config: BrowserCallConfig): PiccoloCall {
  const { connector, rest: withoutConnector } = splitConnectorOptions(config);
  const { watchNetwork = true, wasm, audio, ...rest } = withoutConnector;
  return new PiccoloCall({
    ...rest,
    ...(wasm ? { wasm } : {}),
    connector,
    audio: {
      ...audio,
      adapter:
        audio?.adapter ??
        new BrowserAudioAdapter({
          dtx: audio?.publishOptions?.dtx ?? audio?.dtx ?? false,
          ...(wasm !== undefined ? { wasm } : {}),
        }),
      toneSource: audio?.toneSource ?? createToneSource,
    },
    ...(watchNetwork ? { networkWatcher: (client) => new BrowserNetworkWatcher(client) } : {}),
  });
}
