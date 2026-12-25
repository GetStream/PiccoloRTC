export * from "./index.ts";
export { BrowserNetworkWatcher } from "./network-browser.ts";
export { BrowserAudioAdapter, createToneSource } from "./audio-browser.ts";

import { BrowserAudioAdapter, createToneSource } from "./audio-browser.ts";
import { PiccoloCall, type PiccoloCallConfig } from "./call.ts";
import { BrowserNetworkWatcher } from "./network-browser.ts";
import { PiccoloPeer, type PiccoloPeerConfig } from "./peer.ts";
import { WebSocketConnector, type WebSocketConnectorOptions } from "./transports/websocket.ts";

export interface BrowserPeerConfig extends Omit<PiccoloPeerConfig, "connector">, WebSocketConnectorOptions {}

export function createBrowserPeer(config: BrowserPeerConfig): PiccoloPeer {
  const { wsPath, dialTimeoutMs, WebSocket, transformUrl, ...rest } = config;
  return new PiccoloPeer({
    ...rest,
    connector: new WebSocketConnector({
      ...(wsPath !== undefined ? { wsPath } : {}),
      ...(dialTimeoutMs !== undefined ? { dialTimeoutMs } : {}),
      ...(WebSocket !== undefined ? { WebSocket } : {}),
      ...(transformUrl !== undefined ? { transformUrl } : {}),
    }),
  });
}

export interface BrowserCallConfig
  extends Omit<PiccoloCallConfig, "connector" | "networkWatcher">,
    WebSocketConnectorOptions {
  /** Watch browser online/offline & visibility changes (default `true`). */
  watchNetwork?: boolean;
}

export function createBrowserCall(config: BrowserCallConfig): PiccoloCall {
  const { wsPath, dialTimeoutMs, WebSocket, transformUrl, watchNetwork = true, audio, ...rest } = config;
  return new PiccoloCall({
    ...rest,
    connector: new WebSocketConnector({
      ...(wsPath !== undefined ? { wsPath } : {}),
      ...(dialTimeoutMs !== undefined ? { dialTimeoutMs } : {}),
      ...(WebSocket !== undefined ? { WebSocket } : {}),
      ...(transformUrl !== undefined ? { transformUrl } : {}),
    }),
    audio: {
      ...audio,
      adapter: audio?.adapter ?? new BrowserAudioAdapter({ dtx: audio?.publishOptions?.dtx ?? audio?.dtx ?? false }),
      toneSource: audio?.toneSource ?? createToneSource,
    },
    ...(watchNetwork ? { networkWatcher: (client) => new BrowserNetworkWatcher(client) } : {}),
  });
}
