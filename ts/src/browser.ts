export * from "./index.ts";
export { BrowserNetworkWatcher } from "./network-browser.ts";

import { PiccoloPeer, type PiccoloPeerConfig } from "./peer.ts";
import { WebSocketConnector, type WebSocketConnectorOptions } from "./transports/websocket.ts";

export interface BrowserPeerConfig extends Omit<PiccoloPeerConfig, "connector">, WebSocketConnectorOptions {}

export function createBrowserPeer(config: BrowserPeerConfig): PiccoloPeer {
  const { wsPath, dialTimeoutMs, WebSocket, ...rest } = config;
  return new PiccoloPeer({
    ...rest,
    connector: new WebSocketConnector({
      ...(wsPath !== undefined ? { wsPath } : {}),
      ...(dialTimeoutMs !== undefined ? { dialTimeoutMs } : {}),
      ...(WebSocket !== undefined ? { WebSocket } : {}),
    }),
  });
}
