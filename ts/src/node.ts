export * from "./index.ts";
export { NodeConnector, type NodeConnectorOptions } from "./transports/node-tcp.ts";

import { PiccoloPeer, type PiccoloPeerConfig } from "./peer.ts";
import { NodeConnector, type NodeConnectorOptions } from "./transports/node-tcp.ts";

export interface NodePeerConfig extends Omit<PiccoloPeerConfig, "connector">, NodeConnectorOptions {}

export function createNodePeer(config: NodePeerConfig): PiccoloPeer {
  const { transportMode, ca, serverName, wsPath, dialTimeoutMs, ...rest } = config;
  return new PiccoloPeer({
    ...rest,
    connector: new NodeConnector({
      ...(transportMode !== undefined ? { transportMode } : {}),
      ...(ca !== undefined ? { ca } : {}),
      ...(serverName !== undefined ? { serverName } : {}),
      ...(wsPath !== undefined ? { wsPath } : {}),
      ...(dialTimeoutMs !== undefined ? { dialTimeoutMs } : {}),
    }),
  });
}
