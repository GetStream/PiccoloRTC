import { PiccoloError } from "../errors.ts";
import { parseConnectorTarget } from "../policy.ts";
import { MediaTunnelLink, type ReliableFrameChannel } from "../transport.ts";
import { TransportKind, WS_PATH, type Connector, type TransportLink } from "../types.ts";

export interface WebSocketLike {
  binaryType: string;
  readyState: number;
  bufferedAmount?: number;
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
  onerror: ((ev: unknown) => void) | null;
  onclose: ((ev: { code?: number; reason?: string }) => void) | null;
  send(data: Uint8Array | ArrayBuffer): void;
  close(code?: number, reason?: string): void;
}

export type WebSocketConstructor = new (url: string) => WebSocketLike;

export interface WebSocketConnectorOptions {
  wsPath?: string;
  dialTimeoutMs?: number;
  WebSocket?: WebSocketConstructor;
  transformUrl?: (target: string) => string;
}

const WS_OPEN = 1;
const MAX_WS_MEDIA_BUFFERED_BYTES = 64 * 1024;

/** Universal binary WebSocket connector for browsers and Node.js 22+. */
export class WebSocketConnector implements Connector {
  private readonly wsPath: string;
  private readonly dialTimeoutMs: number;
  private readonly wsCtor: WebSocketConstructor | undefined;
  private readonly transformUrl: ((target: string) => string) | undefined;

  constructor(options?: WebSocketConnectorOptions) {
    this.wsPath = options?.wsPath ?? WS_PATH;
    this.dialTimeoutMs = options?.dialTimeoutMs ?? 10_000;
    this.wsCtor = options?.WebSocket;
    this.transformUrl = options?.transformUrl;
  }

  async connect(target: string, signal: AbortSignal): Promise<TransportLink> {
    if (signal.aborted) {
      throw new PiccoloError("closed", "dial aborted");
    }
    const Ctor = this.wsCtor ?? (globalThis.WebSocket as unknown as WebSocketConstructor | undefined);
    if (!Ctor) {
      throw new PiccoloError("unavailable", "WebSocket is not available in this runtime");
    }
    const parsed = parseConnectorTarget(target, this.wsPath);
    const wsUrl = this.transformUrl ? this.transformUrl(parsed.wsUrl) : parsed.wsUrl;
    const ws = await this.openSocket(Ctor, wsUrl, signal);
    const channel: ReliableFrameChannel = {
      transport: TransportKind.Ws,
      onMessage: undefined,
      onClose: undefined,
      canSendMedia(): boolean {
        return ws.readyState === WS_OPEN && (ws.bufferedAmount ?? 0) <= MAX_WS_MEDIA_BUFFERED_BYTES;
      },
      send(frame: Uint8Array): Promise<void> {
        if (ws.readyState !== WS_OPEN) {
          return Promise.reject(new PiccoloError("closed", "websocket not open"));
        }
        try {
          ws.send(frame);
          return Promise.resolve();
        } catch (err) {
          return Promise.reject(err instanceof Error ? err : new PiccoloError("transport", String(err)));
        }
      },
      close(): void {
        try {
          ws.close(1000, "closed");
        } catch {
          // ignore close errors on already-closed socket
        }
      },
    };

    ws.onmessage = (ev) => {
      if (ev.data instanceof ArrayBuffer) {
        channel.onMessage?.(new Uint8Array(ev.data));
      } else if (ev.data instanceof Uint8Array) {
        channel.onMessage?.(ev.data);
      }
    };
    ws.onclose = (ev) => {
      const reason = ev.reason ? ` (${ev.reason})` : "";
      channel.onClose?.(new PiccoloError("transport", `websocket closed ${ev.code ?? 0}${reason}`));
    };
    ws.onerror = () => {
      channel.onClose?.(new PiccoloError("transport", "websocket error"));
    };

    return new MediaTunnelLink(channel);
  }

  private openSocket(
    Ctor: WebSocketConstructor,
    url: string,
    signal: AbortSignal,
  ): Promise<WebSocketLike> {
    return new Promise((resolve, reject) => {
      let settled = false;
      const ws = new Ctor(url);
      ws.binaryType = "arraybuffer";

      const cleanup = (): void => {
        clearTimeout(timer);
        signal.removeEventListener("abort", onAbort);
      };
      const fail = (err: Error): void => {
        if (settled) return;
        settled = true;
        cleanup();
        try {
          ws.close();
        } catch {
          // ignore
        }
        reject(err);
      };
      const onAbort = (): void => fail(new PiccoloError("closed", "dial aborted"));
      const timer = setTimeout(
        () => fail(new PiccoloError("timeout", `websocket dial timed out after ${this.dialTimeoutMs}ms`)),
        this.dialTimeoutMs,
      );
      signal.addEventListener("abort", onAbort, { once: true });

      ws.onopen = () => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(ws);
      };
      ws.onerror = () => fail(new PiccoloError("transport", `websocket dial failed for ${url}`));
      ws.onclose = (ev) =>
        fail(new PiccoloError("transport", `websocket closed during dial (${ev.code ?? 0})`));
    });
  }
}
