import { Buffer } from "node:buffer";
import { createHash, randomBytes } from "node:crypto";
import tls from "node:tls";
import { PiccoloError } from "../errors.ts";
import { parseConnectorTarget } from "../policy.ts";
import { MediaTunnelLink, type ReliableFrameChannel } from "../transport.ts";
import {
  ALPN,
  MAX_MESSAGE_BYTES,
  TransportKind,
  TransportMode,
  WS_PATH,
  type Connector,
  type TransportLink,
} from "../types.ts";
import { encodeVarintFrame, VarintFrameReader } from "../wire.ts";

const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_WS_PING_PONG_PER_SEC = 16;
const MAX_WS_UPGRADE_HEADER_BYTES = 16 * 1024;
const MAX_WS_CONTINUATION_FRAMES = 64;

export interface NodeConnectorOptions {
  /** `"auto"` tries TLS/TCP (`ALPN: stream-sfu-v2`) then pinned-CA binary WSS (`/signal/v2`). */
  transportMode?: TransportMode;
  /** Optional pinned CA certificate(s) as PEM string/Buffer or raw DER Uint8Array. */
  ca?: string | Uint8Array | ReadonlyArray<string | Uint8Array>;
  /** Override TLS SNI servername (defaults to target host). */
  serverName?: string;
  wsPath?: string;
  dialTimeoutMs?: number;
}

function normalizeCa(
  ca: string | Uint8Array | ReadonlyArray<string | Uint8Array> | undefined,
): string | Buffer | Array<string | Buffer> | undefined {
  if (ca === undefined) return undefined;
  const one = (entry: string | Uint8Array): string | Buffer => {
    if (typeof entry === "string") return entry;
    const buf = Buffer.from(entry.buffer, entry.byteOffset, entry.byteLength);
    // Node `tls.connect` expects PEM rather than raw DER bytes.
    if (buf[0] === 0x30) {
      const b64 = buf.toString("base64").replace(/(.{64})/g, "$1\n");
      return `-----BEGIN CERTIFICATE-----\n${b64}\n-----END CERTIFICATE-----\n`;
    }
    return buf;
  };
  return Array.isArray(ca) ? ca.map(one) : one(ca as string | Uint8Array);
}

interface DialedTls {
  socket: tls.TLSSocket;
  takeError(): Error | undefined;
  isClosed(): boolean;
  detach(): void;
}

function connectTls(
  host: string,
  port: number,
  alpn: string[],
  serverName: string,
  ca: string | Buffer | Array<string | Buffer> | undefined,
  timeoutMs: number,
  signal: AbortSignal,
): Promise<DialedTls> {
  if (signal.aborted) {
    return Promise.reject(new PiccoloError("closed", "dial aborted"));
  }
  return new Promise((resolve, reject) => {
    let settled = false;
    let earlyErr: Error | undefined;
    let earlyClosed = false;
    const opts: tls.ConnectionOptions = {
      host,
      port,
      servername: serverName,
      ALPNProtocols: alpn,
      minVersion: "TLSv1.3",
      rejectUnauthorized: true,
      ...(ca !== undefined ? { ca } : {}),
    };
    const socket = tls.connect(opts);
    socket.setNoDelay(true);

    const onEarlyErr = (err: Error): void => {
      earlyErr ??= new PiccoloError("transport", err.message, { cause: err });
    };
    const onEarlyClose = (): void => {
      earlyClosed = true;
    };
    const detach = (): void => {
      socket.removeListener("error", onEarlyErr);
      socket.removeListener("close", onEarlyClose);
    };
    const cleanup = (): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
      socket.removeListener("secureConnect", onSecure);
      socket.removeListener("error", onErr);
    };
    const fail = (err: Error): void => {
      if (settled) return;
      settled = true;
      cleanup();
      detach();
      socket.destroy();
      reject(err);
    };
    const onAbort = (): void => fail(new PiccoloError("closed", "dial aborted"));
    const onErr = (err: Error): void => fail(new PiccoloError("transport", err.message, { cause: err }));
    const onSecure = (): void => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.on("error", onEarlyErr);
      socket.once("close", onEarlyClose);
      resolve({
        socket,
        takeError: () => earlyErr,
        isClosed: () => earlyClosed || socket.destroyed,
        detach,
      });
    };
    const timer = setTimeout(
      () => fail(new PiccoloError("timeout", `TLS dial timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
    signal.addEventListener("abort", onAbort, { once: true });
    socket.once("secureConnect", onSecure);
    socket.once("error", onErr);
  });
}

function writeAll(socket: tls.TLSSocket, data: Uint8Array): Promise<void> {
  return new Promise((resolve, reject) => {
    if (socket.destroyed || !socket.writable) {
      reject(new PiccoloError("closed", "socket not writable"));
      return;
    }
    socket.write(data, (err) => {
      if (err) reject(new PiccoloError("transport", err.message, { cause: err }));
      else resolve();
    });
  });
}

function encodeClientWsFrame(opcode: number, payload: Uint8Array): Uint8Array {
  const mask = randomBytes(4);
  const len = payload.length;
  let hdrLen = 2;
  if (len >= 126 && len <= 0xffff) hdrLen = 4;
  else if (len > 0xffff) hdrLen = 10;

  const out = new Uint8Array(hdrLen + 4 + len);
  out[0] = 0x80 | (opcode & 0x0f);
  if (len < 126) {
    out[1] = 0x80 | len;
  } else if (len <= 0xffff) {
    out[1] = 0x80 | 126;
    out[2] = (len >>> 8) & 0xff;
    out[3] = len & 0xff;
  } else {
    out[1] = 0x80 | 127;
    const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
    view.setBigUint64(2, BigInt(len), false);
  }
  out.set(mask, hdrLen);
  const bodyOff = hdrLen + 4;
  for (let i = 0; i < len; i++) {
    out[bodyOff + i] = payload[i]! ^ mask[i & 3]!;
  }
  return out;
}

class WsFrameDecoder {
  private static readonly MAX_BUF = 2 * (MAX_MESSAGE_BYTES + 14);
  private buf: Buffer = Buffer.alloc(0);

  push(chunk: Buffer): void {
    if (chunk.length === 0) return;
    if (this.buf.length + chunk.length > WsFrameDecoder.MAX_BUF) {
      throw new PiccoloError("protocol", `ws buffer exceeded ${WsFrameDecoder.MAX_BUF} bytes`);
    }
    this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]);
  }

  next(): { fin: boolean; opcode: number; payload: Uint8Array } | undefined {
    if (this.buf.length < 2) return undefined;
    const b0 = this.buf[0]!;
    const b1 = this.buf[1]!;
    if ((b0 & 0x70) !== 0) {
      throw new PiccoloError("protocol", "ws frame has non-zero reserved bits");
    }
    const fin = (b0 & 0x80) !== 0;
    const opcode = b0 & 0x0f;
    if (opcode >= 8 && !fin) throw new PiccoloError("protocol", "fragmented ws control frame");
    const masked = (b1 & 0x80) !== 0;
    if (masked) {
      throw new PiccoloError("protocol", "server ws frame must not be masked");
    }
    let len = b1 & 0x7f;
    let off = 2;

    if (len === 126) {
      if (this.buf.length < 4) return undefined;
      len = this.buf.readUInt16BE(2);
      off = 4;
    } else if (len === 127) {
      if (this.buf.length < 10) return undefined;
      const big = this.buf.readBigUInt64BE(2);
      if (big > BigInt(MAX_MESSAGE_BYTES)) {
        throw new PiccoloError("protocol", `ws frame length ${big} exceeds limit`);
      }
      len = Number(big);
      off = 10;
    }
    if (len > MAX_MESSAGE_BYTES) {
      throw new PiccoloError("protocol", `ws frame length ${len} exceeds limit`);
    }
    if (opcode >= 0x8 && len > 125) {
      throw new PiccoloError("protocol", `ws control frame length ${len} exceeds 125`);
    }
    const total = off + len;
    if (this.buf.length < total) return undefined;

    const payload = new Uint8Array(this.buf.subarray(off, off + len));
    if (total === this.buf.length) {
      this.buf = Buffer.alloc(0);
    } else {
      const rest = this.buf.subarray(total);
      this.buf = this.buf.buffer.byteLength > 64 * 1024 ? Buffer.from(rest) : rest;
    }
    return { fin, opcode, payload };
  }
}

/**
 * Node.js TLS 1.3 connector supporting:
 * - TLS/TCP (`ALPN: stream-sfu-v2`) with LEB128 varint framing + media tunnel
 * - Pinned-CA RFC 6455 binary WSS (`/signal/v2`) + media tunnel
 * - Strict `rejectUnauthorized: true` and optional PEM/DER CA pinning
 */
export class NodeConnector implements Connector {
  private readonly mode: TransportMode;
  private readonly ca: string | Buffer | Array<string | Buffer> | undefined;
  private readonly serverNameOverride: string | undefined;
  private readonly wsPath: string;
  private readonly dialTimeoutMs: number;

  constructor(options?: NodeConnectorOptions) {
    this.mode = options?.transportMode ?? TransportMode.Auto;
    this.ca = normalizeCa(options?.ca);
    this.serverNameOverride = options?.serverName;
    this.wsPath = options?.wsPath ?? WS_PATH;
    this.dialTimeoutMs = options?.dialTimeoutMs ?? 10_000;
  }

  async connect(target: string, signal: AbortSignal): Promise<TransportLink> {
    const parsed = parseConnectorTarget(target, this.wsPath);
    const serverName = this.serverNameOverride ?? parsed.host;
    const colon = parsed.hostPort.lastIndexOf(":");
    const port = Number(parsed.hostPort.slice(colon + 1));

    if (parsed.wsOnly || target.toLowerCase().startsWith("https://")) {
      throw new PiccoloError("invalid_argument", `unsupported target scheme in NodeConnector: "${target}"`);
    }
    if (target.toLowerCase().startsWith("wss://") || this.mode === TransportMode.Ws) {
      return this.dialWss(parsed.host, port, parsed.wsUrl, serverName, signal);
    }
    if (this.mode === TransportMode.Tcp) {
      return this.dialTcp(parsed.host, port, serverName, signal);
    }
    try {
      return await this.dialTcp(parsed.host, port, serverName, signal);
    } catch (err) {
      if (signal.aborted) throw err;
      return this.dialWss(parsed.host, port, parsed.wsUrl, serverName, signal);
    }
  }

  private async dialTcp(
    host: string,
    port: number,
    serverName: string,
    signal: AbortSignal,
  ): Promise<TransportLink> {
    const dialed = await connectTls(host, port, [ALPN], serverName, this.ca, this.dialTimeoutMs, signal);
    const { socket } = dialed;
    if (dialed.isClosed()) {
      const earlyErr = dialed.takeError();
      dialed.detach();
      socket.destroy();
      throw earlyErr ?? new PiccoloError("transport", "socket closed after TLS handshake");
    }
    if (socket.alpnProtocol !== ALPN) {
      dialed.detach();
      socket.destroy();
      throw new PiccoloError("protocol", `unexpected ALPN "${socket.alpnProtocol}"`);
    }
    const reader = new VarintFrameReader(MAX_MESSAGE_BYTES);
    let closed = false;
    const emitClose = (err?: Error): void => {
      if (closed) return;
      closed = true;
      channel.onClose?.(err);
    };
    const channel: ReliableFrameChannel = {
      transport: TransportKind.Tcp,
      onMessage: undefined,
      onClose: undefined,
      send(frame: Uint8Array): Promise<void> {
        return writeAll(socket, encodeVarintFrame(frame, MAX_MESSAGE_BYTES));
      },
      close(): void {
        if (closed) return;
        closed = true;
        if (!socket.destroyed) {
          if (socket.writable) {
            socket.end();
            const timer = setTimeout(() => socket.destroy(), 250);
            timer.unref?.();
            socket.once("close", () => clearTimeout(timer));
          } else {
            socket.destroy();
          }
        }
      },
    };
    const link = new MediaTunnelLink(channel);
    socket.on("data", (chunk: Buffer) => {
      try {
        reader.push(chunk);
        while (true) {
          const frame = reader.nextFrame();
          if (!frame) break;
          channel.onMessage?.(frame);
        }
      } catch (err) {
        const e = err instanceof Error ? err : new PiccoloError("protocol", String(err));
        socket.destroy();
        emitClose(e);
      }
    });
    socket.on("error", (err) => emitClose(new PiccoloError("transport", err.message, { cause: err })));
    socket.on("close", () => emitClose());
    dialed.detach();
    return link;
  }

  private async dialWss(
    host: string,
    port: number,
    wsUrl: string,
    serverName: string,
    signal: AbortSignal,
  ): Promise<TransportLink> {
    const u = new URL(wsUrl);
    const path = `${u.pathname}${u.search}`;
    const dialed = await connectTls(
      host,
      port,
      ["http/1.1"],
      serverName,
      this.ca,
      this.dialTimeoutMs,
      signal,
    );
    const { socket } = dialed;
    if (dialed.isClosed()) {
      const earlyErr = dialed.takeError();
      dialed.detach();
      socket.destroy();
      throw earlyErr ?? new PiccoloError("transport", "socket closed after TLS handshake");
    }
    const wsKey = randomBytes(16).toString("base64");
    const expectedAccept = createHash("sha1").update(wsKey + WS_GUID).digest("base64");
    const req =
      `GET ${path} HTTP/1.1\r\n` +
      `Host: ${u.host}\r\n` +
      `Upgrade: websocket\r\n` +
      `Connection: Upgrade\r\n` +
      `Sec-WebSocket-Key: ${wsKey}\r\n` +
      `Sec-WebSocket-Version: 13\r\n\r\n`;

    let postErr: Error | undefined;
    let postClosed = false;
    const onPostErr = (err: Error): void => {
      postErr ??= new PiccoloError("transport", err.message, { cause: err });
    };
    const onPostClose = (): void => {
      postClosed = true;
    };
    const detachPost = (): void => {
      socket.removeListener("error", onPostErr);
      socket.removeListener("close", onPostClose);
    };

    const leftover = await new Promise<Buffer>((resolve, reject) => {
      let headerBuf: Buffer = Buffer.alloc(0);
      let settled = false;
      const fail = (err: Error): void => {
        if (settled) return;
        settled = true;
        cleanup();
        detachPost();
        socket.destroy();
        reject(err);
      };
      const onData = (chunk: Buffer): void => {
        if (headerBuf.length + chunk.length > MAX_WS_UPGRADE_HEADER_BYTES) {
          const tailStart = Math.max(0, headerBuf.length - 3);
          const scanChunk = Math.max(0, MAX_WS_UPGRADE_HEADER_BYTES - headerBuf.length);
          const probe = Buffer.concat([
            headerBuf.subarray(tailStart),
            chunk.subarray(0, scanChunk),
          ]);
          const relIdx = probe.indexOf("\r\n\r\n");
          if (relIdx < 0 || tailStart + relIdx + 4 > MAX_WS_UPGRADE_HEADER_BYTES) {
            fail(new PiccoloError("protocol", "websocket upgrade header too large"));
            return;
          }
        }
        headerBuf = headerBuf.length === 0 ? chunk : Buffer.concat([headerBuf, chunk]);
        const idx = headerBuf.indexOf("\r\n\r\n");
        if ((idx < 0 ? headerBuf.length : idx + 4) > MAX_WS_UPGRADE_HEADER_BYTES) {
          fail(new PiccoloError("protocol", "websocket upgrade header too large"));
          return;
        }
        if (idx < 0) return;
        const rawHdr = headerBuf.subarray(0, idx).toString("latin1");
        const rest = headerBuf.subarray(idx + 4);
        const lines = rawHdr.split("\r\n");
        if (!/^HTTP\/1\.1 101\b/.test(lines[0] ?? "")) {
          fail(new PiccoloError("transport", `websocket upgrade rejected: ${lines[0] ?? ""}`));
          return;
        }
        const headers = new Map<string, string>();
        for (let i = 1; i < lines.length; i++) {
          const line = lines[i]!;
          const c = line.indexOf(":");
          if (c > 0) {
            headers.set(line.slice(0, c).trim().toLowerCase(), line.slice(c + 1).trim());
          }
        }
        if (
          headers.get("upgrade")?.toLowerCase() !== "websocket" ||
          !headers.get("connection")?.toLowerCase().split(",").some((v) => v.trim() === "upgrade") ||
          headers.get("sec-websocket-accept") !== expectedAccept
        ) {
          fail(new PiccoloError("protocol", "invalid WebSocket upgrade response headers"));
          return;
        }
        settled = true;
        cleanup();
        socket.pause();
        socket.on("error", onPostErr);
        socket.once("close", onPostClose);
        resolve(rest);
      };
      const onErr = (err: Error): void => fail(new PiccoloError("transport", err.message, { cause: err }));
      const onClose = (): void => fail(new PiccoloError("transport", "socket closed during ws upgrade"));
      const onAbort = (): void => fail(new PiccoloError("closed", "dial aborted"));
      const timer = setTimeout(
        () => fail(new PiccoloError("timeout", "websocket upgrade timed out")),
        this.dialTimeoutMs,
      );
      const cleanup = (): void => {
        clearTimeout(timer);
        signal.removeEventListener("abort", onAbort);
        socket.removeListener("data", onData);
        socket.removeListener("error", onErr);
        socket.removeListener("close", onClose);
      };
      signal.addEventListener("abort", onAbort, { once: true });
      socket.on("data", onData);
      socket.once("error", onErr);
      socket.once("close", onClose);
      dialed.detach();
      socket.write(req);
    });
    if (postClosed || socket.destroyed) {
      detachPost();
      socket.destroy();
      throw postErr ?? new PiccoloError("transport", "socket closed after ws upgrade");
    }

    const decoder = new WsFrameDecoder();
    let partial: Uint8Array | undefined;
    let used = 0;
    let fragCount = 0;
    let closed = false;
    let ctrlWindowStart = Date.now();
    let ctrlWindowCount = 0;
    const emitClose = (err?: Error): void => {
      if (closed) return;
      closed = true;
      channel.onClose?.(err);
    };
    const channel: ReliableFrameChannel = {
      transport: TransportKind.Ws,
      onMessage: undefined,
      onClose: undefined,
      send(frame: Uint8Array): Promise<void> {
        return writeAll(socket, encodeClientWsFrame(0x2, frame));
      },
      close(): void {
        if (closed) return;
        closed = true;
        if (!socket.destroyed) {
          if (socket.writable) {
            socket.write(encodeClientWsFrame(0x8, new Uint8Array([0x03, 0xe8])), () => {});
            socket.end();
            const timer = setTimeout(() => socket.destroy(), 250);
            timer.unref?.();
            socket.once("close", () => clearTimeout(timer));
          } else {
            socket.destroy();
          }
        }
      },
    };
    const link = new MediaTunnelLink(channel);
    const handleChunk = (chunk: Buffer): void => {
      if (closed) return;
      try {
        decoder.push(chunk);
        while (!closed) {
          const f = decoder.next();
          if (!f) break;
          if (f.opcode === 2 || f.opcode === 0) {
            if ((f.opcode === 0) !== !!partial) {
              throw new PiccoloError("protocol", "invalid ws continuation sequence");
            }
            if (!partial && f.fin) {
              channel.onMessage?.(f.payload);
              continue;
            }
            if (f.opcode === 0) {
              fragCount++;
              if (fragCount > MAX_WS_CONTINUATION_FRAMES) {
                throw new PiccoloError("protocol", "ws continuation fragment limit exceeded");
              }
            } else {
              fragCount = 0;
            }
            partial ??= new Uint8Array(MAX_MESSAGE_BYTES);
            if (used + f.payload.length > partial.length) {
              throw new PiccoloError("protocol", "ws message exceeds limit");
            }
            partial.set(f.payload, used);
            used += f.payload.length;
            if (f.fin) {
              channel.onMessage?.(partial.slice(0, used));
              partial = undefined;
              used = 0;
              fragCount = 0;
            }
          } else if (f.opcode === 0x9 || f.opcode === 0xa) {
            const now = Date.now();
            if (now < ctrlWindowStart || now - ctrlWindowStart >= 1_000) {
              ctrlWindowStart = now;
              ctrlWindowCount = 0;
            }
            if (++ctrlWindowCount > MAX_WS_PING_PONG_PER_SEC) {
              throw new PiccoloError("protocol", "ws ping/pong rate limit exceeded");
            }
            if (f.opcode === 0x9 && !socket.destroyed && socket.writable) {
              socket.write(encodeClientWsFrame(0xa, f.payload), () => {});
            }
          } else if (f.opcode === 0x8) {
            socket.end();
            emitClose();
            return;
          } else {
            throw new PiccoloError("protocol", "unsupported ws opcode");
          }
        }
      } catch (err) {
        const e = err instanceof Error ? err : new PiccoloError("protocol", String(err));
        socket.destroy();
        emitClose(e);
      }
    };
    socket.on("error", (err) => emitClose(new PiccoloError("transport", err.message, { cause: err })));
    socket.on("close", () => emitClose());
    detachPost();
    if (leftover.length > 0) handleChunk(leftover);
    if (!closed && !socket.destroyed) {
      socket.on("data", handleChunk);
      socket.resume();
    }
    return link;
  }
}
