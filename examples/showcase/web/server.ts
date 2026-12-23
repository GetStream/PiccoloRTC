import { Buffer } from "node:buffer";
import { createHash, randomBytes } from "node:crypto";
import fs from "node:fs";
import http, { type IncomingMessage, type ServerResponse } from "node:http";
import { stripTypeScriptTypes } from "node:module";
import type { Duplex } from "node:stream";
import tls from "node:tls";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, "../../..");
const tsSrcDir = path.join(repoRoot, "ts", "src");
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_WS_FRAME = 128 * 1024;

function derToPem(der: Uint8Array): string {
  const b64 = Buffer.from(der).toString("base64").replace(/(.{64})/g, "$1\n");
  return `-----BEGIN CERTIFICATE-----\n${b64}\n-----END CERTIFICATE-----\n`;
}

function encodeWsFrame(opcode: number, payload: Uint8Array, masked: boolean): Buffer {
  const len = payload.length;
  let hdrLen = 2;
  if (len >= 126 && len <= 0xffff) hdrLen = 4;
  else if (len > 0xffff) hdrLen = 10;
  const maskLen = masked ? 4 : 0;
  const out = Buffer.allocUnsafe(hdrLen + maskLen + len);
  out[0] = 0x80 | (opcode & 0x0f);
  if (len < 126) {
    out[1] = (masked ? 0x80 : 0) | len;
  } else if (len <= 0xffff) {
    out[1] = (masked ? 0x80 : 0) | 126;
    out.writeUInt16BE(len, 2);
  } else {
    out[1] = (masked ? 0x80 : 0) | 127;
    out.writeBigUInt64BE(BigInt(len), 2);
  }
  if (masked) {
    const mask = randomBytes(4);
    mask.copy(out, hdrLen);
    for (let i = 0; i < len; i++) {
      out[hdrLen + 4 + i] = payload[i]! ^ mask[i & 3]!;
    }
  } else {
    Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength).copy(out, hdrLen);
  }
  return out;
}

class WsParser {
  private buf = Buffer.alloc(0);

  push(chunk: Buffer): void {
    this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]);
  }

  next(): { opcode: number; payload: Buffer } | undefined {
    if (this.buf.length < 2) return undefined;
    const b0 = this.buf[0]!;
    const b1 = this.buf[1]!;
    const opcode = b0 & 0x0f;
    const masked = (b1 & 0x80) !== 0;
    let len = b1 & 0x7f;
    let off = 2;
    if (len === 126) {
      if (this.buf.length < 4) return undefined;
      len = this.buf.readUInt16BE(2);
      off = 4;
    } else if (len === 127) {
      if (this.buf.length < 10) return undefined;
      const big = this.buf.readBigUInt64BE(2);
      if (big > BigInt(MAX_WS_FRAME)) throw new Error("ws frame too large");
      len = Number(big);
      off = 10;
    }
    if (len > MAX_WS_FRAME) throw new Error("ws frame too large");
    if (opcode >= 0x8 && len > 125) throw new Error("ws control frame too large");
    const maskLen = masked ? 4 : 0;
    if (this.buf.length < off + maskLen + len) return undefined;

    let payload: Buffer;
    if (masked) {
      const m = this.buf.subarray(off, off + 4);
      payload = Buffer.allocUnsafe(len);
      for (let i = 0; i < len; i++) {
        payload[i] = this.buf[off + 4 + i]! ^ m[i & 3]!;
      }
    } else {
      payload = Buffer.from(this.buf.subarray(off, off + len));
    }
    const total = off + maskLen + len;
    this.buf = total === this.buf.length ? Buffer.alloc(0) : this.buf.subarray(total);
    return { opcode, payload };
  }
}

function normalizeUpstreamTarget(raw: string): { host: string; port: number; path: string } {
  if (raw.startsWith("wss://")) {
    const u = new URL(raw);
    return {
      host: u.hostname,
      port: Number(u.port || "443"),
      path: `${u.pathname}${u.search}`,
    };
  }
  const colon = raw.lastIndexOf(":");
  if (colon <= 0) throw new Error(`invalid target: ${raw}`);
  const host = raw.slice(0, colon).replace(/^\[|\]$/g, "");
  const port = Number(raw.slice(colon + 1));
  if (!Number.isInteger(port) || port < 1 || port > 65_535) {
    throw new Error(`invalid target port: ${raw}`);
  }
  return { host, port, path: "/signal/v2" };
}

function isLocalhost(host: string): boolean {
  return host === "127.0.0.1" || host === "localhost" || host === "::1";
}

function serveTypeScript(res: ServerResponse, filePath: string): void {
  const src = fs.readFileSync(filePath, "utf8");
  const stripped = stripTypeScriptTypes(src, { mode: "strip", sourceUrl: path.basename(filePath) });
  res.writeHead(200, {
    "Content-Type": "text/javascript; charset=utf-8",
    "Cache-Control": "no-store",
  });
  res.end(stripped);
}

const MAX_PROXY_BODY_BYTES = 64 * 1024;

function isAllowedOrigin(req: IncomingMessage, bindHost: string): boolean {
  const origin = req.headers.origin;
  if (!origin) return true;
  const port = req.socket.localPort;
  if (!port) return false;
  return (
    origin === `http://${bindHost}:${port}` ||
    origin === `http://localhost:${port}` ||
    origin === `http://127.0.0.1:${port}`
  );
}

async function proxyApi(controlUrl: string, req: IncomingMessage, res: ServerResponse, subPath: string): Promise<void> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const c of req) {
    const buf = Buffer.from(c);
    total += buf.length;
    if (total > MAX_PROXY_BODY_BYTES) {
      res.writeHead(413, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify({ error: "request body too large" }));
      return;
    }
    chunks.push(buf);
  }
  const body = chunks.length > 0 ? Buffer.concat(chunks) : undefined;
  const upstream = await fetch(`${controlUrl}${subPath}`, {
    method: req.method ?? "GET",
    headers: req.headers["content-type"] ? { "Content-Type": String(req.headers["content-type"]) } : undefined,
    ...(body !== undefined && req.method !== "GET" && req.method !== "HEAD" ? { body } : {}),
  });
  const buf = Buffer.from(await upstream.arrayBuffer());
  res.writeHead(upstream.status, {
    "Content-Type": upstream.headers.get("content-type") ?? "application/json",
    "Cache-Control": "no-store",
  });
  res.end(buf);
}

export interface WebShowcaseServer {
  url: string;
  port: number;
  close: () => Promise<void>;
}

export async function startWebShowcaseServer(options: {
  port?: number;
  host?: string;
  controlUrl: string;
}): Promise<WebShowcaseServer> {
  const host = options.host ?? "127.0.0.1";
  const controlUrl = options.controlUrl.replace(/\/$/, "");
  let allowedTargets = new Set<string>();
  const refreshAllowedTargets = async (): Promise<Set<string>> => {
    const resp = await fetch(`${controlUrl}/status`);
    if (!resp.ok) throw new Error(`GET /status failed (${resp.status})`);
    const body = (await resp.json()) as { nodes?: Array<{ addr?: string; wss_url?: string }> };
    const next = new Set<string>();
    for (const n of body.nodes ?? []) {
      if (n.addr) next.add(n.addr);
      if (n.wss_url) {
        try {
          const u = new URL(n.wss_url);
          next.add(`${u.hostname}:${u.port || "443"}`);
        } catch {
          // ignore malformed wss_url
        }
      }
    }
    allowedTargets = next;
    return next;
  };
  const getCaPem = async (): Promise<string> => {
    const resp = await fetch(`${controlUrl}/ca.der`);
    if (!resp.ok) throw new Error(`GET /ca.der failed (${resp.status})`);
    return derToPem(new Uint8Array(await resp.arrayBuffer()));
  };

  const server = http.createServer((req, res) => {
    const reqUrl = new URL(req.url ?? "/", `http://${host}`);
    const p = reqUrl.pathname;

    if (p.startsWith("/api/")) {
      if (!isAllowedOrigin(req, host)) {
        res.writeHead(403, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify({ error: "forbidden origin" }));
        return;
      }
      void proxyApi(controlUrl, req, res, p.slice(4) + reqUrl.search).catch((err) => {
        res.writeHead(502, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: String(err) }));
      });
      return;
    }

    if (p === "/favicon.ico") {
      res.writeHead(204);
      res.end();
      return;
    }
    if (p === "/" || p === "/index.html") {
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" });
      res.end(fs.readFileSync(path.join(__dirname, "index.html")));
      return;
    }
    if (p === "/styles.css") {
      res.writeHead(200, { "Content-Type": "text/css; charset=utf-8", "Cache-Control": "no-store" });
      res.end(fs.readFileSync(path.join(__dirname, "styles.css")));
      return;
    }
    if (p === "/app.ts") {
      serveTypeScript(res, path.join(__dirname, "app.ts"));
      return;
    }
    if (p === "/audio.ts") {
      serveTypeScript(res, path.join(__dirname, "audio.ts"));
      return;
    }
    if (p.startsWith("/ts/src/") && p.endsWith(".ts")) {
      const rel = path.normalize(p.slice("/ts/src/".length));
      const full = path.join(tsSrcDir, rel);
      if (!full.startsWith(tsSrcDir + path.sep) || !fs.existsSync(full)) {
        res.writeHead(404);
        res.end("not found");
        return;
      }
      serveTypeScript(res, full);
      return;
    }
    res.writeHead(404);
    res.end("not found");
  });

  // Same-origin local-dev binary WebSocket bridge: browser WS -> pinned-CA SFU WSS.
  server.on("upgrade", (req: IncomingMessage, clientSock: Duplex, head: Buffer) => {
    const reqUrl = new URL(req.url ?? "/", `http://${host}`);
    if (reqUrl.pathname !== "/ws") {
      clientSock.destroy();
      return;
    }
    const rawTarget = reqUrl.searchParams.get("target") ?? "";
    const clientKey = req.headers["sec-websocket-key"];
    if (!rawTarget || typeof clientKey !== "string") {
      clientSock.write("HTTP/1.1 400 Bad Request\r\n\r\n");
      clientSock.destroy();
      return;
    }

    if (!isAllowedOrigin(req, host)) {
      clientSock.write("HTTP/1.1 403 Forbidden\r\n\r\n");
      clientSock.destroy();
      return;
    }

    void (async () => {
      const upstream = normalizeUpstreamTarget(rawTarget);
      const targetKey = `${upstream.host}:${upstream.port}`;
      if (!isLocalhost(upstream.host)) {
        clientSock.write("HTTP/1.1 403 Forbidden\r\n\r\n");
        clientSock.destroy();
        return;
      }
      if (!allowedTargets.has(targetKey)) {
        await refreshAllowedTargets();
      }
      if (!allowedTargets.has(targetKey)) {
        clientSock.write("HTTP/1.1 403 Forbidden\r\n\r\n");
        clientSock.destroy();
        return;
      }
      const caPem = await getCaPem();
      const sfuSock = tls.connect({
        host: upstream.host,
        port: upstream.port,
        servername: "localhost",
        ALPNProtocols: ["http/1.1"],
        minVersion: "TLSv1.3",
        ca: caPem,
        rejectUnauthorized: true,
      });
      sfuSock.setNoDelay(true);

      await new Promise<void>((resolve, reject) => {
        sfuSock.once("secureConnect", resolve);
        sfuSock.once("error", reject);
      });

      const sfuKey = randomBytes(16).toString("base64");
      const sfuAccept = createHash("sha1").update(sfuKey + WS_GUID).digest("base64");
      sfuSock.write(
        `GET /signal/v2 HTTP/1.1\r\n` +
          `Host: ${upstream.host}:${upstream.port}\r\n` +
          `Upgrade: websocket\r\n` +
          `Connection: Upgrade\r\n` +
          `Sec-WebSocket-Key: ${sfuKey}\r\n` +
          `Sec-WebSocket-Version: 13\r\n\r\n`,
      );

      const sfuLeftover = await new Promise<Buffer>((resolve, reject) => {
        let buf = Buffer.alloc(0);
        const onData = (c: Buffer): void => {
          buf = Buffer.concat([buf, c]);
          const idx = buf.indexOf("\r\n\r\n");
          if (idx < 0) return;
          sfuSock.off("data", onData);
          const hdr = buf.subarray(0, idx).toString("latin1");
          if (!/^HTTP\/1\.1 101\b/.test(hdr) || !hdr.includes(sfuAccept)) {
            reject(new Error(`upstream ws upgrade failed: ${hdr.split("\r\n")[0]}`));
            return;
          }
          resolve(buf.subarray(idx + 4));
        };
        sfuSock.on("data", onData);
        sfuSock.once("error", reject);
      });

      const clientAccept = createHash("sha1").update(clientKey + WS_GUID).digest("base64");
      clientSock.write(
        "HTTP/1.1 101 Switching Protocols\r\n" +
          "Upgrade: websocket\r\n" +
          "Connection: Upgrade\r\n" +
          `Sec-WebSocket-Accept: ${clientAccept}\r\n\r\n`,
      );

      const cliParser = new WsParser();
      const sfuParser = new WsParser();
      let closed = false;
      const closeBoth = (): void => {
        if (closed) return;
        closed = true;
        clientSock.destroy();
        sfuSock.destroy();
      };
      const gracefulClose = (flushTarget: Duplex, frame: Buffer, other: Duplex): void => {
        if (closed) return;
        closed = true;
        try {
          flushTarget.end(frame);
        } catch {
          flushTarget.destroy();
        }
        try {
          other.end();
        } catch {
          other.destroy();
        }
        setTimeout(() => {
          flushTarget.destroy();
          other.destroy();
        }, 250).unref();
      };
      const onClientData = (chunk: Buffer): void => {
        try {
          cliParser.push(chunk);
          while (true) {
            const f = cliParser.next();
            if (!f) break;
            if (f.opcode === 0x2) sfuSock.write(encodeWsFrame(0x2, f.payload, true));
            else if (f.opcode === 0x9) clientSock.write(encodeWsFrame(0xa, f.payload, false));
            else if (f.opcode === 0x8) {
              gracefulClose(sfuSock, encodeWsFrame(0x8, f.payload, true), clientSock);
              return;
            }
          }
        } catch {
          closeBoth();
        }
      };
      const onSfuData = (chunk: Buffer): void => {
        try {
          sfuParser.push(chunk);
          while (true) {
            const f = sfuParser.next();
            if (!f) break;
            if (f.opcode === 0x2) clientSock.write(encodeWsFrame(0x2, f.payload, false));
            else if (f.opcode === 0x9) sfuSock.write(encodeWsFrame(0xa, f.payload, true));
            else if (f.opcode === 0x8) {
              gracefulClose(clientSock, encodeWsFrame(0x8, f.payload, false), sfuSock);
              return;
            }
          }
        } catch {
          closeBoth();
        }
      };

      clientSock.on("data", onClientData);
      sfuSock.on("data", onSfuData);
      clientSock.on("error", closeBoth);
      sfuSock.on("error", closeBoth);
      clientSock.on("close", closeBoth);
      sfuSock.on("close", closeBoth);
      if (head.length > 0) onClientData(head);
      if (sfuLeftover.length > 0) onSfuData(sfuLeftover);
    })().catch((err) => {
      try {
        clientSock.write(`HTTP/1.1 502 Bad Gateway\r\n\r\n${String(err)}`);
      } catch {
        // ignore
      }
      clientSock.destroy();
    });
  });

  await new Promise<void>((resolve) => server.listen(options.port ?? 14546, host, resolve));
  const addr = server.address();
  const actualPort = typeof addr === "object" && addr ? addr.port : options.port ?? 14546;
  return {
    port: actualPort,
    url: `http://${host}:${actualPort}`,
    close: () =>
      new Promise<void>((resolve, reject) => {
        server.closeAllConnections?.();
        server.close((err) => (err ? reject(err) : resolve()));
      }),
  };
}

// Run directly: `node examples/showcase/web/server.ts [--port 14546] [--control http://127.0.0.1:14545]`
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  const getArg = (flag: string, fallback: string): string => {
    const i = args.indexOf(flag);
    return i >= 0 && args[i + 1] ? args[i + 1]! : fallback;
  };
  const port = Number(getArg("--port", "14546"));
  const controlUrl = getArg("--control", "http://127.0.0.1:14545");
  const srv = await startWebShowcaseServer({ port, controlUrl });
  console.log(`PiccoloRTC web showcase listening at ${srv.url} (control -> ${controlUrl})`);
}
