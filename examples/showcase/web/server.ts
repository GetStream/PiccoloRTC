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
const tsSrcDir = path.join(path.resolve(__dirname, "../../.."), "ts", "src");
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_WS_FRAME = 128 * 1024;
const MAX_WS_BUFFER = 2 * MAX_WS_FRAME + 32;
const MAX_UPGRADE_HEADER_BYTES = 16 * 1024;
const WS_HANDSHAKE_TIMEOUT_MS = 5_000;
const MAX_PROXY_BODY = 64 * 1024;

const derToPem = (der: Uint8Array) =>
  `-----BEGIN CERTIFICATE-----\n${Buffer.from(der).toString("base64").replace(/(.{64})/g, "$1\n")}\n-----END CERTIFICATE-----\n`;

function encodeWs(opcode: number, payload: Uint8Array, masked: boolean): Buffer {
  const len = payload.length;
  const hdr = len < 126 ? 2 : len <= 0xffff ? 4 : 10;
  const out = Buffer.allocUnsafe(hdr + (masked ? 4 : 0) + len);
  out[0] = 0x80 | (opcode & 0x0f);
  if (len < 126) out[1] = (masked ? 0x80 : 0) | len;
  else if (len <= 0xffff) { out[1] = (masked ? 0x80 : 0) | 126; out.writeUInt16BE(len, 2); }
  else { out[1] = (masked ? 0x80 : 0) | 127; out.writeBigUInt64BE(BigInt(len), 2); }
  if (masked) {
    const mask = randomBytes(4); mask.copy(out, hdr);
    for (let i = 0; i < len; i++) out[hdr + 4 + i] = payload[i]! ^ mask[i & 3]!;
  } else {
    Buffer.from(payload.buffer, payload.byteOffset, len).copy(out, hdr);
  }
  return out;
}

class WsParser {
  private buf: Buffer = Buffer.alloc(0);
  push(chunk: Buffer): void {
    if (this.buf.length + chunk.length > MAX_WS_BUFFER) throw new Error("ws buffer overflow");
    this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
  }
  next(): { fin: boolean; opcode: number; payload: Buffer } | undefined {
    if (this.buf.length < 2) return undefined;
    const fin = (this.buf[0]! & 0x80) !== 0;
    const opcode = this.buf[0]! & 0x0f, masked = (this.buf[1]! & 0x80) !== 0;
    let len = this.buf[1]! & 0x7f, off = 2;
    if (len === 126) { if (this.buf.length < 4) return undefined; len = this.buf.readUInt16BE(2); off = 4; }
    else if (len === 127) {
      if (this.buf.length < 10) return undefined;
      const big = this.buf.readBigUInt64BE(2);
      if (big > BigInt(MAX_WS_FRAME)) throw new Error("ws frame too large");
      len = Number(big); off = 10;
    }
    if (len > MAX_WS_FRAME || (opcode >= 0x8 && (len > 125 || !fin))) throw new Error("ws frame too large");
    const maskLen = masked ? 4 : 0;
    if (this.buf.length < off + maskLen + len) return undefined;
    let payload: Buffer;
    if (masked) {
      const m = this.buf.subarray(off, off + 4);
      payload = Buffer.allocUnsafe(len);
      for (let i = 0; i < len; i++) payload[i] = this.buf[off + 4 + i]! ^ m[i & 3]!;
    } else payload = Buffer.from(this.buf.subarray(off, off + len));
    const total = off + maskLen + len;
    this.buf = total === this.buf.length ? Buffer.alloc(0) : this.buf.subarray(total);
    return { fin, opcode, payload };
  }
}

function parseTarget(raw: string): { host: string; port: number } {
  if (raw.startsWith("wss://")) { const u = new URL(raw); return { host: u.hostname, port: Number(u.port || "443") }; }
  const colon = raw.lastIndexOf(":");
  const host = raw.slice(0, colon).replace(/^\[|\]$/g, ""), port = Number(raw.slice(colon + 1));
  if (colon <= 0 || !Number.isInteger(port) || port < 1 || port > 65_535) throw new Error(`invalid target: ${raw}`);
  return { host, port };
}

const isLocalhost = (h: string) => h === "127.0.0.1" || h === "localhost" || h === "::1";
const isAllowedOrigin = (req: IncomingMessage, bindHost: string): boolean => {
  const origin = req.headers.origin;
  if (!origin) return true;
  const port = req.socket.localPort;
  return !!port && (origin === `http://${bindHost}:${port}` || origin === `http://localhost:${port}` || origin === `http://127.0.0.1:${port}`);
};

function serveTS(res: ServerResponse, filePath: string): void {
  const code = stripTypeScriptTypes(fs.readFileSync(filePath, "utf8"), { mode: "strip", sourceUrl: path.basename(filePath) });
  res.writeHead(200, { "Content-Type": "text/javascript; charset=utf-8", "Cache-Control": "no-store" });
  res.end(code);
}

async function proxyApi(controlUrl: string, req: IncomingMessage, res: ServerResponse, subPath: string): Promise<void> {
  const chunks: Buffer[] = []; let total = 0;
  for await (const c of req) {
    const b = Buffer.from(c); total += b.length;
    if (total > MAX_PROXY_BODY) { res.writeHead(413, { "Content-Type": "application/json" }); res.end('{"error":"request body too large"}'); return; }
    chunks.push(b);
  }
  const upstream = await fetch(`${controlUrl}${subPath}`, {
    method: req.method ?? "GET",
    ...(req.headers["content-type"] ? { headers: { "Content-Type": String(req.headers["content-type"]) } } : {}),
    ...(chunks.length && req.method !== "GET" && req.method !== "HEAD" ? { body: Buffer.concat(chunks) } : {}),
  });
  res.writeHead(upstream.status, { "Content-Type": upstream.headers.get("content-type") ?? "application/json", "Cache-Control": "no-store" });
  res.end(Buffer.from(await upstream.arrayBuffer()));
}

export interface WebShowcaseServer { url: string; port: number; close: () => Promise<void>; }

export async function startWebShowcaseServer(options: { port?: number; host?: string; controlUrl: string }): Promise<WebShowcaseServer> {
  const host = options.host ?? "127.0.0.1";
  const controlUrl = options.controlUrl.replace(/\/$/, "");
  const controlHost = new URL(controlUrl).hostname;
  let allowedTargets = new Set<string>();

  const refreshTargets = async () => {
    const r = await fetch(`${controlUrl}/status`);
    if (!r.ok) throw new Error(`GET /status failed (${r.status})`);
    const body = (await r.json()) as { nodes?: Array<{ addr?: string; wss_url?: string }> };
    const next = new Set<string>();
    for (const n of body.nodes ?? []) {
      if (n.addr) next.add(n.addr);
      if (n.wss_url) try { const u = new URL(n.wss_url); next.add(`${u.hostname}:${u.port || "443"}`); } catch { /* ignore */ }
    }
    allowedTargets = next;
  };
  const getCaPem = async () => {
    const r = await fetch(`${controlUrl}/ca.der`);
    if (!r.ok) throw new Error(`GET /ca.der failed (${r.status})`);
    return derToPem(new Uint8Array(await r.arrayBuffer()));
  };

  const server = http.createServer((req, res) => {
    const u = new URL(req.url ?? "/", `http://${host}`), p = u.pathname;
    if (p.startsWith("/api/")) {
      if (!isAllowedOrigin(req, host)) { res.writeHead(403, { "Content-Type": "application/json" }); res.end('{"error":"forbidden origin"}'); return; }
      void proxyApi(controlUrl, req, res, p.slice(4) + u.search).catch((e) => {
        res.writeHead(502, { "Content-Type": "application/json" }); res.end(JSON.stringify({ error: String(e) }));
      });
      return;
    }
    if (p === "/favicon.ico") { res.writeHead(204); res.end(); return; }
    if (p === "/" || p === "/index.html") { res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" }); res.end(fs.readFileSync(path.join(__dirname, "index.html"))); return; }
    if (p === "/styles.css") { res.writeHead(200, { "Content-Type": "text/css; charset=utf-8", "Cache-Control": "no-store" }); res.end(fs.readFileSync(path.join(__dirname, "styles.css"))); return; }
    if (p === "/app.ts") { serveTS(res, path.join(__dirname, "app.ts")); return; }
    if (p.startsWith("/ts/src/") && p.endsWith(".ts")) {
      const full = path.join(tsSrcDir, path.normalize(p.slice("/ts/src/".length)));
      if (!full.startsWith(tsSrcDir + path.sep) || !fs.existsSync(full)) { res.writeHead(404); res.end("not found"); return; }
      serveTS(res, full); return;
    }
    res.writeHead(404); res.end("not found");
  });

  server.on("upgrade", (req: IncomingMessage, cli: Duplex, head: Buffer) => {
    const u = new URL(req.url ?? "/", `http://${host}`);
    const rawTarget = u.searchParams.get("target") ?? "", cliKey = req.headers["sec-websocket-key"];
    if (u.pathname !== "/ws") { cli.destroy(); return; }
    if (!rawTarget || typeof cliKey !== "string") { cli.write("HTTP/1.1 400 Bad Request\r\n\r\n"); cli.destroy(); return; }
    if (!isAllowedOrigin(req, host)) { cli.write("HTTP/1.1 403 Forbidden\r\n\r\n"); cli.destroy(); return; }

    let aborted = false;
    let sfu: tls.TLSSocket | undefined;
    const abortUpgrade = () => {
      if (aborted) return;
      aborted = true;
      sfu?.destroy();
      cli.destroy();
    };
    cli.on("error", abortUpgrade);
    cli.on("close", abortUpgrade);

    void (async () => {
      const target = parseTarget(rawTarget), key = `${target.host}:${target.port}`;
      if (!isLocalhost(target.host) && target.host !== controlHost) { cli.write("HTTP/1.1 403 Forbidden\r\n\r\n"); cli.destroy(); return; }
      if (!allowedTargets.has(key)) await refreshTargets();
      if (aborted) return;
      if (!allowedTargets.has(key)) { cli.write("HTTP/1.1 403 Forbidden\r\n\r\n"); cli.destroy(); return; }

      const ca = await getCaPem();
      if (aborted) return;
      const upstream = tls.connect({ host: target.host, port: target.port, servername: "localhost", ALPNProtocols: ["http/1.1"], minVersion: "TLSv1.3", ca, rejectUnauthorized: true });
      sfu = upstream;
      upstream.setNoDelay(true);
      const leftover = await new Promise<Buffer>((res, rej) => {
        if (aborted) {
          upstream.destroy();
          rej(new Error("client aborted ws upgrade"));
          return;
        }
        let settled = false;
        let buf: Buffer = Buffer.alloc(0);
        const sfuKey = randomBytes(16).toString("base64");
        const sfuAccept = createHash("sha1").update(sfuKey + WS_GUID).digest("base64");
        const timer = setTimeout(() => {
          finish(() => {
            upstream.destroy();
            rej(new Error("upstream ws handshake timed out"));
          });
        }, WS_HANDSHAKE_TIMEOUT_MS);
        const finish = (fn: () => void) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          upstream.off("secureConnect", onSecureConnect);
          upstream.off("data", onData);
          upstream.off("error", onError);
          upstream.off("close", onClose);
          fn();
        };
        const onError = (err: Error) => finish(() => rej(err));
        const onClose = () => finish(() => rej(new Error("upstream ws closed during handshake")));
        const onSecureConnect = () => {
          upstream.write(`GET /signal/v2 HTTP/1.1\r\nHost: ${key}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ${sfuKey}\r\nSec-WebSocket-Version: 13\r\n\r\n`);
        };
        const onData = (c: Buffer) => {
          buf = buf.length ? Buffer.concat([buf, c]) : c;
          const i = buf.indexOf("\r\n\r\n");
          if (i < 0) {
            if (buf.length > MAX_UPGRADE_HEADER_BYTES) {
              finish(() => { upstream.destroy(); rej(new Error("upstream ws upgrade header too large")); });
            }
            return;
          }
          if (i > MAX_UPGRADE_HEADER_BYTES) {
            finish(() => { upstream.destroy(); rej(new Error("upstream ws upgrade header too large")); });
            return;
          }
          const hdr = buf.subarray(0, i).toString("latin1");
          if (!/^HTTP\/1\.1 101\b/.test(hdr) || !hdr.includes(sfuAccept)) {
            finish(() => { upstream.destroy(); rej(new Error("upstream ws upgrade failed")); });
          } else {
            const rest = buf.subarray(i + 4);
            finish(() => res(rest));
          }
        };
        upstream.on("secureConnect", onSecureConnect);
        upstream.on("data", onData);
        upstream.on("error", onError);
        upstream.on("close", onClose);
      });

      if (aborted) {
        upstream.destroy();
        return;
      }

      const accept = createHash("sha1").update(cliKey + WS_GUID).digest("base64");
      cli.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);

      let closed = false;
      const closeAll = () => { if (!closed) { closed = true; cli.destroy(); upstream.destroy(); } };
      const pipeWs = (src: Duplex, dst: Duplex, maskOut: boolean) => {
        const parser = new WsParser();
        let fragOpcode = 0;
        let fragChunks: Buffer[] = [];
        let fragBytes = 0;
        const onData = (chunk: Buffer) => {
          try {
            parser.push(chunk);
            for (let f = parser.next(); f; f = parser.next()) {
              if (f.opcode === 0x9) { src.write(encodeWs(0xa, f.payload, !maskOut)); continue; }
              if (f.opcode === 0xa) continue;
              if (f.opcode === 0x8) {
                if (!closed) {
                  closed = true;
                  try { dst.end(encodeWs(0x8, f.payload, maskOut)); } catch { dst.destroy(); }
                  try { src.end(); } catch { src.destroy(); }
                  setTimeout(() => { dst.destroy(); src.destroy(); }, 250).unref();
                }
                return;
              }
              if (f.opcode === 0x0) {
                if (fragOpcode === 0) throw new Error("unexpected ws continuation frame");
                fragBytes += f.payload.length;
                if (fragBytes > MAX_WS_FRAME) throw new Error("ws fragmented message too large");
                fragChunks.push(f.payload);
                if (f.fin) {
                  const opcode = fragOpcode;
                  const payload = fragChunks.length === 1 ? fragChunks[0]! : Buffer.concat(fragChunks, fragBytes);
                  fragOpcode = 0;
                  fragChunks = [];
                  fragBytes = 0;
                  if (opcode === 0x2) dst.write(encodeWs(0x2, payload, maskOut));
                }
                continue;
              }
              if (fragOpcode !== 0) throw new Error("interrupted ws fragmented message");
              if (f.fin) {
                if (f.opcode === 0x2) dst.write(encodeWs(0x2, f.payload, maskOut));
              } else {
                fragOpcode = f.opcode;
                fragChunks = [f.payload];
                fragBytes = f.payload.length;
              }
            }
          } catch { closeAll(); }
        };
        src.on("data", onData); src.on("error", closeAll); src.on("close", closeAll);
        return onData;
      };
      cli.off("error", abortUpgrade);
      cli.off("close", abortUpgrade);
      if (aborted) {
        upstream.destroy();
        return;
      }
      const feedCli = pipeWs(cli, upstream, true), feedSfu = pipeWs(upstream, cli, false);
      if (head.length) feedCli(head);
      if (leftover.length) feedSfu(leftover);
    })().catch((e) => {
      cli.off("error", abortUpgrade);
      cli.off("close", abortUpgrade);
      sfu?.destroy();
      if (!aborted && !cli.destroyed) {
        try { cli.write(`HTTP/1.1 502 Bad Gateway\r\n\r\n${String(e)}`); } catch { /* ignore */ }
      }
      cli.destroy();
    });
  });

  await new Promise<void>((resolve) => server.listen(options.port ?? 14546, host, resolve));
  const a = server.address();
  const actualPort = typeof a === "object" && a ? a.port : options.port ?? 14546;
  return {
    port: actualPort,
    url: `http://${host}:${actualPort}`,
    close: () => new Promise<void>((res, rej) => { server.closeAllConnections?.(); server.close((e) => (e ? rej(e) : res())); }),
  };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2), arg = (f: string, d: string) => { const i = args.indexOf(f); return i >= 0 && args[i + 1] ? args[i + 1]! : d; };
  const port = Number(arg("--port", "14546")), controlUrl = arg("--control", "http://127.0.0.1:14545");
  const srv = await startWebShowcaseServer({ port, controlUrl });
  console.log(`PiccoloRTC web showcase listening at ${srv.url} (control -> ${controlUrl})`);
}
