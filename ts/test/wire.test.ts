import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import tls from "node:tls";
import { describe, it } from "node:test";
import { PiccoloError } from "../src/errors.ts";
import { encodeStatsReport } from "./helpers/qst1.ts";
import { MediaTunnelLink, type ReliableFrameChannel } from "../src/transport.ts";
import { NodeConnector } from "../src/transports/node-tcp.ts";
import { TransportKind, TransportMode } from "../src/types.ts";
import {
  decodeFlow,
  decodeUvarint,
  encodeFlow,
  encodeUvarint,
  encodeVarintFrame,
  VarintFrameReader,
} from "../src/wire.ts";
import {
  decodeCustomEvent,
  encodeCustomEventFrame,
  encodeCustomEventPayload,
  FRAME_CLIENT_EVENT,
  FRAME_FRAGMENT,
  FRAME_SERVER_EVENT,
  MAX_CUSTOM_EVENT_DATA,
  MAX_CUSTOM_EVENT_NAME,
  MAX_INFLIGHT_FRAGMENT_BYTES,
  MAX_TUNNEL_FRAGMENT_PAYLOAD,
  MAX_UNRELIABLE_CUSTOM_EVENT_DATA,
  splitWireFragments,
  validateCustomEvent,
  WireFragmentAssembler,
} from "./helpers/wire.ts";
import { FLOW_EPHEMERAL, FLOW_RTCP, FLOW_RTP, FLOW_STATS } from "../src/types.ts";

describe("wire framing", () => {
  it("encodes and decodes LEB128 varints and rejects overflow", () => {
    assert.deepEqual(decodeUvarint(Uint8Array.of(1), -1), { kind: "incomplete" });
    for (const v of [0n, 1n, 127n, 128n, 16383n, 16384n, 65536n, 0xffff_ffffn, (1n << 64n) - 1n]) {
      const enc = encodeUvarint(v);
      const dec = decodeUvarint(enc);
      assert.deepEqual(dec, { kind: "complete", value: v, consumed: enc.length });
    }
    assert.deepEqual(decodeUvarint(new Uint8Array([0x80])), { kind: "incomplete" });
    assert.deepEqual(
      decodeUvarint(new Uint8Array([0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02])),
      { kind: "overflow" },
    );
  });

  it("reassembles varint frames across arbitrary chunk splits", () => {
    const f1 = new Uint8Array([0x10, 1, 2, 3, 4, 5]);
    const f2 = new Uint8Array(300).fill(0xab);
    f2[0] = 0x21;
    const f3 = new Uint8Array([0x24]);
    const stream = new Uint8Array([
      ...encodeVarintFrame(f1),
      ...encodeVarintFrame(f2),
      ...encodeVarintFrame(f3),
    ]);
    const reader = new VarintFrameReader();
    const got: Uint8Array[] = [];
    // Deterministic pseudo-random split sizes 1..7.
    let seed = 0x1357_9bdf;
    let off = 0;
    while (off < stream.length) {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      const step = 1 + (seed % 7);
      reader.push(stream.subarray(off, Math.min(stream.length, off + step)));
      off += step;
      while (true) {
        const frame = reader.nextFrame();
        if (!frame) break;
        got.push(frame);
      }
    }
    assert.equal(got.length, 3);
    assert.deepEqual(got[0], f1);
    assert.deepEqual(got[1], f2);
    assert.deepEqual(got[2], f3);
  });

  it("handles 1-byte chunks for a large frame without quadratic copying", () => {
    const big = new Uint8Array(60_000);
    for (let i = 0; i < big.length; i++) big[i] = (i * 17 + 3) & 0xff;
    big[0] = 0x24;
    const wire = encodeVarintFrame(big);
    const reader = new VarintFrameReader();
    const got: Uint8Array[] = [];
    let copiedBytes = 0;
    const origSet = Uint8Array.prototype.set;
    const origCopyWithin = Uint8Array.prototype.copyWithin;
    Uint8Array.prototype.set = function (array: ArrayLike<number>, offset?: number) {
      copiedBytes += array.length;
      return origSet.call(this, array, offset);
    };
    Uint8Array.prototype.copyWithin = function (target: number, start: number, end?: number) {
      const len = this.length;
      const from = Math.min(Math.max(start, 0), len);
      const to = Math.min(Math.max(end ?? len, 0), len);
      if (to > from) copiedBytes += to - from;
      return origCopyWithin.call(this, target, start, end);
    };
    try {
      for (let i = 0; i < wire.length; i++) {
        reader.push(wire.subarray(i, i + 1));
        const frame = reader.nextFrame();
        if (frame) got.push(frame);
      }
    } finally {
      Uint8Array.prototype.set = origSet;
      Uint8Array.prototype.copyWithin = origCopyWithin;
    }
    assert.equal(got.length, 1);
    assert.deepEqual(got[0], big);
    assert.equal(reader.bufferedBytes, 0);
    assert.ok(
      copiedBytes <= 4 * wire.length,
      `expected linear copy volume <= ${4 * wire.length} B, got ${copiedBytes} B`,
    );

    // Also verify reset clears buffered state cleanly.
    reader.push(wire.subarray(0, 128));
    assert.equal(reader.bufferedBytes, 128);
    reader.reset();
    assert.equal(reader.bufferedBytes, 0);
  });

  it("enforces strict canonical 1-byte flow IDs 0x00..0x03", () => {
    for (const id of [FLOW_RTP, FLOW_RTCP, FLOW_STATS, FLOW_EPHEMERAL]) {
      const enc = encodeFlow(id, new Uint8Array([1, 2, 3]));
      const dec = decodeFlow(enc);
      assert.equal(dec.flowId, id);
      assert.deepEqual(dec.payload, new Uint8Array([1, 2, 3]));
    }
    // Reject non-canonical multi-byte varint 0x40 0x00 and unregistered flow IDs 0x04..0xff.
    assert.throws(() => decodeFlow(new Uint8Array([0x40, 0x00, 0x01])));
    for (let id = 4; id <= 255; id++) {
      assert.throws(() => decodeFlow(new Uint8Array([id, 0x01])));
    }
    assert.throws(() => encodeFlow(4, new Uint8Array([1])));
    assert.throws(() => decodeFlow(new Uint8Array([0])));
  });

  it("validates and roundtrips CustomEvent binary encoding", () => {
    const data = new TextEncoder().encode('{"hello":"world"}');
    assert.equal(validateCustomEvent("chat.message", data, true), true);
    assert.equal(validateCustomEvent("", data, true), false);
    assert.equal(validateCustomEvent("bad\0name", data, true), false);
    assert.equal(validateCustomEvent("a".repeat(MAX_CUSTOM_EVENT_NAME + 1), data, true), false);
    assert.equal(
      validateCustomEvent("x", new Uint8Array(MAX_UNRELIABLE_CUSTOM_EVENT_DATA + 1), false),
      false,
    );
    assert.equal(validateCustomEvent("x", new Uint8Array(MAX_CUSTOM_EVENT_DATA + 1), true), false);

    const payload = encodeCustomEventPayload("chat.message", data, true);
    const decoded = decodeCustomEvent(payload, true);
    assert.equal(decoded.name, "chat.message");
    assert.deepEqual(decoded.data, data);

    const frame = encodeCustomEventFrame(FRAME_CLIENT_EVENT, "ev.emoji.🔥", data);
    assert.equal(frame[0], FRAME_CLIENT_EVENT);
    assert.equal(decodeCustomEvent(frame.subarray(1), true).name, "ev.emoji.🔥");

    assert.throws(() => decodeCustomEvent(new Uint8Array([3, 0x61, 0x00, 0x62]), true));
    assert.throws(() => decodeCustomEvent(new Uint8Array([2, 0xff, 0xfe]), true));
  });

  it("splits and reassembles interleaved 0x30 fragments with strict bounds", () => {
    const bigA = new Uint8Array(48 * 1024);
    const bigB = new Uint8Array(12 * 1024);
    for (let i = 0; i < bigA.length; i++) bigA[i] = (i * 31 + 7) & 0xff;
    for (let i = 0; i < bigB.length; i++) bigB[i] = (i * 17 + 3) & 0xff;

    const rawA = encodeCustomEventFrame(FRAME_SERVER_EVENT, "large.a", bigA);
    const rawB = encodeCustomEventFrame(FRAME_SERVER_EVENT, "large.b", bigB);
    let seq = 0;
    const fragsA = splitWireFragments(rawA, () => ++seq, MAX_TUNNEL_FRAGMENT_PAYLOAD);
    const fragsB = splitWireFragments(rawB, () => ++seq, MAX_TUNNEL_FRAGMENT_PAYLOAD);

    const asm = new WireFragmentAssembler(MAX_CUSTOM_EVENT_DATA + 128, FRAME_SERVER_EVENT);
    let gotA: Uint8Array | undefined;
    let gotB: Uint8Array | undefined;
    for (let i = 0; i < Math.max(fragsA.length, fragsB.length); i++) {
      if (i < fragsA.length) {
        const res = asm.push(fragsA[i]!.subarray(1));
        if (res) gotA = res;
      }
      if (i < fragsB.length) {
        const res = asm.push(fragsB[i]!.subarray(1));
        if (res) gotB = res;
      }
    }
    assert.deepEqual(gotA, rawA);
    assert.deepEqual(gotB, rawB);

    // Reject nested 0x30, wrong frame type, out-of-order start, and >4 in-flight.
    const nested = new Uint8Array([0, 0, 0, 99, 0, 0, FRAME_FRAGMENT, 1, 2]);
    assert.throws(() => asm.push(nested));
    const wrongType = new Uint8Array([0, 0, 0, 98, 0, 0, FRAME_CLIENT_EVENT, 1, 2]);
    assert.throws(() => asm.push(wrongType));
    const ooo = new Uint8Array([0, 0, 0, 97, 1, 0, FRAME_SERVER_EVENT, 1]);
    assert.throws(() => asm.push(ooo));

    const capAsm = new WireFragmentAssembler(MAX_INFLIGHT_FRAGMENT_BYTES, FRAME_SERVER_EVENT);
    for (let id = 1; id <= 4; id++) {
      const f = new Uint8Array(7 + 16);
      new DataView(f.buffer).setUint32(0, id, false);
      f[4] = 0;
      f[5] = 1;
      f[6] = FRAME_SERVER_EVENT;
      assert.equal(capAsm.push(f), undefined);
    }
    const fifth = new Uint8Array(7 + 16);
    new DataView(fifth.buffer).setUint32(0, 5, false);
    fifth[4] = 0;
    fifth[5] = 1;
    fifth[6] = FRAME_SERVER_EVENT;
    assert.throws(() => capAsm.push(fifth));
  });

  it("bounds WebSocket headers, reassembles binary frames and limits Ping/Pong to 16/s", async () => {
    const dir = mkdtempSync(join(tmpdir(), "piccolo-ws-rl-"));
    const keyPath = join(dir, "key.pem");
    const certPath = join(dir, "cert.pem");
    execFileSync("openssl", [
      "req", "-x509", "-newkey", "rsa:2048", "-nodes",
      "-keyout", keyPath, "-out", certPath,
      "-days", "1", "-subj", "/CN=localhost",
      "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
    ], { stdio: "ignore" });
    const key = readFileSync(keyPath);
    const cert = readFileSync(certPath);

    const serverFrame = (opcode: number, payload: Uint8Array = new Uint8Array(0)) =>
      Buffer.concat([Buffer.from([0x80 | opcode, payload.length]), Buffer.from(payload)]);

    let serverSock: tls.TLSSocket | undefined;
    const server = tls.createServer({ key, cert, minVersion: "TLSv1.3", ALPNProtocols: ["http/1.1"] }, (sock) => {
      serverSock = sock;
      let buf = Buffer.alloc(0);
      const onUpgrade = (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        const end = buf.indexOf("\r\n\r\n");
        if (end < 0) return;
        sock.removeListener("data", onUpgrade);
        const hdr = buf.subarray(0, end).toString("latin1");
        const m = /sec-websocket-key:\s*(.+)/i.exec(hdr);
        const accept = createHash("sha1")
          .update((m?.[1] ?? "").trim() + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
          .digest("base64");
        const extra = hdr.startsWith("GET /large ") ? "X-Pad: " + "a".repeat(16384) + "\r\n" : "";
        sock.write(
          `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n${extra}\r\n`,
        );
      };
      sock.on("data", onUpgrade);
    });

    try {
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const { port } = server.address() as { port: number };
      const conn = new NodeConnector({ transportMode: TransportMode.Ws, ca: cert, serverName: "localhost" });
      await assert.rejects(
        conn.connect(`wss://127.0.0.1:${port}/large`, new AbortController().signal),
        /upgrade header too large/,
      );
      const link = await conn.connect(`wss://127.0.0.1:${port}/signal/v2`, new AbortController().signal);
      let closeErr: Error | undefined;
      const closed = new Promise<void>((resolve) => {
        link.onClose = (err) => {
          closeErr = err;
          resolve();
        };
      });

      assert.ok(serverSock);
      const received = new Promise<Uint8Array>((resolve) => { link.onFrame = resolve; });
      serverSock.write(Buffer.concat([
        Buffer.from([2, 1, FRAME_SERVER_EVENT]),
        ...Array.from({ length: 8 }, () => serverFrame(0x9)),
        ...Array.from({ length: 8 }, () => serverFrame(0xa)),
        serverFrame(0, Uint8Array.of(42)),
      ]));
      const withTimeout = async <T>(p: Promise<T>, ms: number, msg: string): Promise<T> => {
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          return await Promise.race([
            p,
            new Promise<never>((_, reject) => {
              timer = setTimeout(() => reject(new Error(msg)), ms);
            }),
          ]);
        } finally {
          if (timer !== undefined) clearTimeout(timer);
        }
      };

      assert.deepEqual(
        await withTimeout(Promise.race([received, closed]), 2_000, "missing ws message"),
        Uint8Array.of(FRAME_SERVER_EVENT, 42),
      );
      assert.equal(closeErr, undefined, "16 Ping/Pong frames in 1s must not trigger close");

      // 17th control frame (Pong) within the same 1s window must close with protocol error.
      serverSock.write(serverFrame(0xa));
      await withTimeout(closed, 2_000, "expected link close");
      const finalErr = closeErr as unknown;
      assert.ok(finalErr instanceof PiccoloError);
      assert.equal(finalErr.code, "protocol");
      assert.match(finalErr.message, /rate limit/i);
    } finally {
      serverSock?.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("orders FINAL QST1 before Close and bounds the MediaTunnelLink signaling queue", async () => {
    const sent: Uint8Array[] = [];
    let releaseFirst!: () => void;
    let firstBlocked = true;
    const channel: ReliableFrameChannel = {
      transport: TransportKind.Tcp,
      onMessage: undefined,
      onClose: undefined,
      async send(frame: Uint8Array): Promise<void> {
        sent.push(frame.slice());
        if (firstBlocked) {
          firstBlocked = false;
          await new Promise<void>((resolve) => {
            releaseFirst = resolve;
          });
        }
      },
      close(): void {},
    };
    const link = new MediaTunnelLink(channel);
    const p1 = link.sendFrame(new Uint8Array(64).fill(0x11));
    assert.equal(link.sendStats(encodeStatsReport({ seq: 1, isFinal: true, tracks: [] })), true);
    const pClose = link.sendFrame(new Uint8Array([0x13, 0x08, 0x01]));
    releaseFirst();
    await Promise.all([p1, pClose]);
    assert.equal(sent.length, 3);
    assert.equal(sent[1]![0], FLOW_STATS);
    assert.equal(sent[2]![0], 0x13);

    // Signaling queue byte cap rejects oversized pending backlog.
    firstBlocked = true;
    const hold = link.sendFrame(new Uint8Array(1024));
    const bulk: Promise<void>[] = [];
    for (let i = 0; i < 8; i++) {
      bulk.push(link.sendFrame(new Uint8Array(64 * 1024)));
    }
    await assert.rejects(link.sendFrame(new Uint8Array(64 * 1024)), /queue full/);
    releaseFirst();
    await Promise.all([hold, ...bulk]);
    link.close();
  });

  it("pauses dialWss socket until leftover is processed and force-destroys half-open socket on close", async () => {
    const dir = mkdtempSync(join(tmpdir(), "piccolo-ws-pause-"));
    const keyPath = join(dir, "key.pem");
    const certPath = join(dir, "cert.pem");
    execFileSync("openssl", [
      "req", "-x509", "-newkey", "rsa:2048", "-nodes",
      "-keyout", keyPath, "-out", certPath,
      "-days", "1", "-subj", "/CN=localhost",
      "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
    ], { stdio: "ignore" });
    const key = readFileSync(keyPath);
    const cert = readFileSync(certPath);

    const serverFrame = (payload: Uint8Array) =>
      Buffer.concat([Buffer.from([0x82, payload.length]), Buffer.from(payload)]);

    let resolveServerClosed!: () => void;
    const serverClosedP = new Promise<void>((r) => { resolveServerClosed = r; });
    const serverSockets: tls.TLSSocket[] = [];
    const probeTimers: Array<ReturnType<typeof setInterval>> = [];
    // allowHalfOpen keeps the server socket open when the client only calls socket.end();
    // periodic writes after EOF detect the TCP RST/EPIPE when the 250 ms destroy timer fires.
    const server = tls.createServer(
      { key, cert, minVersion: "TLSv1.3", ALPNProtocols: ["http/1.1"], allowHalfOpen: true },
      (sock) => {
        serverSockets.push(sock);
        sock.on("error", () => {});
        sock.on("close", () => resolveServerClosed());
        sock.on("end", () => {
          const iv = setInterval(() => {
            if (sock.destroyed) {
              clearInterval(iv);
              return;
            }
            sock.write(serverFrame(Uint8Array.of(FRAME_SERVER_EVENT, 99)), (err) => {
              if (err) {
                clearInterval(iv);
                sock.destroy();
              }
            });
          }, 50);
          iv.unref?.();
          probeTimers.push(iv);
        });
        let buf = Buffer.alloc(0);
        const onUpgrade = (chunk: Buffer) => {
          buf = Buffer.concat([buf, chunk]);
          const end = buf.indexOf("\r\n\r\n");
          if (end < 0) return;
          sock.removeListener("data", onUpgrade);
          const hdr = buf.subarray(0, end).toString("latin1");
          const m = /sec-websocket-key:\s*(.+)/i.exec(hdr);
          const accept = createHash("sha1")
            .update((m?.[1] ?? "").trim() + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
            .digest("base64");
          // Coalesce frame 1 right after HTTP 101 headers, then write frame 2 immediately.
          sock.write(Buffer.concat([
            Buffer.from(
              `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`,
            ),
            serverFrame(Uint8Array.of(FRAME_SERVER_EVENT, 1)),
          ]));
          setImmediate(() => {
            if (!sock.destroyed) {
              sock.write(serverFrame(Uint8Array.of(FRAME_SERVER_EVENT, 2)));
            }
          });
        };
        sock.on("data", onUpgrade);
      },
    );

    try {
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const { port } = server.address() as { port: number };
      const conn = new NodeConnector({ transportMode: TransportMode.Ws, ca: cert, serverName: "localhost" });
      const link = await conn.connect(`wss://127.0.0.1:${port}/signal/v2`, new AbortController().signal);
      const got: number[] = [];
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([
          new Promise<void>((done) => {
            link.onFrame = (f) => {
              got.push(f[1]!);
              if (got.length === 2) done();
            };
          }),
          new Promise<never>((_, rej) => {
            timer = setTimeout(() => rej(new Error("timed out waiting for coalesced ws frames")), 2_000);
          }),
        ]);
      } finally {
        if (timer !== undefined) clearTimeout(timer);
      }
      assert.deepEqual(got, [1, 2], "leftover frame must be delivered before subsequent socket data");

      link.close();
      let closeTimer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([
          serverClosedP,
          new Promise<never>((_, rej) => {
            closeTimer = setTimeout(() => rej(new Error("close did not destroy half-open socket")), 2_000);
          }),
        ]);
      } finally {
        if (closeTimer !== undefined) clearTimeout(closeTimer);
      }
    } finally {
      for (const iv of probeTimers) clearInterval(iv);
      for (const s of serverSockets) s.destroy();
      await new Promise<void>((r) => server.close(() => r()));
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
