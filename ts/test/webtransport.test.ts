import assert from "node:assert/strict";
import { test } from "node:test";

import { BrowserConnector } from "../src/browser.ts";
import { parseConnectorTarget } from "../src/policy.ts";
import { encodeEvent } from "./helpers/proto.ts";

async function waitFor(cond: () => boolean, timeoutMs = 1_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error("timed out waiting for condition");
    await new Promise((r) => setTimeout(r, 2));
  }
}
import {
  WebTransportConnector,
  type WebTransportBidirectionalStreamLike,
  type WebTransportLike,
} from "../src/transports/webtransport.ts";
import {
  FLOW_EPHEMERAL,
  FLOW_RTCP,
  FLOW_RTP,
  FLOW_STATS,
  TransportKind,
  TransportMode,
} from "../src/types.ts";
import { FRAME_SERVER_EVENT } from "./helpers/wire.ts";
import { decodeFlow, encodeFlow, encodeVarintFrame } from "../src/wire.ts";
import type { WebSocketLike } from "../src/transports/websocket.ts";

class MockWebTransport implements WebTransportLike {
  readonly ready: Promise<void>;
  readonly closed: Promise<void>;
  private resolveClosed!: () => void;
  readonly datagrams: {
    readable: ReadableStream<Uint8Array>;
    writable: WritableStream<Uint8Array>;
    maxDatagramSize: number;
  };
  readonly incomingUnidirectionalStreams: ReadableStream<ReadableStream<Uint8Array>>;

  private sigIn!: ReadableStreamDefaultController<Uint8Array>;
  private dgIn!: ReadableStreamDefaultController<Uint8Array>;
  private uniIn!: ReadableStreamDefaultController<ReadableStream<Uint8Array>>;
  readonly sentSig: Uint8Array[] = [];
  readonly sentDg: Uint8Array[] = [];
  readonly sentUni: Uint8Array[] = [];
  closedCount = 0;

  constructor(url: string, opts?: { failReady?: Error; neverReady?: boolean }) {
    this.url = url;
    this.closed = new Promise((res) => {
      this.resolveClosed = res;
    });
    if (opts?.failReady) {
      this.ready = Promise.reject(opts.failReady);
    } else if (opts?.neverReady) {
      this.ready = new Promise(() => {});
    } else {
      this.ready = Promise.resolve();
    }
    this.datagrams = {
      maxDatagramSize: 1200,
      readable: new ReadableStream({ start: (c) => (this.dgIn = c) }),
      writable: new WritableStream({ write: (chunk) => { this.sentDg.push(chunk); } }),
    };
    this.incomingUnidirectionalStreams = new ReadableStream({
      start: (c) => (this.uniIn = c),
    });
  }

  readonly url: string;

  async createBidirectionalStream(): Promise<WebTransportBidirectionalStreamLike> {
    return {
      readable: new ReadableStream({ start: (c) => (this.sigIn = c) }),
      writable: new WritableStream({ write: (chunk) => { this.sentSig.push(chunk); } }),
    };
  }

  async createUnidirectionalStream(): Promise<WritableStream<Uint8Array>> {
    return new WritableStream({ write: (chunk) => { this.sentUni.push(chunk); } });
  }

  pushSig(frame: Uint8Array): void {
    this.sigIn.enqueue(encodeVarintFrame(frame));
  }

  pushDg(flowId: number, payload: Uint8Array): void {
    this.dgIn.enqueue(encodeFlow(flowId, payload));
  }

  pushUni(frame: Uint8Array): void {
    this.uniIn.enqueue(
      new ReadableStream({
        start(c) {
          c.enqueue(frame);
          c.close();
        },
      }),
    );
  }

  close(): void {
    this.closedCount++;
    this.resolveClosed();
  }
}

class MockWebSocket implements WebSocketLike {
  binaryType = "arraybuffer";
  readyState = 0;
  onopen: ((ev: unknown) => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  onerror: ((ev: unknown) => void) | null = null;
  onclose: ((ev: { code?: number; reason?: string }) => void) | null = null;
  readonly url: string;

  constructor(url: string) {
    this.url = url;
    queueMicrotask(() => {
      this.readyState = 1;
      this.onopen?.({});
    });
  }

  send(): void {}
  close(): void {
    this.readyState = 3;
    this.onclose?.({ code: 1000 });
  }
}

test("parseConnectorTarget supports https:// alongside wss:// and bare host:port", () => {
  const fromHttps = parseConnectorTarget("https://sfu.example.com:8443/signal/v2");
  assert.equal(fromHttps.httpsUrl, "https://sfu.example.com:8443/signal/v2");
  assert.equal(fromHttps.wsUrl, "wss://sfu.example.com:8443/signal/v2");
  assert.equal(fromHttps.wsOnly, false);

  const fromBare = parseConnectorTarget("sfu.example.com:443");
  assert.equal(fromBare.httpsUrl, "https://sfu.example.com:443/signal/v2");
  assert.equal(fromBare.wsUrl, "wss://sfu.example.com:443/signal/v2");

  const fromWs = parseConnectorTarget("ws://127.0.0.1:8080/signal/v2");
  assert.equal(fromWs.httpsUrl, undefined);
  assert.equal(fromWs.wsOnly, true);
});

test("WebTransportConnector carries varint signaling, datagram flows, and uni-streams", async () => {
  let wt!: MockWebTransport;
  const conn = new WebTransportConnector({
    WebTransport: function (url: string) {
      wt = new MockWebTransport(url);
      return wt;
    } as unknown as new (url: string) => WebTransportLike,
  });

  const link = await conn.connect("sfu.example.com:443", new AbortController().signal);
  assert.equal(link.transport, TransportKind.Quic);
  assert.equal(link.usesDatagrams, true);
  assert.equal(link.mediaCapable, true);
  assert.equal(wt.url, "https://sfu.example.com:443/signal/v2");

  const gotFrames: Uint8Array[] = [];
  const gotUni: Uint8Array[] = [];
  const gotRtp: Uint8Array[] = [];
  const gotRtcp: Uint8Array[] = [];
  const gotStats: Uint8Array[] = [];
  const gotEphem: Uint8Array[] = [];
  let closed = 0;

  link.onFrame = (f) => gotFrames.push(f);
  link.onUniFrame = (f) => gotUni.push(f);
  link.onRTP = (p) => gotRtp.push(p);
  link.onRTCP = (p) => gotRtcp.push(p);
  link.onStats = (p) => gotStats.push(p);
  link.onEphemeral = (p) => gotEphem.push(p);
  link.onClose = () => closed++;

  const req = new Uint8Array([1, 2, 3, 4]);
  await link.sendFrame(req);
  assert.equal(wt.sentSig.length, 1);
  assert.deepEqual(wt.sentSig[0], encodeVarintFrame(req));

  const uniOut = new Uint8Array([0x04, 0x01, 0x61, 0x62]);
  await link.sendUniFrame!(uniOut);
  assert.deepEqual(wt.sentUni, [uniOut]);

  const rtp = new Uint8Array(20).fill(0xaa);
  const rtcp = new Uint8Array([0x80, 0xc8, 0x00, 0x01]);
  const stats = new Uint8Array([0x01, 0x02]);
  const ephem = new Uint8Array([0x03, 0x04]);
  assert.equal(link.sendRTP(rtp), true);
  assert.equal(link.sendRTCP(rtcp), true);
  assert.equal(link.sendStats(stats), true);
  assert.equal(link.sendEphemeral(ephem), true);
  await waitFor(() => wt.sentDg.length === 4);
  assert.equal(wt.sentDg.length, 4);
  const sentFlows = wt.sentDg.map((d) => decodeFlow(d).flowId);
  assert.ok(sentFlows.includes(FLOW_RTP));
  assert.ok(sentFlows.includes(FLOW_RTCP));
  assert.ok(sentFlows.includes(FLOW_STATS));
  assert.ok(sentFlows.includes(FLOW_EPHEMERAL));

  const evFrame = encodeEvent({ type: "close", code: 0 });
  const wireEv = new Uint8Array(1 + evFrame.length);
  wireEv[0] = FRAME_SERVER_EVENT;
  wireEv.set(evFrame, 1);
  wt.pushSig(wireEv);
  wt.pushUni(uniOut);
  wt.pushDg(FLOW_RTP, rtp);
  wt.pushDg(FLOW_RTCP, rtcp);
  wt.pushDg(FLOW_STATS, stats);
  wt.pushDg(FLOW_EPHEMERAL, ephem);
  await waitFor(
    () =>
      gotFrames.length === 1 &&
      gotUni.length === 1 &&
      gotRtp.length === 1 &&
      gotRtcp.length === 1 &&
      gotStats.length === 1 &&
      gotEphem.length === 1,
  );

  assert.equal(gotFrames.length, 1);
  assert.equal(gotUni.length, 1);
  assert.equal(gotRtp.length, 1);
  assert.equal(gotRtcp.length, 1);
  assert.equal(gotStats.length, 1);
  assert.equal(gotEphem.length, 1);

  link.close();
  link.close();
  assert.equal(closed, 1);
  assert.equal(wt.closedCount, 1);
});

test("BrowserConnector falls back from failed/timed-out WebTransport to WebSocket", async () => {
  const autoFail = new BrowserConnector({
    transportMode: TransportMode.Auto,
    quicTimeoutMs: 50,
    WebTransport: function (url: string) {
      return new MockWebTransport(url, { failReady: new Error("udp blocked") });
    } as unknown as new (url: string) => WebTransportLike,
    WebSocket: MockWebSocket as unknown as new (url: string) => WebSocketLike,
  });

  const wsLink = await autoFail.connect("sfu.example.com:443", new AbortController().signal);
  assert.equal(wsLink.transport, TransportKind.Ws);
  assert.equal(wsLink.usesDatagrams, false);
  wsLink.close();

  const autoTimeout = new BrowserConnector({
    transportMode: TransportMode.Auto,
    quicTimeoutMs: 40,
    WebTransport: function (url: string) {
      return new MockWebTransport(url, { neverReady: true });
    } as unknown as new (url: string) => WebTransportLike,
    WebSocket: MockWebSocket as unknown as new (url: string) => WebSocketLike,
  });
  const wsLink2 = await autoTimeout.connect("sfu.example.com:443", new AbortController().signal);
  assert.equal(wsLink2.transport, TransportKind.Ws);
  wsLink2.close();

  const quicOnly = new BrowserConnector({
    transportMode: TransportMode.Quic,
    WebTransport: function (url: string) {
      return new MockWebTransport(url, { failReady: new Error("blocked") });
    } as unknown as new (url: string) => WebTransportLike,
    WebSocket: MockWebSocket as unknown as new (url: string) => WebSocketLike,
  });
  await assert.rejects(() => quicOnly.connect("sfu.example.com:443", new AbortController().signal));

  // Passing a custom WebSocket implementation skips probing global WebTransport.
  const prevWT = (globalThis as { WebTransport?: unknown }).WebTransport;
  let globalWtCalled = false;
  (globalThis as { WebTransport?: unknown }).WebTransport = class {
    constructor() {
      globalWtCalled = true;
      throw new Error("should not probe global WebTransport");
    }
  };
  try {
    const wsCustom = new BrowserConnector({
      transportMode: TransportMode.Auto,
      WebSocket: MockWebSocket as unknown as new (url: string) => WebSocketLike,
    });
    const link = await wsCustom.connect("sfu.example.com:443", new AbortController().signal);
    assert.equal(link.transport, TransportKind.Ws);
    assert.equal(globalWtCalled, false);
    link.close();
  } finally {
    if (prevWT === undefined) delete (globalThis as { WebTransport?: unknown }).WebTransport;
    else (globalThis as { WebTransport?: unknown }).WebTransport = prevWT;
  }
});

test("WebTransportLink stops dispatching coalesced signaling frames after onFrame closes link", async () => {
  let wt!: MockWebTransport;
  const conn = new WebTransportConnector({
    WebTransport: function (url: string) {
      wt = new MockWebTransport(url);
      return wt;
    } as unknown as new (url: string) => WebTransportLike,
  });
  const link = await conn.connect("sfu.example.com:443", new AbortController().signal);
  const received: number[] = [];
  link.onFrame = (f) => {
    received.push(f[0]!);
    link.close();
  };
  const f1 = encodeVarintFrame(new Uint8Array([0x21, 1]));
  const f2 = encodeVarintFrame(new Uint8Array([0x22, 2]));
  const combined = new Uint8Array(f1.length + f2.length);
  combined.set(f1, 0);
  combined.set(f2, f1.length);
  (wt as unknown as { sigIn: ReadableStreamDefaultController<Uint8Array> }).sigIn.enqueue(combined);
  await waitFor(() => received.length === 1);
  await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(received, [0x21]);
});
