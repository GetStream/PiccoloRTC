import assert from "node:assert/strict";
import { test } from "node:test";
import { PiccoloClient } from "../src/client.ts";
import { PiccoloError } from "../src/errors.ts";
import { decodeRequest, encodeEvent } from "../src/proto.ts";
import {
  ClientState,
  TransportKind,
  type Connector,
  type TransportLink,
} from "../src/types.ts";

class FakePreconnectLink implements TransportLink {
  readonly transport = TransportKind.Quic;
  readonly mediaCapable = true;
  readonly usesDatagrams = true;
  readonly maxDatagramSize = 1200;
  onFrame: ((frame: Uint8Array) => void) | undefined;
  onUniFrame: ((frame: Uint8Array) => void) | undefined;
  onRTP: ((packet: Uint8Array) => void) | undefined;
  onRTCP: ((packet: Uint8Array) => void) | undefined;
  onStats: ((frame: Uint8Array) => void) | undefined;
  onEphemeral: ((frame: Uint8Array) => void) | undefined;
  onClose: ((error?: Error) => void) | undefined;
  closedCount = 0;
  sentFrames: Uint8Array[] = [];

  async sendFrame(frame: Uint8Array): Promise<void> {
    this.sentFrames.push(frame);
    const req = decodeRequest(frame);
    if (req.type === "attach") {
      const wire = encodeEvent({
        type: "attached",
        attached: {
          sessionId: "sess-1",
          selfParticipantId: 1,
          epoch: 1,
          resumeToken: new Uint8Array([1, 2, 3]),
          resumeTtlSeconds: 60,
          startedAtUnix: 1,
          e2eeEnabled: false,
        },
      });
      queueMicrotask(() => this.onFrame?.(wire));
    }
  }
  sendRTP(): boolean {
    return true;
  }
  sendRTCP(): boolean {
    return true;
  }
  sendStats(): boolean {
    return true;
  }
  sendEphemeral(): boolean {
    return true;
  }
  close(): void {
    this.closedCount++;
    this.onClose?.();
  }
}

test("PiccoloClient.preconnect adopts warm link and coalesces in-flight dial", async () => {
  let dials = 0;
  const links: FakePreconnectLink[] = [];
  let releaseDial: (() => void) | undefined;
  const connector: Connector = {
    async connect() {
      dials++;
      if (releaseDial) {
        await new Promise<void>((res) => {
          releaseDial = res;
        });
      }
      const l = new FakePreconnectLink();
      links.push(l);
      return l;
    },
  };

  // Warm adoption.
  const c1 = new PiccoloClient({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:warm",
    connector,
    tokens: () => new Uint8Array([9]),
  });
  await c1.preconnect();
  assert.equal(c1.state, ClientState.Idle);
  assert.equal(dials, 1);
  await c1.join();
  assert.equal(dials, 1, "join must reuse warm preconnected link");
  // Preconnect while non-idle is a no-op.
  await c1.preconnect();
  assert.equal(dials, 1);
  c1.close();
  await assert.rejects(
    () => c1.preconnect(),
    (err: unknown) => err instanceof PiccoloError && err.code === "closed",
  );

  // In-flight coalescing.
  dials = 0;
  releaseDial = () => {};
  const c2 = new PiccoloClient({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:coalesce",
    connector,
    tokens: () => new Uint8Array([9]),
  });
  const preP = c2.preconnect();
  await Promise.resolve();
  const joinP = c2.join();
  await Promise.resolve();
  releaseDial();
  releaseDial = undefined;
  await preP;
  await joinP;
  assert.equal(dials, 1, "join must coalesce onto in-flight preconnect dial");
  c2.close();
});

test("PiccoloClient.preconnect falls back on failure and cleans up on network change and close", async () => {
  let dials = 0;
  const links: FakePreconnectLink[] = [];
  const connector: Connector = {
    async connect() {
      dials++;
      if (dials === 1) throw new Error("udp blocked");
      const l = new FakePreconnectLink();
      links.push(l);
      return l;
    },
  };

  const c = new PiccoloClient({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:fallback",
    connector,
    tokens: () => new Uint8Array([9]),
  });
  await assert.rejects(() => c.preconnect());
  await c.join();
  assert.equal(dials, 2);
  c.close();

  // networkChanged while idle closes the warm link; close while warm disposes the next one.
  const c2 = new PiccoloClient({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:close",
    connector: {
      async connect() {
        const l = new FakePreconnectLink();
        links.push(l);
        return l;
      },
    },
    tokens: () => new Uint8Array([9]),
  });
  await c2.preconnect();
  const firstWarm = links[links.length - 1]!;
  await c2.networkChanged();
  assert.ok(firstWarm.closedCount >= 1, "networkChanged() while idle must close warm link");

  await c2.preconnect();
  const warm = links[links.length - 1]!;
  assert.equal(warm.closedCount, 0);
  c2.close();
  assert.ok(warm.closedCount >= 1, "close() must close warm preconnect link");

  // leave() closes an unused warm link and transitions to Closed.
  const c3 = new PiccoloClient({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:leave",
    connector: {
      async connect() {
        const l = new FakePreconnectLink();
        links.push(l);
        return l;
      },
    },
    tokens: () => new Uint8Array([9]),
  });
  await c3.preconnect();
  const warmLeave = links[links.length - 1]!;
  await c3.leave();
  assert.ok(warmLeave.closedCount >= 1, "leave() must close warm preconnect link");
});
