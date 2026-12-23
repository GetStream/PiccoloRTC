import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { createNodePeer } from "../src/node.ts";
import { CodecId, TransportKind, TransportMode } from "../src/types.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const sfuDir = path.resolve(__dirname, "../../examples/showcase/sfu");

interface StatusResp {
  call_cid: string;
  nodes: Array<{ id: string; addr: string; wss_url: string; session_count: number }>;
  sessions: Array<{
    session_id: string;
    participant_id: number;
    user_id: string;
    node: string;
    transport: string;
    generation: number;
    last_qst1: { seq: number; tracks: Array<{ played_ms: number }> } | null;
  }>;
}

async function waitFor<T>(
  timeoutMs: number,
  desc: string,
  fn: () => Promise<T | undefined | false> | T | undefined | false,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await fn();
    if (res) return res;
    await new Promise((r) => setTimeout(r, 40));
  }
  throw new Error(`timed out waiting for ${desc}`);
}

async function startShowcaseSfu(): Promise<{
  proc: ChildProcess;
  controlUrl: string;
  sfuA: string;
  sfuB: string;
  caDer: Uint8Array;
  stop: () => void;
}> {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "piccolo-sfu-"));
  const binPath = path.join(tmpDir, "sfu");
  execFileSync("/usr/local/go/bin/go", ["build", "-o", binPath, "."], {
    cwd: sfuDir,
    env: { ...process.env, CGO_ENABLED: "0", GOPRIVATE: "github.com/GetStream/*" },
  });

  const proc = spawn(
    binPath,
    ["-sfu-a", "127.0.0.1:0", "-sfu-b", "127.0.0.1:0", "-sfu-c", "127.0.0.1:0", "-control", "127.0.0.1:0"],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  let logs = "";
  proc.stdout?.on("data", (d) => (logs += d.toString()));
  proc.stderr?.on("data", (d) => (logs += d.toString()));

  const stop = (): void => {
    proc.kill("SIGTERM");
    fs.rmSync(tmpDir, { recursive: true, force: true });
  };

  try {
    const ctrlMatch = await waitFor(8_000, "showcase SFU control URL", () => {
      const m = /control=(http:\/\/127\.0\.0\.1:\d+)/.exec(logs);
      return m?.[1];
    });
    const status = (await (await fetch(`${ctrlMatch}/status`)).json()) as StatusResp;
    const sfuA = status.nodes.find((n) => n.id === "sfu-a")!.addr;
    const sfuB = status.nodes.find((n) => n.id === "sfu-b")!.addr;
    const caDer = new Uint8Array(await (await fetch(`${ctrlMatch}/ca.der`)).arrayBuffer());
    return { proc, controlUrl: ctrlMatch, sfuA, sfuB, caDer, stop };
  } catch (err) {
    stop();
    throw new Error(`${String(err)}\nSFU logs:\n${logs}`);
  }
}

describe("Node PiccoloPeer live Go micro-SFU interop", () => {
  it("connects via TLS/TCP, receives Aria Opus RTP & telemetry, roundtrips 48 KiB event, sends QST1, and migrates TCP -> WSS", async () => {
    const sfu = await startShowcaseSfu();
    try {
      const peer = createNodePeer({
        url: sfu.sfuA,
        callCid: "default:piccolo-showcase",
        transportMode: TransportMode.Tcp,
        ca: sfu.caDer,
        serverName: "localhost",
        statsIntervalMs: 0,
        tokens: () => JSON.stringify({ user_id: "node-e2e", name: "Node E2E" }),
      });

      const wssObserver = createNodePeer({
        url: sfu.sfuA,
        callCid: "default:piccolo-showcase",
        transportMode: TransportMode.Ws,
        ca: sfu.caDer,
        serverName: "localhost",
        statsIntervalMs: 0,
        tokens: () => JSON.stringify({ user_id: "wss-obs", name: "WSS Observer" }),
      });

      let rtpCount = 0;
      let sawOpus = false;
      peer.onAudioFrame((frame) => {
        rtpCount++;
        if (frame.route.codec === CodecId.Opus && frame.packet.payload.length > 0) {
          sawOpus = true;
        }
      });

      let sawTelemetry = false;
      peer.on("custom_event", (ev) => {
        if (ev.event.name === "call.telemetry") sawTelemetry = true;
      });

      const largePayload = new Uint8Array(48 * 1024);
      for (let i = 0; i < largePayload.length; i++) largePayload[i] = (i * 37 + 11) & 0xff;
      let gotLarge: Uint8Array | undefined;
      wssObserver.on("custom_event", (ev) => {
        if (ev.event.name === "large.from-node-tcp") gotLarge = ev.event.data;
      });

      const info = await peer.join();
      assert.equal(info.transport, TransportKind.Tcp);
      assert.equal(info.mediaCapable, true);

      const obsInfo = await wssObserver.join();
      assert.equal(obsInfo.transport, TransportKind.Ws);

      await waitFor(5_000, "live Aria Opus RTP over TLS/TCP tunnel", () => rtpCount >= 5 && sawOpus);
      await waitFor(5_000, "call.telemetry event", () => sawTelemetry);

      // 48 KiB fragmented CustomEvent: Node TCP -> Go SFU -> Node WSS.
      await peer.sendEvent("large.from-node-tcp", largePayload);
      await waitFor(5_000, "48 KiB CustomEvent on WSS observer", () => gotLarge !== undefined);
      assert.deepEqual(gotLarge, largePayload);

      // Send QST1 stats report and verify SFU /status records it.
      peer.recordRxStats({
        trackId: 1,
        sourceEpoch: 1,
        playedMs: 1400,
        concealedMs: 0,
        underruns: 0,
        bufferMs: 40,
        packetsLost: 0,
        packetsRecovered: 0,
      });
      peer.sendStatsNow(false);
      await waitFor(4_000, "QST1 recorded in /status", async () => {
        const st = (await (await fetch(`${sfu.controlUrl}/status`)).json()) as StatusResp;
        const me = st.sessions.find((s) => s.session_id === peer.sessionId);
        return me?.last_qst1?.seq === 1 && me.last_qst1.tracks[0]?.played_ms === 1400;
      });

      // Live cross-node + cross-transport migration: sfu-a (TCP) -> sfu-b (WSS).
      const migResp = await fetch(`${sfu.controlUrl}/migrate`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          session_id: peer.sessionId,
          target: "sfu-b",
          transport: "wss",
        }),
      });
      assert.equal(migResp.status, 200);

      await waitFor(5_000, "peer migrated to sfu-b over wss", async () => {
        const st = (await (await fetch(`${sfu.controlUrl}/status`)).json()) as StatusResp;
        const me = st.sessions.find((s) => s.session_id === peer.sessionId);
        return me?.node === "sfu-b" && me.transport === "wss" && me.generation >= 2;
      });

      const rtpBefore = rtpCount;
      await waitFor(4_000, "RTP continues after migration to sfu-b WSS", () => rtpCount >= rtpBefore + 5);

      // Migrate to sfu-c (WSS) via coordinator + prewarm, then back to sfu-a (TCP): epoch 1 -> 2 -> 3 -> 1!
      const migCResp = await fetch(`${sfu.controlUrl}/migrate`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          session_id: peer.sessionId,
          target: "sfu-c",
          transport: "wss",
        }),
      });
      assert.equal(migCResp.status, 200);
      await waitFor(5_000, "peer migrated to sfu-c over wss", async () => {
        const st = (await (await fetch(`${sfu.controlUrl}/status`)).json()) as StatusResp;
        const me = st.sessions.find((s) => s.session_id === peer.sessionId);
        return me?.node === "sfu-c" && me.transport === "wss" && me.generation >= 3;
      });
      const rtpBeforeC = rtpCount;
      await waitFor(4_000, "RTP continues after migration to sfu-c WSS", () => rtpCount >= rtpBeforeC + 5);

      const migBackResp = await fetch(`${sfu.controlUrl}/migrate`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          session_id: peer.sessionId,
          target: "sfu-a",
          transport: "tcp",
        }),
      });
      assert.equal(migBackResp.status, 200);
      await waitFor(5_000, "peer migrated back to sfu-a over tcp (epoch 3 -> 1)", async () => {
        const st = (await (await fetch(`${sfu.controlUrl}/status`)).json()) as StatusResp;
        const me = st.sessions.find((s) => s.session_id === peer.sessionId);
        return me?.node === "sfu-a" && me.transport === "tcp" && me.generation >= 4;
      });
      const rtpBeforeBack = rtpCount;
      await waitFor(4_000, "RTP continues after migration back to sfu-a TCP", () => rtpCount >= rtpBeforeBack + 5);
      assert.equal(peer.client.cursor().epoch, 1);
      assert.equal(peer.continuity.sequenceGaps, 0, "expected 0 RTP sequence gaps across sfu-a -> sfu-b -> sfu-c -> sfu-a");

      await peer.leave();
      await wssObserver.leave();
    } finally {
      sfu.stop();
    }
  });
});
