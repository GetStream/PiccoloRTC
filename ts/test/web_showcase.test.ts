import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { startWebShowcaseServer } from "../../examples/showcase/web/server.ts";
import { createBrowserCall, createBrowserPeer } from "../src/browser.ts";
import { CodecId, TransportKind } from "../src/types.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const sfuDir = path.resolve(__dirname, "../../examples/showcase/sfu");

interface StatusResp {
  call_cid: string;
  nodes: Array<{ id: string; addr: string; wss_url: string }>;
  sessions: Array<{ session_id: string }>;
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
  stop: () => void;
}> {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "piccolo-web-sfu-"));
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
    const controlUrl = await waitFor(8_000, "SFU control URL", () => {
      return /control=(http:\/\/127\.0\.0\.1:\d+)/.exec(logs)?.[1];
    });
    return { proc, controlUrl, stop };
  } catch (err) {
    stop();
    throw new Error(`${String(err)}\n${logs}`);
  }
}

describe("Web showcase sample end-to-end", () => {
  it("serves stripped TS modules, proxies /api/status, and runs createBrowserPeer through /ws bridge", async () => {
    const sfu = await startShowcaseSfu();
    const web = await startWebShowcaseServer({ port: 0, controlUrl: sfu.controlUrl });
    try {
      const htmlResp = await fetch(`${web.url}/`);
      assert.equal(htmlResp.status, 200);
      assert.match(await htmlResp.text(), /PiccoloRTC Web/);

      const appResp = await fetch(`${web.url}/app.ts`);
      assert.equal(appResp.status, 200);
      assert.match(appResp.headers.get("content-type") ?? "", /javascript/);
      const appCode = await appResp.text();
      assert.match(appCode, /createBrowserCall|PiccoloCall|createBrowserPeer|PiccoloPeer/);
      const { spawnSync } = await import("node:child_process");
      const syntax = spawnSync(process.execPath, ["--input-type=module", "--check"], {
        input: appCode,
        stdio: "pipe",
      });
      assert.equal(syntax.status, 0, syntax.stderr?.toString() || "app.ts syntax check failed");

      const sdkResp = await fetch(`${web.url}/ts/src/browser.ts`);
      assert.equal(sdkResp.status, 200);
      assert.match(sdkResp.headers.get("content-type") ?? "", /javascript/);

      const status = (await (await fetch(`${web.url}/api/status`)).json()) as StatusResp;
      const targetWss = status.nodes.find((n) => n.id === "sfu-a")!.wss_url;

      const peer = createBrowserPeer({
        url: `ws://127.0.0.1:${web.port}/ws?target=${encodeURIComponent(targetWss)}`,
        callCid: status.call_cid,
        statsIntervalMs: 0,
        tokens: () => JSON.stringify({ user_id: "web-e2e", name: "Web E2E" }),
      });

      let rtpCount = 0;
      let sawOpus = false;
      peer.onAudioFrame((frame) => {
        rtpCount++;
        if (frame.route.codec === CodecId.Opus && frame.packet.payload.length > 0) {
          sawOpus = true;
        }
      });
      let ariaReply: string | undefined;
      let gotPong = false;
      const states: string[] = [];
      peer.on("state_changed", (ev) => states.push(ev.to));
      peer.on("custom_event", (ev) => {
        if (ev.event.name === "aria.reply") {
          ariaReply = new TextDecoder().decode(ev.event.data);
        } else if (ev.event.name === "metrics.pong") {
          gotPong = true;
        }
      });

      const info = await peer.join();
      assert.equal(info.transport, TransportKind.Ws);
      assert.equal(info.mediaCapable, true);
      const genBeforeDrop = peer.generation;

      await waitFor(5_000, "live Aria Opus RTP over web bridge", () => rtpCount >= 5 && sawOpus);

      assert.equal(
        peer.sendUnreliableEvent("metrics.ping", new TextEncoder().encode(JSON.stringify({ seq: 1 }))),
        true,
      );
      await waitFor(3_000, "metrics.pong over web bridge", () => gotPong);

      await peer.sendEvent(
        "chat.message",
        new TextEncoder().encode(JSON.stringify({ text: "hello from web", from: "web-e2e" })),
      );
      await waitFor(5_000, "aria.reply over web bridge", () => ariaReply !== undefined);
      assert.match(ariaReply!, /hello from web/);

      // Abruptly cut the active transport via POST /api/drop and verify automatic 1-RTT Resume recovery.
      const dropResp = await fetch(`${web.url}/api/drop`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ session_id: peer.sessionId }),
      });
      assert.equal(dropResp.status, 200);
      await waitFor(
        5_000,
        "peer reconnected with incremented generation",
        () => peer.state === "attached" && peer.generation > genBeforeDrop,
      );
      assert.ok(states.includes("reconnecting"), `expected reconnecting state transition, got ${states.join(",")}`);
      const rtpAfterDrop = rtpCount;
      await waitFor(5_000, "Aria Opus RTP continues after reconnect", () => rtpCount >= rtpAfterDrop + 3);

      const present = async (sid: string): Promise<boolean> => {
        const st = (await (await fetch(`${web.url}/api/status`)).json()) as StatusResp;
        return st.sessions.some((s) => s.session_id === sid);
      };
      const sid = peer.sessionId;
      assert.equal(await present(sid), true);
      await peer.leave();
      await waitFor(2_000, "session removed after leave()", async () => !(await present(sid)));

      // A closing tab only gets one synchronous close() call; it must still remove the participant.
      const tab = createBrowserCall({
        url: targetWss,
        transformUrl: (t: string) => `ws://127.0.0.1:${web.port}/ws?target=${encodeURIComponent(t)}`,
        callCid: status.call_cid,
        auth: { user_id: "web-tab" },
      });
      await tab.join();
      const tabSid = tab.sessionId!;
      assert.equal(await present(tabSid), true);
      tab.close();
      await waitFor(2_000, "session removed after close()", async () => !(await present(tabSid)));
    } finally {
      await web.close();
      sfu.stop();
    }
  });
});
