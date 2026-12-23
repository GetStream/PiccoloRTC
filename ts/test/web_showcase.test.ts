import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { startWebShowcaseServer } from "../../examples/showcase/web/server.ts";
import { createBrowserPeer } from "../src/browser.ts";
import { CodecId, TransportKind } from "../src/types.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const sfuDir = path.resolve(__dirname, "../../examples/showcase/sfu");

interface StatusResp {
  call_cid: string;
  nodes: Array<{ id: string; addr: string; wss_url: string }>;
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
      assert.match(await appResp.text(), /createBrowserCall|PiccoloCall|createBrowserPeer|PiccoloPeer/);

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
      peer.on("custom_event", (ev) => {
        if (ev.event.name === "aria.reply") {
          ariaReply = new TextDecoder().decode(ev.event.data);
        }
      });

      const info = await peer.join();
      assert.equal(info.transport, TransportKind.Ws);
      assert.equal(info.mediaCapable, true);

      await waitFor(5_000, "live Aria Opus RTP over web bridge", () => rtpCount >= 5 && sawOpus);

      await peer.sendEvent(
        "chat.message",
        new TextEncoder().encode(JSON.stringify({ text: "hello from web", from: "web-e2e" })),
      );
      await waitFor(5_000, "aria.reply over web bridge", () => ariaReply !== undefined);
      assert.match(ariaReply!, /hello from web/);

      await peer.leave();
    } finally {
      await web.close();
      sfu.stop();
    }
  });
});
