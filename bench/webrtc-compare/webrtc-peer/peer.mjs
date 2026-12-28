import fs from "node:fs";
import { chromium } from "playwright";

function parseArgs(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i += 2) {
    const k = argv[i];
    if (!k?.startsWith("--")) throw new Error(`expected --flag, got ${k}`);
    args[k.slice(2)] = argv[i + 1];
  }
  return args;
}

function req(args, key) {
  const v = args[key];
  if (!v) throw new Error(`missing --${key}`);
  return v;
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitForFile(p, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fs.existsSync(p)) return;
    await sleep(5);
  }
  throw new Error(`timed out waiting for ${p}`);
}

function writeWavMonoI16Bytes(path, sampleRate, pcmBytes) {
  const dataBytes = pcmBytes.length;
  const header = Buffer.alloc(44);
  header.write("RIFF", 0);
  header.writeUInt32LE(36 + dataBytes, 4);
  header.write("WAVE", 8);
  header.write("fmt ", 12);
  header.writeUInt32LE(16, 16);
  header.writeUInt16LE(1, 20);
  header.writeUInt16LE(1, 22);
  header.writeUInt32LE(sampleRate, 24);
  header.writeUInt32LE(sampleRate * 2, 28);
  header.writeUInt16LE(2, 32);
  header.writeUInt16LE(16, 34);
  header.write("data", 36);
  header.writeUInt32LE(dataBytes, 40);
  fs.writeFileSync(path, Buffer.concat([header, pcmBytes]));
}

function writeFileAtomic(path, content) {
  const tmp = `${path}.tmp`;
  fs.writeFileSync(tmp, content);
  fs.renameSync(tmp, path);
}

async function postJson(url, body, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  const payload = JSON.stringify(body);
  let lastErr = null;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: payload,
        signal: AbortSignal.timeout(2500),
      });
      if (res.ok) return;
      lastErr = new Error(`POST ${url} -> ${res.status}`);
    } catch (err) {
      lastErr = err;
    }
    await sleep(50);
  }
  throw lastErr || new Error(`timed out posting ${url}`);
}

async function pollJson(url, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(2500) });
      if (res.status === 200) return res.json();
    } catch {
      // Retry transient fetch error until deadline.
    }
    await sleep(5);
  }
  throw new Error(`timed out polling ${url}`);
}

function startCandidatePump(page, signalUrl, sendPath, recvPath, state) {
  let stop = false;
  let since = 0;
  const pump = (async () => {
    while (!stop) {
      try {
        const res = await fetch(`${signalUrl}${recvPath}?since=${since}`, { signal: AbortSignal.timeout(1500) });
        if (res.status === 200) {
          const data = await res.json();
          const cands = data.candidates || [];
          if (cands.length > 0) {
            const applied = await page.evaluate(async (items) => {
              if (!window.__bench) return false;
              const { pc, pendingRemote } = window.__bench;
              for (const cand of items) {
                if (pc.remoteDescription) {
                  try {
                    await pc.addIceCandidate(cand);
                  } catch {
                    // Ignore stale candidate from previous ICE generation.
                  }
                } else {
                  pendingRemote.push(cand);
                }
              }
              return true;
            }, cands);
            if (applied) since = data.next ?? since + cands.length;
          }
        }
      } catch {
        // Ignore transient poll errors while ICE transitions.
      }
      await sleep(10);
    }
  })();
  state.sendCandidate = (cand) => {
    postJson(`${signalUrl}${sendPath}`, cand, 15_000).catch(() => {});
  };
  return () => {
    stop = true;
    return pump.catch(() => {});
  };
}

const args = parseArgs(process.argv.slice(2));
const role = req(args, "role");
const signalUrl = req(args, "signal-url").replace(/\/$/, "");
const metaOut = req(args, "meta-out");
const readyFile = req(args, "ready-file");
const goFile = req(args, "go-file");
const turnUrl = args["turn-url"] || "";
const turnUser = args["turn-user"] || "";
const turnPass = args["turn-pass"] || "";
const netchangeFile = args["netchange-file"] || "";

const iceServers = turnUrl
  ? [{ urls: [turnUrl], username: turnUser, credential: turnPass }]
  : [];

const browser = await chromium.launch({
  headless: true,
  args: [
    "--use-fake-ui-for-media-stream",
    "--autoplay-policy=no-user-gesture-required",
    "--no-sandbox",
    "--disable-dev-shm-usage",
    "--disable-background-timer-throttling",
    "--disable-renderer-backgrounding",
  ],
});

try {
  const context = await browser.newContext();
  const page = await context.newPage();
  const bridge = {};
  await page.exposeFunction("__benchEmitCand", (cand) => {
    if (bridge.sendCandidate) bridge.sendCandidate(cand);
  });

  // Serve over http://127.0.0.1 so AudioWorklet has a secure context.
  await page.route("http://127.0.0.1/", (route) =>
    route.fulfill({
      contentType: "text/html",
      body: "<!doctype html><html><body><audio id='sink' autoplay muted playsinline></audio></body></html>",
    }),
  );
  await page.goto("http://127.0.0.1/");

  const helperScript = `
    function mungeOpusFmtp(sdp) {
      const lines = sdp.split(/\\r?\\n/);
      let opusPt = null;
      for (const l of lines) {
        const m = l.match(/^a=rtpmap:(\\d+) opus\\/48000\\/2/i);
        if (m) { opusPt = m[1]; break; }
      }
      if (!opusPt) return sdp;
      const desired = {
        minptime: "10",
        useinbandfec: "1",
        usedtx: "1",
        maxaveragebitrate: "32000",
        stereo: "0",
        "sprop-stereo": "0",
      };
      let found = false;
      const out = lines.map((l) => {
        if (!l.startsWith("a=fmtp:" + opusPt + " ")) return l;
        found = true;
        const raw = l.slice(("a=fmtp:" + opusPt + " ").length);
        const kv = {};
        for (const part of raw.split(";")) {
          const [k, v] = part.trim().split("=");
          if (k) kv[k] = v ?? "";
        }
        Object.assign(kv, desired);
        return "a=fmtp:" + opusPt + " " + Object.entries(kv).map(([k, v]) => k + "=" + v).join(";");
      });
      if (!found) {
        const idx = out.findIndex((l) => l.startsWith("a=rtpmap:" + opusPt + " "));
        if (idx >= 0) {
          const params = Object.entries(desired).map(([k, v]) => k + "=" + v).join(";");
          out.splice(idx + 1, 0, "a=fmtp:" + opusPt + " " + params);
        }
      }
      return out.join("\\r\\n");
    }

    function preferAudioRed(transceiver) {
      if (!transceiver || typeof transceiver.setCodecPreferences !== "function") return null;
      const caps = RTCRtpSender.getCapabilities && RTCRtpSender.getCapabilities("audio");
      if (!caps || !caps.codecs || caps.codecs.length === 0) return null;
      const red = caps.codecs.filter((c) => c.mimeType.toLowerCase() === "audio/red");
      const opus = caps.codecs.filter((c) => c.mimeType.toLowerCase() === "audio/opus");
      const rest = caps.codecs.filter((c) => {
        const m = c.mimeType.toLowerCase();
        return m !== "audio/red" && m !== "audio/opus";
      });
      if (red.length === 0 || opus.length === 0) return { applied: false, codecs: caps.codecs };
      const ordered = [...red, ...opus, ...rest];
      transceiver.setCodecPreferences(ordered);
      return { applied: true, redFirst: ordered[0].mimeType.toLowerCase() === "audio/red", codecs: ordered };
    }

    function summarizeSdp(sdp) {
      if (!sdp) {
        return { red: false, redFirst: false, opusPt: null, redPt: null, opusFmtp: "", hasAudioRtx: false, hasAudioNackFb: false };
      }
      const lines = sdp.split(/\\r?\\n/);
      const mLine = lines.find((l) => l.startsWith("m=audio ")) || "";
      const mPts = mLine.trim().split(/\\s+/).slice(3);
      let redPt = null;
      let opusPt = null;
      let hasAudioRtx = false;
      for (const l of lines) {
        const rm = l.match(/^a=rtpmap:(\\d+) red\\/48000\\/2/i);
        if (rm && !redPt) redPt = rm[1];
        const om = l.match(/^a=rtpmap:(\\d+) opus\\/48000\\/2/i);
        if (om && !opusPt) opusPt = om[1];
        if (/^a=rtpmap:\\d+ rtx\\/48000/i.test(l)) hasAudioRtx = true;
      }
      const fmtp = opusPt ? (lines.find((l) => l.startsWith("a=fmtp:" + opusPt + " ")) || "") : "";
      const hasAudioNackFb = lines.some((l) => /^a=rtcp-fb:(\\d+|\\*) nack(\\s|$)/i.test(l));
      const redIdx = redPt ? mPts.indexOf(redPt) : -1;
      const opusIdx = opusPt ? mPts.indexOf(opusPt) : -1;
      return {
        red: !!redPt,
        redFirst: redIdx >= 0 && (opusIdx < 0 || redIdx < opusIdx),
        redPt,
        opusPt,
        opusFmtp: fmtp,
        hasAudioRtx,
        hasAudioNackFb,
      };
    }

    async function flushPendingCandidates(pc, pending) {
      while (pending.length > 0) {
        const cand = pending.shift();
        try {
          await pc.addIceCandidate(cand);
        } catch {
          // Ignore stale candidate from previous generation.
        }
      }
    }

    function waitConnected(pc, timeoutMs = 20000) {
      if (pc.connectionState === "connected") return Promise.resolve();
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("pc connect timeout, state=" + pc.connectionState + ", ice=" + pc.iceConnectionState)), timeoutMs);
        const onState = () => {
          if (pc.connectionState === "connected") {
            clearTimeout(timer);
            pc.removeEventListener("connectionstatechange", onState);
            resolve();
          } else if (pc.connectionState === "failed") {
            clearTimeout(timer);
            pc.removeEventListener("connectionstatechange", onState);
            reject(new Error("pc connectionState=failed"));
          }
        };
        pc.addEventListener("connectionstatechange", onState);
      });
    }

    async function collectStats(pc) {
      const report = await pc.getStats();
      const inbound = [];
      const outbound = [];
      const codecs = new Map();
      const candidates = new Map();
      const pairs = new Map();
      let selectedPairId = null;
      report.forEach((s) => {
        if (s.type === "codec") codecs.set(s.id, { mimeType: s.mimeType, payloadType: s.payloadType, sdpFmtpLine: s.sdpFmtpLine });
        else if (s.type === "local-candidate" || s.type === "remote-candidate") candidates.set(s.id, s);
        else if (s.type === "candidate-pair") pairs.set(s.id, s);
        else if (s.type === "transport" && s.selectedCandidatePairId) selectedPairId = s.selectedCandidatePairId;
      });
      report.forEach((s) => {
        if (s.type === "inbound-rtp" && s.kind === "audio") {
          inbound.push({
            codecId: s.codecId,
            codec: codecs.get(s.codecId) || null,
            packetsReceived: s.packetsReceived,
            packetsLost: s.packetsLost,
            bytesReceived: s.bytesReceived,
            jitter: s.jitter,
            nackCount: s.nackCount,
            concealedSamples: s.concealedSamples,
            silentConcealedSamples: s.silentConcealedSamples,
            concealmentEvents: s.concealmentEvents,
            totalSamplesReceived: s.totalSamplesReceived,
            jitterBufferDelay: s.jitterBufferDelay,
            jitterBufferEmittedCount: s.jitterBufferEmittedCount,
            jitterBufferTargetDelay: s.jitterBufferTargetDelay,
            packetsDiscarded: s.packetsDiscarded,
          });
        } else if (s.type === "outbound-rtp" && s.kind === "audio") {
          outbound.push({
            codecId: s.codecId,
            codec: codecs.get(s.codecId) || null,
            packetsSent: s.packetsSent,
            bytesSent: s.bytesSent,
            nackCount: s.nackCount,
            retransmittedPacketsSent: s.retransmittedPacketsSent,
            retransmittedBytesSent: s.retransmittedBytesSent,
            targetBitrate: s.targetBitrate,
          });
        }
      });
      let p = selectedPairId ? pairs.get(selectedPairId) : null;
      if (!p) {
        pairs.forEach((candPair) => {
          if (!p && candPair.nominated && candPair.state === "succeeded") p = candPair;
        });
      }
      let selectedPair = null;
      if (p) {
        const lc = candidates.get(p.localCandidateId) || {};
        const rc = candidates.get(p.remoteCandidateId) || {};
        selectedPair = {
          id: p.id,
          currentRoundTripTime: p.currentRoundTripTime,
          bytesSent: p.bytesSent,
          bytesReceived: p.bytesReceived,
          localCandidateType: lc.candidateType,
          localProtocol: lc.protocol,
          localAddress: lc.address,
          relayProtocol: lc.relayProtocol,
          remoteCandidateType: rc.candidateType,
          remoteProtocol: rc.protocol,
          remoteAddress: rc.address,
        };
      }
      return { inbound, outbound, selectedPair };
    }
  `;
  await page.addScriptTag({ content: helperScript });

  if (role === "sender") {
    const inputWav = req(args, "input-wav");
    const wavB64 = fs.readFileSync(inputWav).toString("base64");
    const stopCandPump = startCandidatePump(page, signalUrl, "/cand_s", "/cand_r", bridge);

    const initInfo = await page.evaluate(
      async ({ wavB64, iceServers }) => {
        const raw = Uint8Array.from(atob(wavB64), (c) => c.charCodeAt(0));
        const ctx = new AudioContext({ sampleRate: 48000 });
        await ctx.resume();
        const audioBuf = await ctx.decodeAudioData(raw.buffer.slice(0));
        const dest = ctx.createMediaStreamDestination();
        const keepAlive = ctx.createConstantSource();
        const zeroGain = ctx.createGain();
        zeroGain.gain.value = 0;
        keepAlive.connect(zeroGain).connect(dest);
        keepAlive.start();

        const pc = new RTCPeerConnection({ iceServers });
        const pendingRemote = [];
        pc.onicecandidate = (ev) => {
          if (ev.candidate) window.__benchEmitCand(ev.candidate.toJSON());
        };
        dest.stream.getAudioTracks().forEach((tr) => pc.addTrack(tr, dest.stream));
        const audioTr = pc.getTransceivers().find((t) => t.sender?.track?.kind === "audio");
        const codecPref = preferAudioRed(audioTr);

        const tJoin = performance.now();
        const offer = await pc.createOffer({ offerToReceiveAudio: false });
        offer.sdp = mungeOpusFmtp(offer.sdp);
        await pc.setLocalDescription(offer);

        window.__bench = { ctx, audioBuf, dest, pc, tJoin, pendingRemote, audioTr };
        return {
          sdp: pc.localDescription.sdp,
          type: pc.localDescription.type,
          sampleRate: ctx.sampleRate,
          durationSec: audioBuf.duration,
          codecPrefApplied: !!codecPref?.applied,
          redFirstPref: !!codecPref?.redFirst,
        };
      },
      { wavB64, iceServers },
    );

    await postJson(`${signalUrl}/offer`, { sdp: initInfo.sdp, type: initInfo.type });
    const answer = await pollJson(`${signalUrl}/answer`);

    const connInfo = await page.evaluate(async (answer) => {
      const { pc, tJoin, pendingRemote } = window.__bench;
      answer.sdp = mungeOpusFmtp(answer.sdp);
      await pc.setRemoteDescription(answer);
      await flushPendingCandidates(pc, pendingRemote);
      await waitConnected(pc);
      const joinMs = performance.now() - tJoin;
      const sdpInfo = summarizeSdp(pc.currentRemoteDescription?.sdp || "");
      return { joinMs, sdpInfo };
    }, answer);

    await sleep(250);
    writeFileAtomic(readyFile, "ready\n");
    await waitForFile(goFile);

    const runMeta = await page.evaluate(async () => {
      const { ctx, audioBuf, dest, pc } = window.__bench;
      const t0 = performance.now();
      let disconnectCount = 0;
      let reconnectCount = 0;
      let inOutage = false;
      const stateTransitions = [];
      const recordState = () => {
        const cs = pc.connectionState;
        const ics = pc.iceConnectionState;
        stateTransitions.push({ t_ms: Math.round(performance.now() - t0), connectionState: cs, iceConnectionState: ics });
        const bad = cs === "disconnected" || cs === "failed" || ics === "disconnected" || ics === "failed";
        const good = cs === "connected" || ics === "connected" || ics === "completed";
        if (bad && !inOutage) {
          inOutage = true;
          disconnectCount++;
        } else if (good && inOutage) {
          inOutage = false;
          reconnectCount++;
        }
      };
      pc.addEventListener("connectionstatechange", recordState);
      pc.addEventListener("iceconnectionstatechange", recordState);

      const src = ctx.createBufferSource();
      src.buffer = audioBuf;
      src.connect(dest);
      const sendStartUnixMs = performance.timeOrigin + performance.now();
      src.start();
      const totalWaitMs = Math.ceil(audioBuf.duration * 1000) + 1500;
      window.__bench.sendEndAt = performance.now() + totalWaitMs;
      window.__bench.sendStartUnixMs = sendStartUnixMs;
      window.__bench.lifecycle = {
        get: () => ({ disconnectCount, reconnectCount, stateTransitions }),
      };
      return { sendStartUnixMs };
    });

    let reofferHandled = false;
    while (true) {
      const remaining = await page.evaluate(() => Math.max(0, window.__bench.sendEndAt - performance.now()));
      if (remaining <= 0) break;
      if (!reofferHandled) {
        try {
          const r = await fetch(`${signalUrl}/reoffer`, { signal: AbortSignal.timeout(2000) });
          if (r.status === 200) {
            const reoffer = await r.json();
            const reanswer = await page.evaluate(async (offer) => {
              const { pc, pendingRemote, audioTr } = window.__bench;
              preferAudioRed(audioTr);
              offer.sdp = mungeOpusFmtp(offer.sdp);
              await pc.setRemoteDescription(offer);
              await flushPendingCandidates(pc, pendingRemote);
              const ans = await pc.createAnswer();
              ans.sdp = mungeOpusFmtp(ans.sdp);
              await pc.setLocalDescription(ans);
              return { sdp: pc.localDescription.sdp, type: pc.localDescription.type };
            }, reoffer);
            await postJson(`${signalUrl}/reanswer`, reanswer);
            reofferHandled = true;
          }
        } catch {
          // Retry on next loop iteration while playback continues.
        }
      }
      await sleep(Math.min(15, remaining));
    }

    await stopCandPump();
    const senderDone = await page.evaluate(async () => {
      const { ctx, pc, lifecycle } = window.__bench;
      const stats = await collectStats(pc);
      const lc = lifecycle.get();
      pc.close();
      await ctx.close();
      return { stats, lc };
    });

    const meta = {
      role: "sender",
      stack: "webrtc",
      join_ms: connInfo.joinMs,
      send_start_unix_ms: runMeta.sendStartUnixMs,
      audio_ctx_sample_rate: initInfo.sampleRate,
      codec_pref_applied: initInfo.codecPrefApplied,
      red_first_pref: initInfo.redFirstPref,
      negotiated: connInfo.sdpInfo,
      stats: senderDone.stats,
      disconnect_count: senderDone.lc.disconnectCount,
      reconnect_count: senderDone.lc.reconnectCount,
      state_transitions: senderDone.lc.stateTransitions,
      codec: `${connInfo.sdpInfo.opusFmtp}${connInfo.sdpInfo.red ? " + audio/red" : ""}`,
    };
    writeFileAtomic(metaOut, JSON.stringify(meta, null, 2));
  } else if (role === "receiver") {
    const outputWav = req(args, "output-wav");
    const durationMs = Number(req(args, "duration-ms"));
    const stopCandPump = startCandidatePump(page, signalUrl, "/cand_r", "/cand_s", bridge);
    const offer = await pollJson(`${signalUrl}/offer`);

    const ansInfo = await page.evaluate(
      async ({ offer, iceServers }) => {
        const ctx = new AudioContext({ sampleRate: 48000 });
        await ctx.resume();

        const workletCode = `
          class Tap extends AudioWorkletProcessor {
            constructor() {
              super();
              this.recording = false;
              this.port.onmessage = (e) => {
                if (e.data === "start") this.recording = true;
                else if (e.data === "stop") this.recording = false;
              };
            }
            process(inputs) {
              const inp = inputs[0];
              if (this.recording && inp && inp[0]) {
                this.port.postMessage(new Float32Array(inp[0]));
              }
              return true;
            }
          }
          registerProcessor("bench-tap", Tap);
        `;
        const blobUrl = URL.createObjectURL(new Blob([workletCode], { type: "text/javascript" }));
        await ctx.audioWorklet.addModule(blobUrl);
        URL.revokeObjectURL(blobUrl);

        const tap = new AudioWorkletNode(ctx, "bench-tap", {
          numberOfInputs: 1,
          numberOfOutputs: 0,
        });
        const chunks = [];
        tap.port.onmessage = (e) => chunks.push(e.data);

        const pc = new RTCPeerConnection({ iceServers });
        const pendingRemote = [];
        pc.onicecandidate = (ev) => {
          if (ev.candidate) window.__benchEmitCand(ev.candidate.toJSON());
        };
        const tJoin = performance.now();
        let trackReadyResolve;
        const trackReady = new Promise((r) => (trackReadyResolve = r));
        pc.ontrack = (ev) => {
          const stream = ev.streams[0] || new MediaStream([ev.track]);
          const el = document.getElementById("sink");
          el.srcObject = stream;
          el.play().catch(() => {});
          const src = ctx.createMediaStreamSource(stream);
          src.connect(tap);
          trackReadyResolve();
        };

        offer.sdp = mungeOpusFmtp(offer.sdp);
        await pc.setRemoteDescription(offer);
        await flushPendingCandidates(pc, pendingRemote);
        const audioTr = pc.getTransceivers().find((t) => t.receiver?.track?.kind === "audio");
        const codecPref = preferAudioRed(audioTr);
        const answer = await pc.createAnswer();
        answer.sdp = mungeOpusFmtp(answer.sdp);
        await pc.setLocalDescription(answer);

        window.__bench = { ctx, pc, tap, chunks, tJoin, trackReady, pendingRemote, audioTr };
        return {
          sdp: pc.localDescription.sdp,
          type: pc.localDescription.type,
          sampleRate: ctx.sampleRate,
          codecPrefApplied: !!codecPref?.applied,
          redFirstPref: !!codecPref?.redFirst,
        };
      },
      { offer, iceServers },
    );

    await postJson(`${signalUrl}/answer`, { sdp: ansInfo.sdp, type: ansInfo.type });

    const connInfo = await page.evaluate(async () => {
      const { pc, tJoin, trackReady } = window.__bench;
      await Promise.all([waitConnected(pc), trackReady]);
      const joinMs = performance.now() - tJoin;
      const sdpInfo = summarizeSdp(pc.currentLocalDescription?.sdp || "");
      return { joinMs, sdpInfo };
    });

    await sleep(250);
    writeFileAtomic(readyFile, "ready\n");
    await waitForFile(goFile);

    const recvInit = await page.evaluate(async (durationMs) => {
      const { pc, tap } = window.__bench;
      const t0 = performance.now();
      let disconnectCount = 0;
      let reconnectCount = 0;
      let inOutage = false;
      const stateTransitions = [];
      const recordState = () => {
        const cs = pc.connectionState;
        const ics = pc.iceConnectionState;
        stateTransitions.push({ t_ms: Math.round(performance.now() - t0), connectionState: cs, iceConnectionState: ics });
        const bad = cs === "disconnected" || cs === "failed" || ics === "disconnected" || ics === "failed";
        const good = cs === "connected" || ics === "connected" || ics === "completed";
        if (bad && !inOutage) {
          inOutage = true;
          disconnectCount++;
        } else if (good && inOutage) {
          inOutage = false;
          reconnectCount++;
        }
      };
      pc.addEventListener("connectionstatechange", recordState);
      pc.addEventListener("iceconnectionstatechange", recordState);

      const statsBefore = await collectStats(pc);
      const recvStartUnixMs = performance.timeOrigin + performance.now();
      tap.port.postMessage("start");
      window.__bench.recvEndAt = performance.now() + durationMs;
      window.__bench.lifecycle = {
        get: () => ({ disconnectCount, reconnectCount, stateTransitions }),
      };
      return { recvStartUnixMs, statsBefore };
    }, durationMs);

    let netchangeTriggeredUnixMs = null;
    let iceRestartCount = 0;
    let iceRestartMs = null;
    let iceRestartError = null;
    let netchangeDone = false;
    while (true) {
      const remaining = await page.evaluate(() => Math.max(0, window.__bench.recvEndAt - performance.now()));
      if (remaining <= 0) break;
      if (netchangeFile && !netchangeDone && fs.existsSync(netchangeFile)) {
        netchangeDone = true;
        netchangeTriggeredUnixMs = Date.now();
        const tRestart = Date.now();
        try {
          const prevPairId = await page.evaluate(async () => (await collectStats(window.__bench.pc)).selectedPair?.id || null);
          const reoffer = await page.evaluate(async () => {
            const { pc, audioTr } = window.__bench;
            preferAudioRed(audioTr);
            if (typeof pc.restartIce === "function") pc.restartIce();
            const offer = await pc.createOffer({ iceRestart: true });
            offer.sdp = mungeOpusFmtp(offer.sdp);
            await pc.setLocalDescription(offer);
            return { sdp: pc.localDescription.sdp, type: pc.localDescription.type };
          });
          await postJson(`${signalUrl}/reoffer`, reoffer);
          const reanswer = await pollJson(`${signalUrl}/reanswer`, 8000);
          await page.evaluate(async ({ ans, prevPairId }) => {
            const { pc, pendingRemote } = window.__bench;
            ans.sdp = mungeOpusFmtp(ans.sdp);
            await pc.setRemoteDescription(ans);
            await flushPendingCandidates(pc, pendingRemote);
            await waitConnected(pc, 8000);
            const deadline = performance.now() + 8000;
            while (performance.now() < deadline) {
              const st = await collectStats(pc);
              if (st.selectedPair && (!prevPairId || st.selectedPair.id !== prevPairId)) break;
              await new Promise((r) => setTimeout(r, 25));
            }
          }, { ans: reanswer, prevPairId });
          iceRestartCount++;
          iceRestartMs = Date.now() - tRestart;
        } catch (err) {
          iceRestartError = String(err);
        }
      }
      await sleep(Math.min(10, remaining));
    }

    await stopCandPump();
    const runResult = await page.evaluate(async () => {
      const { ctx, pc, tap, chunks, lifecycle } = window.__bench;
      tap.port.postMessage("stop");
      await new Promise((r) => setTimeout(r, 50));
      const statsAfter = await collectStats(pc);
      const lc = lifecycle.get();
      let total = 0;
      for (const c of chunks) total += c.length;
      const merged = new Float32Array(total);
      let off = 0;
      for (const c of chunks) {
        merged.set(c, off);
        off += c.length;
      }
      pc.close();
      await ctx.close();
      const i16 = new Int16Array(merged.length);
      for (let i = 0; i < merged.length; i++) {
        i16[i] = Math.round(Math.max(-1, Math.min(1, merged[i])) * 32767);
      }
      const bytes = new Uint8Array(i16.buffer);
      let bin = "";
      const step = 0x8000;
      for (let i = 0; i < bytes.length; i += step) {
        bin += String.fromCharCode(...bytes.subarray(i, i + step));
      }
      return {
        sampleCount: merged.length,
        pcmI16B64: btoa(bin),
        statsAfter,
        lc,
      };
    });

    const pcmBytes = Buffer.from(runResult.pcmI16B64, "base64");
    writeWavMonoI16Bytes(outputWav, ansInfo.sampleRate, pcmBytes);

    const meta = {
      role: "receiver",
      stack: "webrtc",
      join_ms: connInfo.joinMs,
      recv_start_unix_ms: recvInit.recvStartUnixMs,
      audio_ctx_sample_rate: ansInfo.sampleRate,
      samples_written: pcmBytes.length / 2,
      codec_pref_applied: ansInfo.codecPrefApplied,
      red_first_pref: ansInfo.redFirstPref,
      negotiated: connInfo.sdpInfo,
      stats_before: recvInit.statsBefore,
      stats_after: runResult.statsAfter,
      disconnect_count: runResult.lc.disconnectCount,
      reconnect_count: runResult.lc.reconnectCount,
      ice_restart_count: iceRestartCount,
      ice_restart_ms: iceRestartMs,
      ice_restart_error: iceRestartError,
      netchange_triggered_unix_ms: netchangeTriggeredUnixMs,
      state_transitions: runResult.lc.stateTransitions,
      codec: `${connInfo.sdpInfo.opusFmtp}${connInfo.sdpInfo.red ? " + audio/red" : ""}`,
    };
    writeFileAtomic(metaOut, JSON.stringify(meta, null, 2));
  } else {
    throw new Error(`unknown --role ${role}`);
  }
} finally {
  await browser.close();
}
