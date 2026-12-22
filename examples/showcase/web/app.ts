import {
  BrowserNetworkWatcher,
  PiccoloPeer,
  WebSocketConnector,
  type CallEvent,
  type InboundAudioFrame,
} from "/ts/src/browser.ts";

interface NodeStatus {
  id: string;
  addr: string;
  wss_url: string;
  session_count: number;
}
interface SessionStatus {
  session_id: string;
  participant_id: number;
  user_id: string;
  name: string;
  node: string;
  transport: string;
  generation: number;
  backstage: boolean;
  muted: boolean;
  pinned: boolean;
  can_publish_audio: boolean;
  audio_level: number;
  is_speaking: boolean;
  conn_quality: number;
  last_qst1: { seq: number; rtt_ms: number; max_glitch_ms: number } | null;
}
interface PendingPerm {
  session_id: string;
  participant_id: number;
  name: string;
  reason: string;
}
interface StatusResp {
  call_cid: string;
  nodes: NodeStatus[];
  quality_override: string;
  sessions: SessionStatus[];
  pending_permissions: PendingPerm[];
}

const $ = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;
const enc = new TextEncoder();
const dec = new TextDecoder();

const stateDot = $("state-dot");
const statePill = $("state-pill");
const connMeta = $("conn-meta");
const nameInput = $<HTMLInputElement>("name-input");
const urlOverride = $<HTMLInputElement>("url-override");
const joinBtn = $<HTMLButtonElement>("join-btn");
const leaveBtn = $<HTMLButtonElement>("leave-btn");
const playToggle = $<HTMLButtonElement>("play-toggle");
const micBtn = $<HTMLButtonElement>("mic-btn");
const muteBtn = $<HTMLButtonElement>("mute-btn");
const rxMeter = $("rx-meter");
const rxStats = $("rx-stats");
const codecHint = $("codec-hint");
const nodesList = $("nodes-list");
const participantsList = $("participants-list");
const reqMicBtn = $<HTMLButtonElement>("req-mic-btn");
const pendingPerms = $("pending-perms");
const chatForm = $<HTMLFormElement>("chat-form");
const chatInput = $<HTMLInputElement>("chat-input");
const chatBtn = $<HTMLButtonElement>("chat-btn");
const largeEvBtn = $<HTMLButtonElement>("large-ev-btn");
const timeline = $("timeline");

const qualityLabels = ["Poor", "Fair", "Good", "Excellent"];

let peer: PiccoloPeer | undefined;
let watcher: BrowserNetworkWatcher | undefined;
let statusData: StatusResp | undefined;
let rxPackets = 0;
let playedMs = 0;
let audioCtx: AudioContext | undefined;
let decoder: AudioDecoder | undefined;
let nextPlayTime = 0;
let speakerEnabled = false;
let micStream: MediaStream | undefined;
let micEncoder: AudioEncoder | undefined;
let micNode: AudioNode | undefined;
let micWorkletUrl: string | undefined;
const telemetryByPid = new Map<number, { conn_quality: number; is_speaking: boolean; audio_level: number }>();

const hasWebCodecs = typeof AudioDecoder !== "undefined" && typeof AudioEncoder !== "undefined";
codecHint.textContent = hasWebCodecs
  ? "WebCodecs Opus available — click Enable Speaker to hear Aria."
  : "WebCodecs AudioDecoder/AudioEncoder unavailable in this browser (signaling, telemetry, and events still work).";

function logEvent(tag: string, detail: string, isErr = false): void {
  const row = document.createElement("div");
  row.className = "tl-row";
  const t = new Date().toLocaleTimeString();
  row.innerHTML = `<span class="meta">${t}</span><span class="tl-tag ${isErr ? "tl-err" : ""}">${tag}</span><span></span>`;
  row.lastElementChild!.textContent = detail;
  timeline.prepend(row);
  while (timeline.children.length > 80) timeline.lastElementChild?.remove();
}

function setUIState(state: string): void {
  statePill.textContent = state;
  stateDot.className = `dot ${state}`;
  const active = state === "attached" || state === "handover" || state === "reconnecting";
  joinBtn.disabled = state !== "idle" && state !== "closed";
  leaveBtn.disabled = !active;
  micBtn.disabled = !active || !hasWebCodecs;
  muteBtn.disabled = !active;
  reqMicBtn.disabled = !active;
  chatBtn.disabled = !active;
  largeEvBtn.disabled = !active;
  document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((b) => (b.disabled = !active));
}

function bridgeUrl(target: string): string {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  return `${proto}//${location.host}/ws?target=${encodeURIComponent(target)}`;
}

async function postApi(path: string, body: Record<string, unknown>, label: string): Promise<void> {
  const resp = await fetch(`/api${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = (await resp.json()) as { error?: string };
  if (!resp.ok) logEvent("error", `${label}: ${data.error ?? resp.status}`, true);
  else logEvent("control", label);
  await refreshStatus();
}

function ensureAudioDecoder(): void {
  if (!speakerEnabled || !hasWebCodecs || decoder) return;
  audioCtx ??= new AudioContext({ sampleRate: 48_000 });
  void audioCtx.resume();
  nextPlayTime = audioCtx.currentTime + 0.06;
  decoder = new AudioDecoder({
    output: (data) => {
      if (!audioCtx || !speakerEnabled) {
        data.close();
        return;
      }
      const frames = data.numberOfFrames;
      const buf = audioCtx.createBuffer(1, frames, data.sampleRate);
      const ch = buf.getChannelData(0);
      data.copyTo(ch, { planeIndex: 0 });
      data.close();
      let sum = 0;
      for (let i = 0; i < ch.length; i++) sum += ch[i]! * ch[i]!;
      rxMeter.style.width = `${Math.min(100, Math.round(Math.sqrt(sum / frames) * 350))}%`;
      const src = audioCtx.createBufferSource();
      src.buffer = buf;
      src.connect(audioCtx.destination);
      const startAt = Math.max(audioCtx.currentTime + 0.01, nextPlayTime);
      src.start(startAt);
      nextPlayTime = startAt + buf.duration;
      playedMs += Math.round(buf.duration * 1000);
    },
    error: (err) => logEvent("decoder", err.message, true),
  });
  decoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 1 });
}

function onInboundAudio(frame: InboundAudioFrame): void {
  rxPackets++;
  rxStats.textContent = `${rxPackets} pkt`;
  peer?.recordRxStats({
    trackId: frame.route.trackId || 1,
    sourceEpoch: 1,
    playedMs: playedMs || rxPackets * 20,
    concealedMs: 0,
    underruns: 0,
    bufferMs: 40,
    packetsLost: 0,
    packetsRecovered: 0,
  });
  if (!speakerEnabled || !hasWebCodecs) return;
  ensureAudioDecoder();
  if (!decoder || decoder.state !== "configured") return;
  try {
    decoder.decode(
      new EncodedAudioChunk({
        type: "key",
        timestamp: rxPackets * 20_000,
        data: frame.packet.payload,
      }),
    );
  } catch {
    // ignore transient frame error during handover
  }
}

function renderStatus(st: StatusResp): void {
  statusData = st;
  nodesList.innerHTML = "";
  for (const n of st.nodes) {
    const el = document.createElement("div");
    el.className = "node-card";
    el.innerHTML = `<div class="title"><span>${n.id}</span><span class="pill">${n.session_count}</span></div><div class="mono meta">${n.addr}</div>`;
    if (peer?.sessionId) {
      const btn = document.createElement("button");
      btn.textContent = `Migrate → ${n.id}`;
      btn.style.marginTop = "8px";
      btn.onclick = () =>
        void postApi(
          "/migrate",
          { session_id: peer!.sessionId, target: n.id, transport: "wss" },
          `migrate ${n.id} (wss)`,
        );
      el.appendChild(btn);
    }
    nodesList.appendChild(el);
  }

  participantsList.innerHTML = "";
  for (const s of st.sessions) {
    const live = telemetryByPid.get(s.participant_id);
    const isSpeaking = live?.is_speaking ?? s.is_speaking;
    const level = live?.audio_level ?? s.audio_level;
    const q = qualityLabels[live?.conn_quality ?? s.conn_quality] ?? "?";
    const el = document.createElement("div");
    el.className = `participant ${isSpeaking ? "speaking" : ""}`;
    const qst = s.last_qst1 ? `QST1 #${s.last_qst1.seq} · ${s.last_qst1.rtt_ms}ms` : "no QST1";
    const badges = [
      s.node,
      s.transport.toUpperCase(),
      `g${s.generation}`,
      q,
      `lvl:${level}`,
      s.muted ? "muted" : "",
      s.pinned ? "pinned" : "",
      s.backstage ? "backstage" : "",
    ].filter(Boolean);
    el.innerHTML = `<div><strong>${s.name}</strong> <span class="mono meta">${qst}</span><div class="badges">${badges.map((b) => `<span class="pill">${b}</span>`).join("")}</div></div>`;
    const actions = document.createElement("div");
    actions.className = "row";
    const addAct = (label: string, action: string, cls = ""): void => {
      const b = document.createElement("button");
      b.textContent = label;
      if (cls) b.className = cls;
      b.onclick = () => void postApi("/moderate", { session_id: s.session_id, action }, `${action} ${s.name}`);
      actions.appendChild(b);
    };
    addAct(s.muted ? "Unmute" : "Mute", s.muted ? "unmute" : "mute");
    addAct(s.pinned ? "Unpin" : "Pin", s.pinned ? "unpin" : "pin");
    addAct(s.backstage ? "Stage" : "Backstage", s.backstage ? "backstage_off" : "backstage_on");
    if (s.session_id !== peer?.sessionId) addAct("Kick", "kick", "danger");
    el.appendChild(actions);
    participantsList.appendChild(el);
  }

  pendingPerms.innerHTML = "";
  if (st.pending_permissions.length === 0) {
    pendingPerms.innerHTML = `<span class="hint">No pending requests</span>`;
  } else {
    for (const p of st.pending_permissions) {
      const el = document.createElement("div");
      el.className = "participant";
      el.innerHTML = `<span><strong>${p.name}</strong>: ${p.reason}</span>`;
      const row = document.createElement("div");
      row.className = "row";
      for (const action of ["approve", "deny"]) {
        const b = document.createElement("button");
        b.textContent = action === "approve" ? "Approve" : "Deny";
        b.onclick = () => void postApi("/permission", { session_id: p.session_id, action }, `${action} ${p.name}`);
        row.appendChild(b);
      }
      el.appendChild(row);
      pendingPerms.appendChild(el);
    }
  }
}

async function refreshStatus(): Promise<void> {
  try {
    const resp = await fetch("/api/status");
    if (resp.ok) renderStatus((await resp.json()) as StatusResp);
  } catch {
    // ignore transient poll failures
  }
}

async function joinCall(): Promise<void> {
  await refreshStatus();
  const direct = urlOverride.value.trim();
  const useBridge = direct === "";
  const entry = useBridge
    ? bridgeUrl(statusData?.nodes[0]?.wss_url ?? "")
    : direct;
  if (!entry || entry.endsWith("target=")) {
    logEvent("error", "No SFU node found in /api/status", true);
    return;
  }

  const baseWs = new WebSocketConnector();
  const connector = {
    connect(target: string, signal: AbortSignal) {
      const rewritten = useBridge && !target.startsWith(`ws://`) && !target.includes("/ws?target=")
        ? bridgeUrl(target)
        : target;
      return baseWs.connect(rewritten, signal);
    },
  };

  peer = new PiccoloPeer({
    url: entry,
    callCid: statusData?.call_cid ?? "default:piccolo-showcase",
    connector,
    tokens: () => JSON.stringify({ user_id: "web-guest", name: nameInput.value.trim() || "Web Guest" }),
    statsIntervalMs: 2_000,
  });
  peer.onAudioFrame(onInboundAudio);
  peer.on("state_changed", (ev) => {
    setUIState(ev.to);
    logEvent("state", `${ev.from} → ${ev.to}`);
  });
  peer.on("attached", (ev) => {
    connMeta.textContent = `${ev.info.transport.toUpperCase()} · gen ${ev.info.generation} · epoch ${ev.info.epoch}`;
    logEvent("attached", `${ev.info.sessionId} via ${ev.info.transport} (media=${ev.info.mediaCapable})`);
    void refreshStatus();
  });
  peer.onGrantsChanged((g) => {
    reqMicBtn.disabled = g.canPublishAudio;
    logEvent("grants", `canPublishAudio=${g.canPublishAudio}`);
  });
  peer.onRemoteMute((rm) => {
    muteBtn.textContent = "Unmute";
    logEvent("remote_mute", `track=${rm.trackId} reason=${rm.reason}`);
  });
  peer.on("session_update", (ev) => {
    if (ev.update.publishOptions?.some((o) => o.paused)) muteBtn.textContent = "Unmute";
  });
  peer.on("custom_event", (ev: Extract<CallEvent, { type: "custom_event" }>) => {
    if (ev.event.name === "call.telemetry") {
      try {
        const tele = JSON.parse(dec.decode(ev.event.data)) as {
          participants: Array<{ participant_id: number; conn_quality: number; is_speaking: boolean; audio_level: number }>;
        };
        for (const p of tele.participants) telemetryByPid.set(p.participant_id, p);
        if (statusData) renderStatus(statusData);
      } catch {
        // ignore malformed telemetry
      }
      return;
    }
    const preview = ev.event.data.length > 160
      ? `${ev.event.data.length} bytes`
      : dec.decode(ev.event.data);
    logEvent(ev.reliable ? ev.event.name : `${ev.event.name}*`, preview);
  });
  peer.on("error", (ev) => logEvent("error", ev.error.message, true));
  peer.on("closed", (ev) => {
    setUIState("closed");
    logEvent("closed", `code=${ev.code}`);
  });

  watcher = new BrowserNetworkWatcher(peer.client);
  watcher.start();
  await peer.join();
}

async function stopMic(): Promise<void> {
  micNode?.disconnect();
  micNode = undefined;
  if (micWorkletUrl) {
    URL.revokeObjectURL(micWorkletUrl);
    micWorkletUrl = undefined;
  }
  micEncoder?.close();
  micEncoder = undefined;
  micStream?.getTracks().forEach((t) => t.stop());
  micStream = undefined;
  micBtn.textContent = "Publish Mic";
}

playToggle.onclick = () => {
  speakerEnabled = !speakerEnabled;
  playToggle.textContent = speakerEnabled ? "Disable Speaker" : "Enable Speaker";
  if (speakerEnabled) ensureAudioDecoder();
};

joinBtn.onclick = () => void joinCall().catch((e) => logEvent("error", String(e), true));
leaveBtn.onclick = () => {
  void stopMic();
  watcher?.stop();
  void peer?.leave();
  peer = undefined;
  void refreshStatus();
};

micBtn.onclick = () => {
  void (async () => {
    if (!peer || !hasWebCodecs) return;
    if (micStream) {
      await stopMic();
      await peer.unpublishAudio();
      return;
    }
    micStream = await navigator.mediaDevices.getUserMedia({ audio: true });
    await peer.publishAudio({ dtx: true });
    audioCtx ??= new AudioContext({ sampleRate: 48_000 });
    micEncoder = new AudioEncoder({
      output: (chunk) => {
        const buf = new Uint8Array(chunk.byteLength);
        chunk.copyTo(buf);
        peer?.sendAudioFrame(buf, 960);
      },
      error: (err) => logEvent("encoder", err.message, true),
    });
    micEncoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 1, bitrate: 32_000 });
    const src = audioCtx.createMediaStreamSource(micStream);
    let ts = 0;
    const encodeSamples = (samples: Float32Array, sampleRate: number): void => {
      if (!micEncoder || micEncoder.state !== "configured" || peer?.isMuted) return;
      micEncoder.encode(
        new AudioData({
          format: "f32",
          sampleRate,
          numberOfFrames: samples.length,
          numberOfChannels: 1,
          timestamp: ts,
          data: samples,
        }),
      );
      ts += Math.round((samples.length / sampleRate) * 1_000_000);
    };
    if (audioCtx.audioWorklet) {
      const procCode = `class PcmTap extends AudioWorkletProcessor { process(inputs) { const ch = inputs[0]?.[0]; if (ch) this.port.postMessage(ch.slice()); return true; } } registerProcessor("pcm-tap", PcmTap);`;
      micWorkletUrl = URL.createObjectURL(new Blob([procCode], { type: "text/javascript" }));
      await audioCtx.audioWorklet.addModule(micWorkletUrl);
      const worklet = new AudioWorkletNode(audioCtx, "pcm-tap");
      worklet.port.onmessage = (ev: MessageEvent<Float32Array>) => encodeSamples(ev.data, audioCtx!.sampleRate);
      src.connect(worklet);
      micNode = worklet;
    } else {
      const script = audioCtx.createScriptProcessor(1024, 1, 1);
      script.onaudioprocess = (ev) => encodeSamples(ev.inputBuffer.getChannelData(0), ev.inputBuffer.sampleRate);
      src.connect(script);
      script.connect(audioCtx.destination);
      micNode = script;
    }
    micBtn.textContent = "Unpublish Mic";
  })().catch((e) => logEvent("mic", String(e), true));
};

muteBtn.onclick = () => {
  if (!peer) return;
  const next = !peer.isMuted;
  void peer.setMuted(next);
  muteBtn.textContent = next ? "Unmute" : "Mute";
};

reqMicBtn.onclick = () =>
  void peer?.sendEvent("permission.request", enc.encode(JSON.stringify({ reason: "Requesting mic from Web" })));

chatForm.onsubmit = (e) => {
  e.preventDefault();
  const text = chatInput.value.trim();
  if (!text || !peer) return;
  chatInput.value = "";
  void peer.sendEvent("chat.message", enc.encode(JSON.stringify({ text, from: nameInput.value || "web" })));
  logEvent("sent", text);
};

document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((btn) => {
  btn.onclick = () => {
    const emoji = btn.dataset.emoji ?? "🔥";
    peer?.sendUnreliableEvent("reaction.burst", enc.encode(JSON.stringify({ emoji })));
    logEvent("reaction*", emoji);
  };
});

largeEvBtn.onclick = () => {
  if (!peer) return;
  const payload = new Uint8Array(48 * 1024);
  for (let i = 0; i < payload.length; i++) payload[i] = (i * 31 + 7) & 0xff;
  void peer.sendEvent("large.from-web", payload).then(() => logEvent("sent", "48 KiB fragmented event"));
};

document.querySelectorAll<HTMLButtonElement>(".q-btn").forEach((btn) => {
  btn.onclick = () => void postApi("/quality", { level: btn.dataset.level ?? "" }, `quality=${btn.dataset.level}`);
});

void refreshStatus();
setInterval(() => void refreshStatus(), 2_000);
