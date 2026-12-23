import { WebOpusAudio } from "/audio.ts";
import {
  BrowserNetworkWatcher,
  PiccoloPeer,
  WebSocketConnector,
  type CallEvent,
  type InboundAudioFrame,
} from "/ts/src/browser.ts";

interface NodeStatus { id: string; addr: string; wss_url: string; session_count: number; }
interface SessionStatus {
  session_id: string; participant_id: number; user_id: string; name: string;
  node: string; transport: string; generation: number; backstage: boolean;
  muted: boolean; pinned: boolean; can_publish_audio: boolean;
  audio_level: number; is_speaking: boolean; conn_quality: number;
  last_qst1: { seq: number; rtt_ms: number; max_glitch_ms: number } | null;
}
interface StatusResp {
  call_cid: string; nodes: NodeStatus[]; quality_override: string;
  sessions: SessionStatus[]; pending_permissions: Array<{ session_id: string; reason: string }>;
}
type LogCat = "lifecycle" | "state" | "events" | "errors";

const $ = <T extends HTMLElement>(id: string): T => document.getElementById(id) as T;
const enc = new TextEncoder(), dec = new TextDecoder();
const QUALITY_NAMES = ["Poor", "Fair", "Good", "Excellent"];
const tabId = Array.from(crypto.getRandomValues(new Uint8Array(2)), (b) => b.toString(16).padStart(2, "0")).join("");

function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  attrs: { cls?: string; text?: string; title?: string; disabled?: boolean; hidden?: boolean; dataset?: Record<string, string>; onClick?: () => void } = {},
  ...kids: (Node | string)[]
): HTMLElementTagNameMap[K] {
  const n = document.createElement(tag);
  if (attrs.cls) n.className = attrs.cls;
  if (attrs.text !== undefined) n.textContent = attrs.text;
  if (attrs.title) n.title = attrs.title;
  if (attrs.hidden) n.hidden = true;
  if (attrs.dataset) Object.assign(n.dataset, attrs.dataset);
  if (n instanceof HTMLButtonElement) { n.type = "button"; if (attrs.disabled) n.disabled = true; }
  if (attrs.onClick) n.addEventListener("click", attrs.onClick);
  if (kids.length) n.append(...kids);
  return n;
}

const stateDot = $("state-dot"), connPill = $("conn-pill"), continuityPill = $("continuity-pill");
const nameInput = $<HTMLInputElement>("name-input"), joinBtn = $<HTMLButtonElement>("join-btn");
const speakerBtn = $<HTMLButtonElement>("speaker-btn"), micBtn = $<HTMLButtonElement>("mic-btn");
const muteBtn = $<HTMLButtonElement>("mute-btn"), netSwitchBtn = $<HTMLButtonElement>("net-switch-btn");
const rxMeter = $("rx-meter"), participantsList = $("participants-list"), participantCount = $("participant-count");
const nodesList = $("nodes-list"), chatFeed = $("chat-feed"), chatForm = $<HTMLFormElement>("chat-form");
const chatInput = $<HTMLInputElement>("chat-input"), chatBtn = $<HTMLButtonElement>("chat-btn");
const reactionEcho = $("reaction-echo"), largeEvBtn = $<HTMLButtonElement>("large-ev-btn"), largeEvStatus = $("large-ev-status");
const timeline = $("timeline"), logCount = $("log-count");
nameInput.value = `Web #${tabId}`;

const audio = new WebOpusAudio();
let peer: PiccoloPeer | undefined, watcher: BrowserNetworkWatcher | undefined, status: StatusResp | undefined;
let uiState = "idle", speakerOn = true, micLive = false, micPending = false, rxPackets = 0, logTotal = 0;
let activeFilter = "all", unloaded = false;
const liveTelemetry = new Map<number, { is_speaking: boolean; audio_level: number; conn_quality: number }>();

const active = () => uiState === "attached" || uiState === "handover" || uiState === "reconnecting";
const setMeter = (pct: number) => {
  rxMeter.style.width = `${pct}%`;
  rxMeter.parentElement?.setAttribute("aria-valuenow", String(pct));
};
const bridgeUrl = (target: string) => `${location.protocol === "https:" ? "wss:" : "ws:"}//${location.host}/ws?target=${encodeURIComponent(target)}`;

function log(cat: LogCat, tag: string, detail: string): void {
  const t = new Date().toTimeString().slice(0, 8);
  const row = el("div", { cls: "tl-row", dataset: { cat }, hidden: activeFilter !== "all" && activeFilter !== cat },
    el("span", { cls: "tl-time", text: t }),
    el("span", { cls: `tl-tag cat-${cat}`, text: tag }),
    el("span", { cls: "tl-detail", text: detail }),
  );
  timeline.prepend(row);
  while (timeline.children.length > 120) timeline.lastElementChild?.remove();
  logCount.textContent = String(++logTotal);
}

function addBubble(author: string, text: string, cls: "self" | "aria" | "peer"): void {
  chatFeed.querySelector(".empty")?.remove();
  chatFeed.append(el("div", { cls: `bubble ${cls}` },
    el("span", { cls: "bubble-author", text: author }),
    el("span", { text }),
  ));
  while (chatFeed.children.length > 40) chatFeed.firstElementChild?.remove();
  chatFeed.scrollTop = chatFeed.scrollHeight;
}

async function postApi(path: string, body: Record<string, unknown>, label: string): Promise<void> {
  try {
    const r = await fetch(`/api${path}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    if (!r.ok) {
      const e = (await r.json().catch(() => ({}))) as { error?: string };
      log("errors", "api", `${label}: ${e.error ?? r.status}`);
      return;
    }
    log("events", "api", label);
    await refreshStatus();
  } catch (err) {
    log("errors", "api", `${label}: ${err instanceof Error ? err.message : String(err)}`);
  }
}

function syncUI(): void {
  const on = active();
  stateDot.className = `dot ${uiState}`;
  joinBtn.textContent = on ? "Leave" : "Join Call";
  joinBtn.className = on ? "danger" : "primary";
  nameInput.disabled = on;

  speakerBtn.classList.toggle("active", speakerOn);
  speakerBtn.setAttribute("aria-pressed", String(speakerOn));
  speakerBtn.textContent = speakerOn ? "Speaker On" : "Speaker Off";
  rxMeter.classList.toggle("muted", !speakerOn);

  const granted = peer?.grants?.canPublishAudio === true;
  const selfPending = Boolean(peer?.sessionId && status?.pending_permissions.some((p) => p.session_id === peer?.sessionId));
  if (granted) micPending = false;
  if (!on || !audio.supported) {
    micBtn.disabled = true; micBtn.textContent = "Request Mic"; micBtn.className = "";
  } else if (micLive) {
    micBtn.disabled = false; micBtn.textContent = "Stop Mic"; micBtn.className = "ok";
  } else if (granted) {
    micBtn.disabled = false; micBtn.textContent = "Publish Mic"; micBtn.className = "primary";
  } else if (micPending || selfPending) {
    micBtn.disabled = false; micBtn.textContent = "Approve Mic"; micBtn.className = "warn";
  } else {
    micBtn.disabled = false; micBtn.textContent = "Request Mic"; micBtn.className = "";
  }

  muteBtn.hidden = !micLive;
  muteBtn.textContent = peer?.isMuted ? "Unmute" : "Mute";
  muteBtn.className = peer?.isMuted ? "warn" : "";

  netSwitchBtn.disabled = uiState !== "attached";
  chatInput.disabled = !on; chatBtn.disabled = !on; largeEvBtn.disabled = !on;
  document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((b) => (b.disabled = !on));
  const curQ = status?.quality_override ?? "";
  document.querySelectorAll<HTMLButtonElement>(".q-btn").forEach((b) => {
    b.classList.toggle("active", (b.dataset.level ?? "") === curQ);
    b.disabled = !on;
  });

  if (!on) connPill.textContent = uiState;
  else if (peer?.sessionId) {
    const self = status?.sessions.find((s) => s.session_id === peer?.sessionId);
    connPill.textContent = self ? `${self.node} · ${self.transport.toUpperCase()} · g${self.generation}` : uiState;
  }
  if (status) renderCluster(status);
}

function renderCluster(st: StatusResp): void {
  const on = active() && Boolean(peer?.sessionId);
  const selfNode = st.sessions.find((s) => s.session_id === peer?.sessionId)?.node ?? "";

  participantCount.textContent = `${st.sessions.length} online`;
  const pendingSids = new Set(st.pending_permissions.map((p) => p.session_id));

  participantsList.replaceChildren(...(st.sessions.length === 0 ? [el("div", { cls: "empty", text: "No active participants" })] : st.sessions.map((s) => {
    const isSelf = Boolean(peer?.sessionId && s.session_id === peer.sessionId);
    const isAria = s.user_id === "aria";
    const t = liveTelemetry.get(s.participant_id) ?? s;
    const q = Math.max(0, Math.min(3, t.conn_quality));
    const qBars = el("span", { cls: "q-bars", dataset: { q: String(q) }, title: QUALITY_NAMES[q] }, el("span"), el("span"), el("span"), el("span"));
    const subParts = [`${s.node} · ${s.transport.toUpperCase()} · g${s.generation}`];
    if (s.last_qst1) subParts.push(`${s.last_qst1.rtt_ms} ms`);

    const acts: HTMLElement[] = [];
    if (pendingSids.has(s.session_id)) {
      acts.push(
        el("button", { cls: "small ok", text: "Approve", disabled: !on, onClick: () => void postApi("/permission", { session_id: s.session_id, action: "approve" }, `approve ${s.name}`) }),
        el("button", { cls: "small danger", text: "Deny", disabled: !on, onClick: () => void postApi("/permission", { session_id: s.session_id, action: "deny" }, `deny ${s.name}`) }),
      );
    }
    const mod = (label: string, action: string, cls = "small") =>
      el("button", { cls, text: label, disabled: !on, onClick: () => void postApi("/moderate", { session_id: s.session_id, action }, `${action} ${s.name}`) });
    acts.push(mod(s.muted ? "Unmute" : "Mute", s.muted ? "unmute" : "mute"));
    acts.push(mod(s.pinned ? "Unpin" : "Pin", s.pinned ? "unpin" : "pin"));
    acts.push(mod(s.backstage ? "Stage" : "Backstage", s.backstage ? "backstage_off" : "backstage_on"));
    if (!isSelf) acts.push(mod("Kick", "kick", "small danger"));

    const titleKids: (Node | string)[] = [el("span", { text: s.name })];
    if (isSelf) titleKids.push(el("span", { cls: "pill accent", text: "You" }));
    if (s.muted) titleKids.push(el("span", { cls: "pill warn", text: "muted" }));
    if (s.pinned) titleKids.push(el("span", { cls: "pill accent", text: "pinned" }));
    if (s.backstage) titleKids.push(el("span", { cls: "pill aria", text: "backstage" }));

    return el("div", { cls: `participant${t.is_speaking ? " speaking" : ""}` },
      el("div", { cls: "p-main" },
        el("div", { cls: `avatar${isSelf ? " self" : isAria ? " aria" : ""}`, text: (s.name.trim()[0] ?? "?").toUpperCase() }),
        el("div", { cls: "p-info" },
          el("div", { cls: "p-title" }, ...titleKids),
          el("div", { cls: "p-sub mono tabular" }, qBars, el("span", { text: subParts.join(" · ") })),
        ),
      ),
      el("div", { cls: "p-actions" }, ...acts),
    );
  })));

  nodesList.replaceChildren(...st.nodes.map((n) => {
    const cur = on && selfNode === n.id;
    return el("div", { cls: `node-card${cur ? " active" : ""}` },
      el("div", { cls: "node-top" },
        el("span", { cls: "node-name", text: n.id }),
        el("span", { cls: `pill ${cur ? "ok" : "subtle"} tabular`, text: cur ? `Active · ${n.session_count}` : `${n.session_count} sess` }),
      ),
      el("div", { cls: "node-actions" },
        el("button", { cls: "small", text: cur ? "Current" : `Migrate`, disabled: !on || cur, onClick: () => {
          if (peer?.sessionId) void postApi("/migrate", { session_id: peer.sessionId, target: n.id, transport: "wss" }, `migrate → ${n.id}`);
        }}),
        el("button", { cls: "small", text: "Drain", disabled: n.session_count === 0, onClick: () => {
          void postApi("/drain", { node: n.id, transport: "auto" }, `drain ${n.id}`);
        }}),
      ),
    );
  }));
}

async function refreshStatus(): Promise<void> {
  try {
    const r = await fetch("/api/status");
    if (r.ok) { status = (await r.json()) as StatusResp; syncUI(); }
  } catch { /* ignore */ }
}

function teardown(nextState: string): PiccoloPeer | undefined {
  audio.stopMic(); audio.reset(); micLive = false; micPending = false;
  watcher?.stop(); watcher = undefined; setMeter(0);
  const old = peer; peer = undefined; uiState = nextState; syncUI();
  return old;
}

function onCustomEvent(ev: Extract<CallEvent, { type: "custom_event" }>): void {
  const { name, data } = ev.event;
  if (name === "call.telemetry") {
    try {
      const msg = JSON.parse(dec.decode(data)) as { participants: Array<{ participant_id: number; is_speaking: boolean; audio_level: number; conn_quality: number }> };
      for (const p of msg.participants) liveTelemetry.set(p.participant_id, p);
      if (status) renderCluster(status);
    } catch { /* ignore */ }
    return;
  }
  if (name === "aria.reply" || name === "chat.message") {
    try {
      const msg = JSON.parse(dec.decode(data)) as { text?: string; from?: string };
      const author = name === "aria.reply" ? "Aria" : msg.from || "Peer";
      addBubble(author, msg.text ?? dec.decode(data), name === "aria.reply" ? "aria" : "peer");
      log("events", name, `${author}: ${msg.text ?? ""}`);
      return;
    } catch { /* fall through */ }
  }
  if (name === "aria.reaction" || name === "reaction.burst") {
    try {
      const emoji = (JSON.parse(dec.decode(data)) as { emoji?: string }).emoji || "✨";
      reactionEcho.textContent = name === "aria.reaction" ? `Aria ${emoji}` : emoji;
      reactionEcho.hidden = false;
      log("events", `${name}*`, emoji);
      return;
    } catch { /* fall through */ }
  }
  if (name.startsWith("permission.")) {
    if (name === "permission.denied") micPending = false;
    log("state", name, dec.decode(data).slice(0, 100));
    void refreshStatus();
    return;
  }
  if (data.length > 4096) {
    largeEvStatus.textContent = `rx ${(data.length / 1024).toFixed(0)} KiB`;
    largeEvStatus.className = "pill ok mono"; largeEvStatus.hidden = false;
  }
  log("events", ev.reliable ? name : `${name}*`, data.length > 120 ? `${data.length} B` : dec.decode(data));
}

async function joinCall(): Promise<void> {
  unloaded = false;
  audio.unlock(speakerOn); audio.setSpeaker(speakerOn); audio.reset();
  rxPackets = 0; liveTelemetry.clear(); continuityPill.textContent = "0 pkt · 0 gaps · 0 dup";
  uiState = "connecting"; syncUI();
  await refreshStatus();

  const firstWss = status?.nodes[0]?.wss_url ?? "";
  if (!firstWss) { uiState = "idle"; syncUI(); log("errors", "join", "No SFU node available"); return; }

  const ws = new WebSocketConnector();
  const displayName = nameInput.value.trim() || `Web #${tabId}`;
  const cur = new PiccoloPeer({
    url: bridgeUrl(firstWss), callCid: status?.call_cid ?? "default:piccolo-showcase",
    connector: { connect: (t, sig) => ws.connect(t.includes("/ws?target=") ? t : bridgeUrl(t), sig) },
    tokens: () => JSON.stringify({ user_id: `web-${tabId}`, name: displayName }),
    statsIntervalMs: 2_000,
  });
  peer = cur;

  cur.onAudioFrame((frame: InboundAudioFrame) => {
    rxPackets++;
    const c = cur.continuity;
    continuityPill.textContent = `${rxPackets} pkt · ${c.sequenceGaps} gaps · ${c.duplicatesDropped} dup`;
    cur.recordRxStats({ trackId: frame.route.trackId || 1, sourceEpoch: 1, playedMs: audio.playedMs || rxPackets * 20, concealedMs: 0, underruns: audio.underruns, bufferMs: audio.bufferMs, packetsLost: 0, packetsRecovered: 0 });
    audio.decode(frame, setMeter);
  });
  cur.on("state_changed", (e) => { if (peer === cur) { uiState = e.to; syncUI(); log("lifecycle", "state", `${e.from} → ${e.to}`); } });
  cur.on("attached", (e) => { if (peer === cur) { log("lifecycle", "attached", `${e.info.transport} g${e.info.generation}`); void refreshStatus(); } });
  cur.on("state_updated", (e) => { if (peer === cur) { log("state", "state", `v${e.delta.version} · ${e.snapshot.total} online`); void refreshStatus(); } });
  cur.on("session_update", () => { if (peer === cur) syncUI(); });
  cur.onGrantsChanged((g) => { if (peer === cur) { log("state", "grants", `mic=${g.canPublishAudio}`); syncUI(); } });
  cur.onRemoteMute((rm) => { if (peer === cur) { log("state", "mute", `track=${rm.trackId}`); syncUI(); } });
  cur.on("custom_event", (e) => { if (peer === cur) onCustomEvent(e); });
  cur.on("error", (e) => { if (peer === cur) log("errors", "peer", e.error.message); });
  cur.on("closed", (e) => { if (peer === cur) { teardown("closed"); log("lifecycle", "closed", `code=${e.code}`); void refreshStatus(); } });

  watcher = new BrowserNetworkWatcher(cur.client); watcher.start();
  try { await cur.join(); } catch (err) {
    if (peer === cur) teardown("idle");
    log("errors", "join", err instanceof Error ? err.message : String(err));
  }
}

joinBtn.addEventListener("click", () => {
  if (active()) { const old = teardown("idle"); log("lifecycle", "leave", "Left call"); if (old) void old.leave().finally(() => void refreshStatus()); }
  else void joinCall();
});
speakerBtn.addEventListener("click", () => { speakerOn = !speakerOn; audio.unlock(speakerOn); audio.setSpeaker(speakerOn); syncUI(); });
netSwitchBtn.addEventListener("click", () => {
  if (!peer || uiState !== "attached") return;
  netSwitchBtn.disabled = true;
  void peer.networkChanged().catch((e) => log("errors", "network", String(e))).finally(() => { syncUI(); void refreshStatus(); });
});
micBtn.addEventListener("click", () => {
  void (async () => {
    if (!peer || !active()) return;
    if (micLive) { audio.stopMic(); micLive = false; await peer.unpublishAudio(); syncUI(); void refreshStatus(); return; }
    if (peer.grants?.canPublishAudio === true) {
      audio.unlock(speakerOn);
      await peer.publishAudio({ dtx: true });
      await audio.startMic((b) => peer?.sendAudioFrame(b, 960), () => peer?.isMuted === true, (m) => log("errors", "mic", m));
      micLive = true; syncUI(); void refreshStatus(); return;
    }
    if (micPending || status?.pending_permissions.some((p) => p.session_id === peer?.sessionId)) {
      if (peer.sessionId) await postApi("/permission", { session_id: peer.sessionId, action: "approve" }, "approve self mic");
      return;
    }
    micPending = true; syncUI();
    await peer.sendEvent("permission.request", enc.encode(JSON.stringify({ reason: "Requesting mic access" })));
    log("events", "permission", "Requested mic access");
    void refreshStatus();
  })().catch((e) => { audio.stopMic(); micLive = false; micPending = false; syncUI(); log("errors", "mic", String(e)); });
});
muteBtn.addEventListener("click", () => {
  if (peer && micLive) void peer.setMuted(!peer.isMuted).then(() => { syncUI(); void refreshStatus(); });
});
chatForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const text = chatInput.value.trim(); if (!text || !peer || !active()) return;
  chatInput.value = "";
  const from = nameInput.value.trim() || `Web #${tabId}`;
  addBubble(`${from} (You)`, text, "self");
  void peer.sendEvent("chat.message", enc.encode(JSON.stringify({ text, from }))).catch((err) => log("errors", "chat", String(err)));
});
document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((b) => b.addEventListener("click", () => {
  const emoji = b.dataset.emoji ?? "🔥";
  if (peer && active()) log("events", "reaction*", peer.sendUnreliableEvent("reaction.burst", enc.encode(JSON.stringify({ emoji }))) ? emoji : "dropped");
}));
largeEvBtn.addEventListener("click", () => {
  if (!peer || !active()) return;
  const payload = new Uint8Array(48 * 1024);
  for (let i = 0; i < payload.length; i++) payload[i] = (i * 31 + 7) & 0xff;
  const t0 = performance.now(); largeEvBtn.disabled = true;
  largeEvStatus.textContent = "sending…"; largeEvStatus.className = "pill warn mono"; largeEvStatus.hidden = false;
  void peer.sendEvent("large.from-web", payload)
    .then(() => { largeEvStatus.textContent = `48 KiB · ${Math.max(1, Math.round(performance.now() - t0))}ms`; largeEvStatus.className = "pill ok mono"; })
    .catch(() => { largeEvStatus.textContent = "failed"; largeEvStatus.className = "pill bad mono"; })
    .finally(() => { largeEvBtn.disabled = !active(); });
});
document.querySelectorAll<HTMLButtonElement>(".q-btn").forEach((b) => b.addEventListener("click", () => {
  if (active()) void postApi("/quality", { level: b.dataset.level ?? "" }, `quality=${b.dataset.level || "auto"}`);
}));
document.querySelectorAll<HTMLButtonElement>(".filter-pill").forEach((p) => p.addEventListener("click", () => {
  activeFilter = p.dataset.filter ?? "all";
  document.querySelectorAll<HTMLButtonElement>(".filter-pill").forEach((x) => x.classList.toggle("active", x === p));
  timeline.querySelectorAll<HTMLElement>(".tl-row").forEach((r) => { r.hidden = activeFilter !== "all" && r.dataset.cat !== activeFilter; });
}));
$("clear-log-btn").addEventListener("click", () => { timeline.replaceChildren(); logTotal = 0; logCount.textContent = "0"; });

const cleanup = () => {
  if (unloaded) return; unloaded = true;
  const old = teardown("idle"); audio.close();
  if (old) { void old.leave().catch(() => {}); old.close(); }
};
window.addEventListener("pagehide", cleanup);
window.addEventListener("beforeunload", cleanup);
setInterval(() => audio.decayMeter(setMeter), 100);
setInterval(() => void refreshStatus(), 2_000);
syncUI(); void refreshStatus();
