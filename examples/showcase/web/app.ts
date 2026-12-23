import {
  createBrowserCall,
  type PiccoloCall,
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
  continuity?: { prewarms_completed: number; migrations_completed: number; uplink_dups_deduped: number };
}
type LogCat = "lifecycle" | "state" | "events" | "errors";
type RoleMode = "speaker" | "listener";

const $ = <T extends HTMLElement>(id: string): T => document.getElementById(id) as T;
const dec = new TextDecoder();
const QUALITY_NAMES = ["Poor", "Fair", "Good", "Excellent"];
const tabId = Array.from(crypto.getRandomValues(new Uint8Array(2)), (b) => b.toString(16).padStart(2, "0")).join("");

function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  attrs: { cls?: string; text?: string; title?: string; disabled?: boolean; hidden?: boolean; open?: boolean; dataset?: Record<string, string>; onClick?: () => void } = {},
  ...kids: (Node | string)[]
): HTMLElementTagNameMap[K] {
  const n = document.createElement(tag);
  if (attrs.cls) n.className = attrs.cls;
  if (attrs.text !== undefined) n.textContent = attrs.text;
  if (attrs.title) n.title = attrs.title;
  if (attrs.hidden) n.hidden = true;
  if (attrs.dataset) Object.assign(n.dataset, attrs.dataset);
  if (n instanceof HTMLDetailsElement && attrs.open) n.open = true;
  if (n instanceof HTMLButtonElement) { n.type = "button"; if (attrs.disabled) n.disabled = true; }
  if (attrs.onClick) n.addEventListener("click", attrs.onClick);
  if (kids.length) n.append(...kids);
  return n;
}

const stateDot = $("state-dot"), connPill = $("conn-pill"), continuityPill = $("continuity-pill");
const nameInput = $<HTMLInputElement>("name-input"), joinBtn = $<HTMLButtonElement>("join-btn");
const speakerBtn = $<HTMLButtonElement>("speaker-btn"), micBtn = $<HTMLButtonElement>("mic-btn");
const micLabel = $("mic-label"), txDot = $("tx-dot"), toneBtn = $<HTMLButtonElement>("tone-btn");
const muteBtn = $<HTMLButtonElement>("mute-btn"), netSwitchBtn = $<HTMLButtonElement>("net-switch-btn");
const rxMeter = $("rx-meter"), participantsList = $("participants-list"), participantCount = $("participant-count");
const nodesList = $("nodes-list"), clusterStats = $("cluster-stats");
const chatFeed = $("chat-feed"), chatForm = $<HTMLFormElement>("chat-form");
const chatInput = $<HTMLInputElement>("chat-input"), chatBtn = $<HTMLButtonElement>("chat-btn");
const reactionEcho = $("reaction-echo"), largeEvBtn = $<HTMLButtonElement>("large-ev-btn"), largeEvStatus = $("large-ev-status");
const timeline = $("timeline"), logCount = $("log-count");
nameInput.value = `Web #${tabId}`;

let call: PiccoloCall | undefined, status: StatusResp | undefined;
let uiState = "idle", roleMode: RoleMode = "speaker", speakerOn = true, micPending = false;
let logTotal = 0, activeFilter = "all", txPct = 0, unloaded = false;
const openMenus = new Set<string>();
const liveTelemetry = new Map<number, { is_speaking: boolean; audio_level: number; conn_quality: number }>();

const active = () => uiState === "attached" || uiState === "handover" || uiState === "reconnecting";
const bridgeUrl = (t: string) => `${location.protocol === "https:" ? "wss:" : "ws:"}//${location.host}/ws?target=${encodeURIComponent(t)}`;

function log(cat: LogCat, tag: string, detail: string): void {
  const row = el("div", { cls: "tl-row", dataset: { cat }, hidden: activeFilter !== "all" && activeFilter !== cat },
    el("span", { cls: "tl-time", text: new Date().toTimeString().slice(0, 8) }),
    el("span", { cls: `tl-tag cat-${cat}`, text: tag }),
    el("span", { cls: "tl-detail", text: detail }),
  );
  timeline.prepend(row);
  while (timeline.children.length > 120) timeline.lastElementChild?.remove();
  logCount.textContent = String(++logTotal);
}

function addBubble(author: string, text: string, cls: "self" | "aria" | "peer"): void {
  chatFeed.querySelector(".empty")?.remove();
  chatFeed.append(el("div", { cls: `bubble ${cls}` }, el("span", { cls: "bubble-author", text: author }), el("span", { text })));
  while (chatFeed.children.length > 50) chatFeed.firstElementChild?.remove();
  chatFeed.scrollTop = chatFeed.scrollHeight;
}

async function postApi(path: string, body: Record<string, unknown>, label: string): Promise<void> {
  try {
    const r = await fetch(`/api${path}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    if (!r.ok) { const e = (await r.json().catch(() => ({}))) as { error?: string }; log("errors", "api", `${label}: ${e.error ?? r.status}`); return; }
    log("events", "api", label);
    await refreshStatus();
  } catch (err) { log("errors", "api", `${label}: ${err instanceof Error ? err.message : String(err)}`); }
}

function syncUI(): void {
  const on = active();
  stateDot.className = `dot ${uiState}`;
  joinBtn.textContent = on ? "Leave" : "Join Call";
  joinBtn.className = on ? "danger" : "primary";
  nameInput.disabled = on;
  document.querySelectorAll<HTMLButtonElement>(".role-btn").forEach((b) => { b.disabled = on; b.classList.toggle("active", b.dataset.role === roleMode); });

  speakerBtn.classList.toggle("active", speakerOn);
  speakerBtn.setAttribute("aria-pressed", String(speakerOn));
  speakerBtn.textContent = speakerOn ? "Speaker On" : "Speaker Off";
  rxMeter.classList.toggle("muted", !speakerOn);

  const granted = call?.grants?.canPublishAudio === true;
  const selfPending = Boolean(call?.sessionId && status?.pending_permissions.some((p) => p.session_id === call?.sessionId));
  if (granted) micPending = false;

  const micLive = call?.audio.micEnabled === true, toneLive = call?.audio.sourceEnabled === true;
  if (!on || !call?.audio.supported) {
    micBtn.disabled = true; micLabel.textContent = "Mic"; micBtn.className = "dock-btn";
    toneBtn.disabled = true; toneBtn.textContent = "Test Tone"; toneBtn.className = "dock-btn";
  } else if (micLive) {
    micBtn.disabled = false; micLabel.textContent = "Stop Mic"; micBtn.className = "dock-btn active";
    toneBtn.disabled = !granted; toneBtn.textContent = "Test Tone"; toneBtn.className = "dock-btn";
  } else if (granted) {
    micBtn.disabled = false; micLabel.textContent = "Start Mic"; micBtn.className = "dock-btn primary";
    toneBtn.disabled = false; toneBtn.textContent = toneLive ? "Stop Tone" : "Test Tone";
    toneBtn.className = toneLive ? "dock-btn active" : "dock-btn";
  } else if (micPending || selfPending) {
    micBtn.disabled = false; micLabel.textContent = "Hand Raised"; micBtn.className = "dock-btn warn";
    toneBtn.disabled = true; toneBtn.textContent = "Test Tone"; toneBtn.className = "dock-btn";
  } else {
    micBtn.disabled = false; micLabel.textContent = "Raise Hand"; micBtn.className = "dock-btn";
    toneBtn.disabled = true; toneBtn.textContent = "Test Tone"; toneBtn.className = "dock-btn";
  }
  txDot.classList.toggle("live", (micLive || toneLive) && txPct > 4);

  muteBtn.hidden = !(micLive || toneLive);
  muteBtn.textContent = call?.audio.muted ? "Unmute" : "Mute";
  muteBtn.className = call?.audio.muted ? "dock-btn warn" : "dock-btn";

  netSwitchBtn.disabled = uiState !== "attached";
  chatInput.disabled = !on; chatBtn.disabled = !on; largeEvBtn.disabled = !on;
  document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((b) => (b.disabled = !on));
  const curQ = status?.quality_override ?? "";
  document.querySelectorAll<HTMLButtonElement>(".q-btn").forEach((b) => { b.classList.toggle("active", (b.dataset.level ?? "") === curQ); b.disabled = !status; });

  if (!on) connPill.textContent = uiState;
  else if (call?.sessionId) {
    const self = status?.sessions.find((s) => s.session_id === call?.sessionId);
    connPill.textContent = self ? `${self.node} · ${self.transport.toUpperCase()} · g${self.generation}` : uiState;
  }
  if (status) renderCluster(status);
}

function closeAllMenus(except?: string): void {
  for (const id of [...openMenus]) if (id !== except) openMenus.delete(id);
  participantsList.querySelectorAll<HTMLDetailsElement>(".p-menu").forEach((d) => { if (d.dataset.sid !== except) d.open = false; });
}

function renderCluster(st: StatusResp): void {
  const on = active() && Boolean(call?.sessionId);
  const selfNode = st.sessions.find((s) => s.session_id === call?.sessionId)?.node ?? "";
  const pendingSids = new Set(st.pending_permissions.map((p) => p.session_id));
  const liveSids = new Set(st.sessions.map((s) => s.session_id));
  for (const id of [...openMenus]) if (!liveSids.has(id)) openMenus.delete(id);

  participantCount.textContent = `${st.sessions.length} online`;
  if (st.continuity) clusterStats.textContent = `${st.continuity.prewarms_completed} prewarm · ${st.continuity.migrations_completed} mig · ${st.continuity.uplink_dups_deduped} dedup`;

  participantsList.replaceChildren(...(st.sessions.length === 0 ? [el("div", { cls: "empty", text: "No active participants" })] : st.sessions.map((s) => {
    const isSelf = Boolean(call?.sessionId && s.session_id === call.sessionId);
    const isAria = s.user_id === "aria";
    const t = liveTelemetry.get(s.participant_id) ?? s;
    const q = Math.max(0, Math.min(3, t.conn_quality));
    const qBars = el("span", { cls: "q-bars", dataset: { q: String(q) }, title: QUALITY_NAMES[q] }, el("span"), el("span"), el("span"), el("span"));
    const subParts = [`${s.node} · ${s.transport.toUpperCase()} · g${s.generation}`];
    if (s.last_qst1) subParts.push(`${s.last_qst1.rtt_ms.toFixed(1)} ms`);

    const titleKids: (Node | string)[] = [el("span", { text: s.name })];
    if (isSelf) titleKids.push(el("span", { cls: "pill accent", text: "You" }));
    if (isAria) titleKids.push(el("span", { cls: "pill aria", text: "Bot" }));
    if (s.muted) titleKids.push(el("span", { cls: "pill warn", text: "Muted" }));
    if (s.pinned) titleKids.push(el("span", { cls: "pill accent", text: "Pinned" }));
    if (s.backstage) titleKids.push(el("span", { cls: "pill aria", text: "Backstage" }));
    if (pendingSids.has(s.session_id)) titleKids.push(el("span", { cls: "pill warn", text: "Hand Raised" }));

    const item = (label: string, fn: () => void, cls = "menu-item") => el("button", { cls, text: label, onClick: () => { closeAllMenus(); fn(); } });
    const panelKids: Node[] = [
      item(s.muted ? "Unmute" : "Mute", () => void postApi("/moderate", { session_id: s.session_id, action: s.muted ? "unmute" : "mute" }, `${s.muted ? "unmute" : "mute"} ${s.name}`)),
      item(s.pinned ? "Unpin" : "Pin", () => void postApi("/moderate", { session_id: s.session_id, action: s.pinned ? "unpin" : "pin" }, `${s.pinned ? "unpin" : "pin"} ${s.name}`)),
      item(s.backstage ? "Move to Stage" : "Move Backstage", () => void postApi("/moderate", { session_id: s.session_id, action: s.backstage ? "backstage_off" : "backstage_on" }, `${s.backstage ? "stage" : "backstage"} ${s.name}`)),
    ];
    const others = st.nodes.filter((n) => n.id !== s.node);
    if (others.length) {
      panelKids.push(el("div", { cls: "menu-sep" }), el("div", { cls: "menu-label", text: "Migrate to" }));
      for (const n of others) panelKids.push(item(n.id, () => void postApi("/migrate", { session_id: s.session_id, target: n.id, transport: isSelf ? "wss" : s.transport || "quic" }, `migrate ${s.name} → ${n.id}`)));
    }
    if (!isSelf) panelKids.push(el("div", { cls: "menu-sep" }), item("Kick", () => void postApi("/moderate", { session_id: s.session_id, action: "kick" }, `kick ${s.name}`), "menu-item danger"));

    const menu = el("details", { cls: "p-menu", open: openMenus.has(s.session_id), dataset: { sid: s.session_id } }, el("summary", { title: "Participant actions", text: "⋯" }), el("div", { cls: "p-menu-panel" }, ...panelKids));
    menu.addEventListener("toggle", () => { if (menu.open) { openMenus.add(s.session_id); closeAllMenus(s.session_id); } else openMenus.delete(s.session_id); });

    const levelFill = el("div");
    levelFill.style.width = `${isSelf && (call?.audio.micEnabled || call?.audio.sourceEnabled) ? txPct : Math.min(100, Math.round((t.audio_level / 40) * 100))}%`;

    const tileKids: Node[] = [
      el("div", { cls: "tile-top" },
        el("div", { cls: `avatar${isSelf ? " self" : isAria ? " aria" : ""}`, text: (s.name.trim()[0] ?? "?").toUpperCase() }),
        el("div", { cls: "tile-info" }, el("div", { cls: "tile-name" }, ...titleKids), el("div", { cls: "tile-meta mono tabular" }, qBars, el("span", { text: subParts.join(" · ") }))),
        menu,
      ),
      el("div", { cls: "tile-bar" }, levelFill),
    ];
    if (pendingSids.has(s.session_id)) {
      tileKids.push(el("div", { cls: "tile-hand" }, el("span", { text: "Mic requested" }), el("div", { cls: "row" },
        el("button", { cls: "small ok", text: "Approve", onClick: () => void postApi("/permission", { session_id: s.session_id, action: "approve" }, `approve ${s.name}`) }),
        el("button", { cls: "small danger", text: "Deny", onClick: () => void postApi("/permission", { session_id: s.session_id, action: "deny" }, `deny ${s.name}`) }),
      )));
    }
    return el("div", { cls: `tile${t.is_speaking || (isSelf && txPct > 10) ? " speaking" : ""}` }, ...tileKids);
  })));

  nodesList.replaceChildren(...st.nodes.map((n) => {
    const cur = on && selfNode === n.id;
    return el("div", { cls: `node-card${cur ? " active" : ""}` },
      el("div", { cls: "node-top" }, el("span", { cls: "node-name mono", text: n.id }), el("span", { cls: `pill ${cur ? "ok" : "subtle"} tabular`, text: cur ? `Active · ${n.session_count}` : `${n.session_count} sess` })),
      el("div", { cls: "node-actions" },
        el("button", { cls: "small", text: cur ? "Current" : "Migrate", disabled: !on || cur, onClick: () => { if (call?.sessionId) void postApi("/migrate", { session_id: call.sessionId, target: n.id, transport: "wss" }, `migrate → ${n.id}`); } }),
        el("button", { cls: "small", text: "Drain", disabled: n.session_count === 0, onClick: () => void postApi("/drain", { node: n.id, transport: "auto" }, `drain ${n.id}`) }),
      ),
    );
  }));
}

async function refreshStatus(): Promise<void> {
  try { const r = await fetch("/api/status"); if (r.ok) { status = (await r.json()) as StatusResp; syncUI(); } } catch { /* ignore */ }
}

function resetLocal(next: string): PiccoloCall | undefined {
  micPending = false; txPct = 0; txDot.classList.remove("live"); openMenus.clear();
  rxMeter.style.width = "0%"; rxMeter.parentElement?.setAttribute("aria-valuenow", "0");
  const old = call; call = undefined; uiState = next; syncUI();
  return old;
}

async function joinCall(): Promise<void> {
  unloaded = false; liveTelemetry.clear(); continuityPill.textContent = "0 pkt · 0 gaps · 0 dup";
  uiState = "connecting"; syncUI(); await refreshStatus();
  const firstWss = status?.nodes[0]?.wss_url ?? "";
  if (!firstWss) { uiState = "idle"; syncUI(); log("errors", "join", "No SFU node available"); return; }

  const displayName = nameInput.value.trim() || `Web #${tabId}`;
  const cur = createBrowserCall({
    url: firstWss,
    transformUrl: bridgeUrl,
    callCid: status?.call_cid ?? "default:piccolo-showcase",
    auth: { user_id: `web-${tabId}`, name: displayName, ...(roleMode === "speaker" ? { roles: ["speaker"] } : {}) },
    audio: { speaker: speakerOn, dtx: true },
  });
  call = cur;

  cur.audio.onLevels(({ rx, tx }) => {
    if (call !== cur) return;
    rxMeter.style.width = `${rx}%`; rxMeter.parentElement?.setAttribute("aria-valuenow", String(rx));
    txPct = tx; txDot.classList.toggle("live", (cur.audio.micEnabled || cur.audio.sourceEnabled) && tx > 4);
  });
  cur.audio.onFrame(() => {
    if (call !== cur) return;
    const c = cur.audio.continuity;
    continuityPill.textContent = `${cur.audio.rxPackets} pkt · ${c.sequenceGaps} gaps · ${c.duplicatesDropped} dup`;
  });
  cur.on("state_changed", (e) => { if (call === cur) { uiState = e.to; syncUI(); log("lifecycle", "state", `${e.from} → ${e.to}`); } });
  cur.on("attached", (e) => { if (call === cur) { log("lifecycle", "attached", `${e.info.transport} g${e.info.generation}`); void refreshStatus(); } });
  cur.on("state_updated", (e) => { if (call === cur) { log("state", "state", `v${e.delta.version} · ${e.snapshot.total} online`); void refreshStatus(); } });
  cur.on("session_update", () => { if (call === cur) syncUI(); });
  cur.onGrantsChanged((g) => { if (call === cur) { log("state", "grants", `mic=${g.canPublishAudio}`); syncUI(); } });
  cur.on("error", (e) => { if (call === cur) log("errors", "call", e.error.message); });
  cur.on("closed", (e) => { if (call === cur) { resetLocal("closed"); log("lifecycle", "closed", `code=${e.code}`); void refreshStatus(); } });

  cur.onEvent<{ participants: Array<{ participant_id: number; is_speaking: boolean; audio_level: number; conn_quality: number }> }>("call.telemetry", (msg) => {
    if (call !== cur || !msg?.participants) return;
    for (const p of msg.participants) liveTelemetry.set(p.participant_id, p);
    if (status) renderCluster(status);
  });
  cur.onEvent<{ text?: string; from?: string }>("aria.reply", (msg) => {
    if (call !== cur) return;
    addBubble("Aria", msg?.text ?? "", "aria"); log("events", "aria.reply", msg?.text ?? "");
  });
  cur.onEvent<{ text?: string; from?: string }>("chat.message", (msg) => {
    if (call !== cur) return;
    const author = msg?.from || "Peer";
    addBubble(author, msg?.text ?? "", "peer"); log("events", "chat.message", `${author}: ${msg?.text ?? ""}`);
  });
  const onReact = (name: string) => (msg: { emoji?: string }) => {
    if (call !== cur) return;
    const emoji = msg?.emoji || "✨";
    reactionEcho.textContent = name === "aria.reaction" ? `Aria ${emoji}` : emoji; reactionEcho.hidden = false;
    log("events", `${name}*`, emoji);
  };
  cur.onEvent("aria.reaction", onReact("aria.reaction"));
  cur.onEvent("reaction.burst", onReact("reaction.burst"));
  cur.onEvent("permission.denied", () => { if (call === cur) { micPending = false; log("state", "permission", "denied"); void refreshStatus(); } });
  cur.onEvent("permission.granted", () => { if (call === cur) { micPending = false; log("state", "permission", "granted"); void refreshStatus(); } });
  cur.on("custom_event", (e) => {
    if (call === cur && e.event.data.length > 4096) {
      largeEvStatus.textContent = `rx ${(e.event.data.length / 1024).toFixed(0)} KiB`;
      largeEvStatus.className = "pill ok mono"; largeEvStatus.hidden = false;
    } else if (call === cur && !["call.telemetry", "aria.reply", "chat.message", "aria.reaction", "reaction.burst"].includes(e.event.name) && !e.event.name.startsWith("permission.")) {
      log("events", e.reliable ? e.event.name : `${e.event.name}*`, dec.decode(e.event.data).slice(0, 100));
    }
  });

  try { await cur.join(); } catch (err) {
    if (call === cur) resetLocal("idle");
    log("errors", "join", err instanceof Error ? err.message : String(err));
  }
}

document.querySelectorAll<HTMLButtonElement>(".role-btn").forEach((b) => b.addEventListener("click", () => {
  if (!active()) { roleMode = b.dataset.role === "listener" ? "listener" : "speaker"; syncUI(); }
}));
document.addEventListener("click", (e) => { if (!(e.target instanceof Element) || !e.target.closest(".p-menu")) closeAllMenus(); });
joinBtn.addEventListener("click", () => {
  if (active()) { const old = resetLocal("idle"); log("lifecycle", "leave", "Left call"); if (old) void old.leave().then(() => old.close()).finally(() => void refreshStatus()); }
  else void joinCall();
});
speakerBtn.addEventListener("click", () => { speakerOn = !speakerOn; call?.audio.setSpeaker(speakerOn); syncUI(); });
netSwitchBtn.addEventListener("click", () => {
  if (!call || uiState !== "attached") return;
  netSwitchBtn.disabled = true;
  void call.networkChanged().catch((e) => log("errors", "network", String(e))).finally(() => { syncUI(); void refreshStatus(); });
});
micBtn.addEventListener("click", () => {
  void (async () => {
    if (!call || !active()) return;
    if (call.grants?.canPublishAudio) { await call.audio.setMic(!call.audio.micEnabled); syncUI(); void refreshStatus(); return; }
    if (micPending) return;
    micPending = true; syncUI();
    await call.send("permission.request", { reason: "Requesting mic access" });
    log("events", "permission", "Raised hand for mic"); void refreshStatus();
  })().catch((e) => { micPending = false; syncUI(); log("errors", "mic", String(e)); });
});
toneBtn.addEventListener("click", () => {
  void (async () => {
    if (!call || !active() || !call.grants?.canPublishAudio) return;
    await call.audio.setTone(!call.audio.sourceEnabled);
    if (call.audio.sourceEnabled) log("events", "tone", "Publishing Opus test chime");
    syncUI(); void refreshStatus();
  })().catch((e) => { syncUI(); log("errors", "tone", String(e)); });
});
muteBtn.addEventListener("click", () => { if (call && (call.audio.micEnabled || call.audio.sourceEnabled)) void call.audio.setMuted(!call.audio.muted).then(() => { syncUI(); void refreshStatus(); }); });
chatForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const text = chatInput.value.trim(); if (!text || !call || !active()) return;
  chatInput.value = "";
  const from = nameInput.value.trim() || `Web #${tabId}`;
  addBubble(`${from} (You)`, text, "self");
  void call.send("chat.message", { text, from }).catch((err) => log("errors", "chat", String(err)));
});
document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((b) => b.addEventListener("click", () => {
  const emoji = b.dataset.emoji ?? "🔥";
  if (call && active()) log("events", "reaction*", call.send("reaction.burst", { emoji }, { reliable: false }) ? emoji : "dropped");
}));
largeEvBtn.addEventListener("click", () => {
  if (!call || !active()) return;
  const payload = new Uint8Array(48 * 1024); for (let i = 0; i < payload.length; i++) payload[i] = (i * 31 + 7) & 0xff;
  const t0 = performance.now(); largeEvBtn.disabled = true;
  largeEvStatus.textContent = "sending…"; largeEvStatus.className = "pill warn mono"; largeEvStatus.hidden = false;
  void call.send("large.from-web", payload)
    .then(() => { largeEvStatus.textContent = `48 KiB · ${Math.max(1, Math.round(performance.now() - t0))}ms`; largeEvStatus.className = "pill ok mono"; })
    .catch(() => { largeEvStatus.textContent = "failed"; largeEvStatus.className = "pill bad mono"; })
    .finally(() => { largeEvBtn.disabled = !active(); });
});
document.querySelectorAll<HTMLButtonElement>(".q-btn").forEach((b) => b.addEventListener("click", () => { if (status) void postApi("/quality", { level: b.dataset.level ?? "" }, `quality=${b.dataset.level || "auto"}`); }));
document.querySelectorAll<HTMLButtonElement>(".filter-pill").forEach((p) => p.addEventListener("click", () => {
  activeFilter = p.dataset.filter ?? "all";
  document.querySelectorAll<HTMLButtonElement>(".filter-pill").forEach((x) => x.classList.toggle("active", x === p));
  timeline.querySelectorAll<HTMLElement>(".tl-row").forEach((r) => { r.hidden = activeFilter !== "all" && r.dataset.cat !== activeFilter; });
}));
$("clear-log-btn").addEventListener("click", () => { timeline.replaceChildren(); logTotal = 0; logCount.textContent = "0"; });

const cleanup = () => { if (unloaded) return; unloaded = true; const old = resetLocal("idle"); if (old) { void old.leave().catch(() => {}); old.close(); } };
window.addEventListener("pagehide", cleanup);
window.addEventListener("beforeunload", cleanup);
setInterval(() => void refreshStatus(), 2_000);
syncUI(); void refreshStatus();
