import { createBrowserCall, type PiccoloCall, type PiccoloCallState } from "/ts/src/browser.ts";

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
  connected: boolean;
  node: string;
  transport: string;
  generation: number;
  backstage: boolean;
  muted: boolean;
  moderator_muted: boolean;
  pinned: boolean;
  can_publish_audio: boolean;
  audio_level: number;
  is_speaking: boolean;
  conn_quality: number;
  rx_bytes: number;
  tx_bytes: number;
  rx_packets: number;
  tx_packets: number;
  uplink_jitter_ms: number;
  last_qst1: { seq: number; rtt_ms: number; max_glitch_ms: number } | null;
}
interface StatusResp {
  call_cid: string;
  nodes: NodeStatus[];
  quality_override: string;
  sessions: SessionStatus[];
  pending_permissions: Array<{ session_id: string; reason: string }>;
  continuity?: {
    prewarms_completed: number;
    migrations_completed: number;
    uplink_dups_deduped: number;
  };
}
interface Tile {
  key: string;
  root: HTMLElement;
  refs: Record<string, HTMLElement>;
}
type LogCat = "lifecycle" | "state" | "events" | "errors";

const $ = <T extends HTMLElement>(id: string): T => document.getElementById(id) as T;
const dec = new TextDecoder();
const QUALITY_NAMES = ["Poor", "Fair", "Good", "Excellent"];
const NAMED_EVENTS = new Set([
  "call.telemetry",
  "aria.reply",
  "chat.message",
  "aria.reaction",
  "reaction.burst",
  "metrics.ping",
  "metrics.pong",
]);
const SPARK_CAP = 40;
const SPARK_W = 180;
const SPARK_H = 34;

const tabId = Array.from(crypto.getRandomValues(new Uint8Array(2)), (b) =>
  b.toString(16).padStart(2, "0"),
).join("");

function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  a: {
    cls?: string;
    text?: string;
    title?: string;
    disabled?: boolean;
    hidden?: boolean;
    open?: boolean;
    dataset?: Record<string, string>;
    onClick?: () => void;
  } = {},
  ...kids: (Node | string)[]
): HTMLElementTagNameMap[K] {
  const n = document.createElement(tag);
  if (a.cls) n.className = a.cls;
  if (a.text !== undefined) n.textContent = a.text;
  if (a.title) n.title = a.title;
  if (a.hidden) n.hidden = true;
  if (a.dataset) Object.assign(n.dataset, a.dataset);
  if (n instanceof HTMLDetailsElement && a.open) n.open = true;
  if (n instanceof HTMLButtonElement) {
    n.type = "button";
    if (a.disabled) n.disabled = true;
  }
  if (a.onClick) n.addEventListener("click", a.onClick);
  if (kids.length) n.append(...kids);
  return n;
}

const fmtTime = (d = new Date()): string =>
  `${d.toTimeString().slice(0, 8)}.${String(d.getMilliseconds()).padStart(3, "0")}`;

const pctToDb = (pct: number): string => {
  if (pct <= 0) return "-∞ dB";
  const db = 20 * Math.log10(Math.min(100, pct) / 100);
  return `${db.toFixed(1)} dB`;
};

const stateDot = $("state-dot");
const connPill = $("conn-pill");
const continuityPill = $("continuity-pill");
const nameInput = $<HTMLInputElement>("name-input");
const listenOnlyBtn = $<HTMLButtonElement>("listen-only-btn");
const joinBtn = $<HTMLButtonElement>("join-btn");
const speakerBtn = $<HTMLButtonElement>("speaker-btn");
const micBtn = $<HTMLButtonElement>("mic-btn");
const micLabel = $("mic-label");
const txDot = $("tx-dot");
const toneBtn = $<HTMLButtonElement>("tone-btn");
const muteBtn = $<HTMLButtonElement>("mute-btn");
const netSwitchBtn = $<HTMLButtonElement>("net-switch-btn");
const dropBtn = $<HTMLButtonElement>("drop-btn");
const rxMeter = $("rx-meter");

const hudRttVal = $("hud-rtt-val");
const hudRttBadge = $("hud-rtt-badge");
const hudRttSub = $("hud-rtt-sub");
const sparkRtt = $("spark-rtt");
const hudJitterVal = $("hud-jitter-val");
const hudJitterBadge = $("hud-jitter-badge");
const hudJitterSub = $("hud-jitter-sub");
const sparkJitter = $("spark-jitter");
const hudRxKbps = $("hud-rx-kbps");
const hudTxKbps = $("hud-tx-kbps");
const hudBitrateSub = $("hud-bitrate-sub");
const sparkRxLine = $("spark-rx-line");
const sparkTxLine = $("spark-tx-line");
const sparkBitrateArea = document.querySelector("#spark-bitrate .spark-area");
const hudAudioBadge = $("hud-audio-badge");
const hudAudioSub = $("hud-audio-sub");
const vuRx = $("vu-rx");
const vuTx = $("vu-tx");
const vuRxDb = $("vu-rx-db");
const vuTxDb = $("vu-tx-db");

const participantsList = $("participants-list");
const participantCount = $("participant-count");
const nodesList = $("nodes-list");
const clusterStats = $("cluster-stats");
const chatFeed = $("chat-feed");
const chatForm = $<HTMLFormElement>("chat-form");
const chatInput = $<HTMLInputElement>("chat-input");
const chatBtn = $<HTMLButtonElement>("chat-btn");
const reactionEcho = $("reaction-echo");
const largeEvBtn = $<HTMLButtonElement>("large-ev-btn");
const largeEvStatus = $("large-ev-status");
const timeline = $("timeline");
const logCount = $("log-count");
nameInput.value = `Web #${tabId}`;

let call: PiccoloCall | undefined;
let status: StatusResp | undefined;
let idleState = "idle";
let joining = false;
let listenOnly = false;
let speakerPref = true;
let micPending = false;
let logTotal = 0;
let activeFilter = "all";
let disconnectStartedAt = 0;
let pingSeq = 0;
let lastPongAt = 0;
let pingTimer: ReturnType<typeof setInterval> | undefined;
let sampleTimer: ReturnType<typeof setInterval> | undefined;
let lastSampleAt = 0;
let prevRxBytes = 0;
let prevTxBytes = 0;
let prevStatusAt = 0;
let latestRttMs: number | undefined;
let rttMin = Infinity;
let rttMax = 0;
let rttSum = 0;
let rttCount = 0;
let rxKbps = 0;
let txKbps = 0;
let rxJitterMs = 0;
let hasJitter = false;

const rttHist: number[] = [];
const jitterHist: number[] = [];
const rxRateHist: number[] = [];
const txRateHist: number[] = [];
const jitterBySsrc = new Map<
  number,
  { lastSeq: number; lastTs: number; lastTransit: number; jitter: number }
>();
const prevPeerCounters = new Map<string, { rxBytes: number; txBytes: number; rxKbps: number; txKbps: number }>();
const openMenus = new Set<string>();
// Tiles are reused between renders: replacing a button between mousedown and mouseup swallows the click.
const tiles = new Map<string, Tile>();
const liveTelemetry = new Map<
  number,
  { is_speaking: boolean; audio_level: number; conn_quality: number }
>();

const isActive = (c = call?.state.connection) =>
  c === "connecting" || c === "attached" || c === "handover" || c === "reconnecting";
const bridgeUrl = (t: string) =>
  `${location.protocol === "https:" ? "wss:" : "ws:"}//${location.host}/ws?target=${encodeURIComponent(t)}`;

function log(cat: LogCat, tag: string, detail: string): void {
  const row = el(
    "div",
    {
      cls: "tl-row",
      dataset: { cat },
      hidden: activeFilter !== "all" && activeFilter !== cat,
    },
    el("span", { cls: "tl-time", text: fmtTime() }),
    el("span", { cls: `tl-tag cat-${cat}`, text: tag }),
    el("span", { cls: "tl-detail", text: detail }),
  );
  timeline.prepend(row);
  while (timeline.children.length > 200) timeline.lastElementChild?.remove();
  logCount.textContent = String(++logTotal);
}

function pushHist(arr: number[], v: number): void {
  arr.push(v);
  if (arr.length > SPARK_CAP) arr.shift();
}

function polyPoints(vals: readonly number[], maxVal: number): { line: string; area: string } {
  if (vals.length === 0) return { line: "", area: "" };
  const denom = Math.max(1, vals.length - 1);
  const top = Math.max(maxVal, 1e-3);
  const coords: string[] = [];
  for (let i = 0; i < vals.length; i++) {
    const x = vals.length === 1 ? SPARK_W : (i / denom) * SPARK_W;
    const y = SPARK_H - 3 - Math.min(1, Math.max(0, vals[i]! / top)) * (SPARK_H - 6);
    coords.push(`${x.toFixed(1)},${y.toFixed(1)}`);
  }
  const line = coords.join(" ");
  const lastX = SPARK_W.toFixed(1);
  const area = `0.0,${SPARK_H} ${line} ${lastX},${SPARK_H}`;
  return { line, area };
}

function drawSingleSpark(svg: HTMLElement, vals: readonly number[], minScale: number): void {
  let maxVal = minScale;
  for (const v of vals) {
    if (v > maxVal) maxVal = v;
  }
  const { line, area } = polyPoints(vals, maxVal * 1.15);
  svg.querySelector("polyline")?.setAttribute("points", line);
  svg.querySelector("polygon")?.setAttribute("points", area);
}

function drawBitrateSpark(): void {
  let maxVal = 40;
  for (const v of rxRateHist) if (v > maxVal) maxVal = v;
  for (const v of txRateHist) if (v > maxVal) maxVal = v;
  const rx = polyPoints(rxRateHist, maxVal * 1.15);
  const tx = polyPoints(txRateHist, maxVal * 1.15);
  sparkRxLine.setAttribute("points", rx.line);
  sparkBitrateArea?.setAttribute("points", rx.area);
  sparkTxLine.setAttribute("points", tx.line);
}

function resetTelemetry(): void {
  latestRttMs = undefined;
  rttMin = Infinity;
  rttMax = 0;
  rttSum = 0;
  rttCount = 0;
  lastPongAt = 0;
  rxKbps = 0;
  txKbps = 0;
  rxJitterMs = 0;
  hasJitter = false;
  lastSampleAt = 0;
  prevRxBytes = 0;
  prevTxBytes = 0;
  disconnectStartedAt = 0;
  rttHist.length = 0;
  jitterHist.length = 0;
  rxRateHist.length = 0;
  txRateHist.length = 0;
  jitterBySsrc.clear();
  renderHud();
}

function stopMetricLoops(): void {
  if (pingTimer !== undefined) {
    clearInterval(pingTimer);
    pingTimer = undefined;
  }
  if (sampleTimer !== undefined) {
    clearInterval(sampleTimer);
    sampleTimer = undefined;
  }
}

function startMetricLoops(cur: PiccoloCall): void {
  stopMetricLoops();
  lastSampleAt = performance.now();
  const c0 = cur.peer.mediaCounters;
  prevRxBytes = c0.rxBytes;
  prevTxBytes = c0.txBytes;

  pingTimer = setInterval(() => {
    if (call !== cur || cur.state.connection !== "attached") return;
    if (lastPongAt > 0 && performance.now() - lastPongAt > 3000) {
      renderHud(cur.state);
    }
    cur.send(
      "metrics.ping",
      { seq: ++pingSeq, t: performance.now() },
      { reliable: false },
    );
  }, 1000);

  sampleTimer = setInterval(() => {
    if (call !== cur) return;
    const now = performance.now();
    const dtMs = Math.max(1, now - lastSampleAt);
    lastSampleAt = now;
    const mc = cur.peer.mediaCounters;
    const dRx = mc.rxBytes >= prevRxBytes ? mc.rxBytes - prevRxBytes : 0;
    const dTx = mc.txBytes >= prevTxBytes ? mc.txBytes - prevTxBytes : 0;
    prevRxBytes = mc.rxBytes;
    prevTxBytes = mc.txBytes;
    rxKbps = (dRx * 8) / dtMs;
    txKbps = (dTx * 8) / dtMs;
    pushHist(rxRateHist, rxKbps);
    pushHist(txRateHist, txKbps);
    if (hasJitter) {
      pushHist(jitterHist, rxJitterMs);
    }
    renderHud(cur.state);
  }, 500);
}

function renderHud(s = call?.state): void {
  const on = isActive(s?.connection);
  const tr = s?.transport ? s.transport.toUpperCase() : "—";
  const gen = s?.generation ?? 0;

  if (latestRttMs !== undefined && on) {
    hudRttVal.innerHTML = `${latestRttMs.toFixed(1)} <span class="hud-unit">ms</span>`;
    const isStale = lastPongAt > 0 && performance.now() - lastPongAt > 3000;
    hudRttBadge.textContent = isStale ? "stale" : `${tr} · g${gen}`;
    const avg = rttCount > 0 ? rttSum / rttCount : latestRttMs;
    hudRttSub.textContent = `avg ${avg.toFixed(1)} · ${rttMin.toFixed(1)}/${rttMax.toFixed(1)} ms`;
  } else {
    hudRttVal.innerHTML = `— <span class="hud-unit">ms</span>`;
    hudRttBadge.textContent = on ? `${tr} · g${gen}` : "idle";
    hudRttSub.textContent = "avg — · min/max —";
  }
  drawSingleSpark(sparkRtt, rttHist, 20);

  const bufMs = s?.stats.bufferMs ?? 0;
  const underruns = s?.stats.underruns ?? 0;
  const gaps = s?.stats.sequenceGaps ?? 0;
  if (hasJitter && on) {
    hudJitterVal.innerHTML = `${rxJitterMs.toFixed(1)} <span class="hud-unit">ms</span>`;
  } else {
    hudJitterVal.innerHTML = `— <span class="hud-unit">ms</span>`;
  }
  hudJitterBadge.textContent = on ? `buf ${bufMs}ms` : "buf —";
  hudJitterSub.textContent = `${underruns} underrun · ${gaps} gaps`;
  drawSingleSpark(sparkJitter, jitterHist, 5);

  hudRxKbps.textContent = rxKbps.toFixed(1);
  hudTxKbps.textContent = txKbps.toFixed(1);
  const mc = call?.peer.mediaCounters;
  const dup = s?.stats.duplicatesDropped ?? 0;
  hudBitrateSub.textContent = `${mc?.rxPackets ?? 0}/${mc?.txPackets ?? 0} pkt · ${dup} dup`;
  drawBitrateSpark();

  const rx = s?.audio.levels.rx ?? 0;
  const tx = s?.audio.levels.tx ?? 0;
  const spkOn = s ? !s.audio.outputMuted : speakerPref;
  vuRx.style.width = `${rx}%`;
  vuRx.classList.toggle("muted", !spkOn);
  vuRx.parentElement?.setAttribute("aria-valuenow", String(rx));
  vuRxDb.textContent = pctToDb(rx);
  vuTx.style.width = `${tx}%`;
  vuTx.parentElement?.setAttribute("aria-valuenow", String(tx));
  vuTxDb.textContent = pctToDb(tx);
  hudAudioBadge.textContent = tx > 8 ? "tx live" : rx > 8 ? "rx live" : "silent";
  hudAudioSub.textContent = `rx ${rx}% · tx ${tx}% · 48kHz Opus`;
}

function addBubble(author: string, text: string, cls: "self" | "aria" | "peer"): void {
  chatFeed.querySelector(".empty")?.remove();
  chatFeed.append(
    el(
      "div",
      { cls: `bubble ${cls}` },
      el("span", { cls: "bubble-author", text: author }),
      el("span", { text }),
    ),
  );
  while (chatFeed.children.length > 50) chatFeed.firstElementChild?.remove();
  chatFeed.scrollTop = chatFeed.scrollHeight;
}

async function postApi(path: string, body: Record<string, unknown>, label: string): Promise<void> {
  try {
    const r = await fetch(`/api${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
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

function setBtn(
  btn: HTMLButtonElement,
  lbl: Element,
  disabled: boolean,
  text: string,
  cls: string,
): void {
  btn.disabled = disabled;
  lbl.textContent = text;
  btn.className = cls;
}

function syncUI(s = call?.state): void {
  const conn = s?.connection ?? idleState;
  const on = isActive(conn);
  const attached = conn === "attached";
  const audio = s?.audio;
  const spkOn = audio ? !audio.outputMuted : speakerPref;
  const rx = audio?.levels.rx ?? 0;
  const tx = audio?.levels.tx ?? 0;
  const granted = s?.grants?.canPublishAudio === true;
  const micLive = audio?.micEnabled === true;
  const toneLive = audio?.sourceEnabled === true;
  const selfPending = Boolean(
    s?.sessionId && status?.pending_permissions.some((p) => p.session_id === s.sessionId),
  );
  if (granted) micPending = false;

  stateDot.className = `dot ${conn}`;
  if (joining && conn === "connecting") {
    joinBtn.textContent = "Connecting…";
    joinBtn.className = "dock-btn warn";
    joinBtn.disabled = true;
  } else {
    joinBtn.disabled = false;
    joinBtn.textContent = on ? "Leave" : conn === "closed" ? "Reconnect" : "Join Call";
    joinBtn.className = on ? "danger" : "primary";
  }
  nameInput.disabled = on;
  listenOnlyBtn.disabled = on;
  listenOnlyBtn.classList.toggle("active", listenOnly);
  listenOnlyBtn.setAttribute("aria-pressed", String(listenOnly));

  speakerBtn.classList.toggle("active", spkOn);
  speakerBtn.setAttribute("aria-pressed", String(spkOn));
  speakerBtn.textContent = spkOn ? "Speaker On" : "Speaker Off";
  rxMeter.classList.toggle("muted", !spkOn);
  rxMeter.style.width = `${rx}%`;
  rxMeter.parentElement?.setAttribute("aria-valuenow", String(rx));
  if (s) {
    continuityPill.textContent =
      `${s.stats.rxPackets} pkt · ${s.stats.sequenceGaps} gaps · ${s.stats.duplicatesDropped} dup · ${s.stats.underruns} underrun`;
  }

  if (!on || !audio?.supported) {
    setBtn(micBtn, micLabel, true, "Mic", "dock-btn");
    setBtn(toneBtn, toneBtn, true, "Test Tone", "dock-btn");
  } else if (micLive) {
    setBtn(micBtn, micLabel, false, "Stop Mic", "dock-btn active");
    setBtn(toneBtn, toneBtn, !granted, "Test Tone", "dock-btn");
  } else if (granted) {
    setBtn(micBtn, micLabel, false, "Start Mic", "dock-btn primary");
    setBtn(
      toneBtn,
      toneBtn,
      false,
      toneLive ? "Stop Tone" : "Test Tone",
      toneLive ? "dock-btn active" : "dock-btn",
    );
  } else {
    const waiting = micPending || selfPending;
    setBtn(
      micBtn,
      micLabel,
      false,
      waiting ? "Hand Raised" : "Raise Hand",
      waiting ? "dock-btn warn" : "dock-btn",
    );
    setBtn(toneBtn, toneBtn, true, "Test Tone", "dock-btn");
  }
  txDot.classList.toggle("live", (micLive || toneLive) && tx > 4);
  muteBtn.hidden = !(micLive || toneLive);
  muteBtn.textContent = audio?.muted ? "Unmute" : "Mute";
  muteBtn.className = audio?.muted ? "dock-btn warn" : "dock-btn";

  netSwitchBtn.disabled = !attached;
  dropBtn.disabled = !(attached && s?.sessionId);
  chatInput.disabled = !on;
  chatBtn.disabled = !on;
  largeEvBtn.disabled = !on;
  document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((b) => {
    b.disabled = !on;
  });
  const curQ = status?.quality_override ?? "";
  document.querySelectorAll<HTMLButtonElement>(".q-btn").forEach((b) => {
    b.classList.toggle("active", (b.dataset.level ?? "") === curQ);
    b.disabled = !status;
  });

  const self = s?.sessionId ? status?.sessions.find((p) => p.session_id === s.sessionId) : undefined;
  if (conn === "reconnecting" || conn === "handover") {
    connPill.textContent = `${conn.toUpperCase()} · g${s?.generation ?? 0}`;
    connPill.className = "pill warn mono tabular";
  } else if (conn === "connecting") {
    connPill.textContent = "CONNECTING…";
    connPill.className = "pill warn mono tabular";
  } else if (attached && self) {
    connPill.textContent = `${self.node} · ${self.transport.toUpperCase()} · g${self.generation}`;
    connPill.className = "pill ok mono tabular";
  } else if (attached) {
    connPill.textContent = `attached · ${(s?.transport ?? "ws").toUpperCase()} · g${s?.generation ?? 0}`;
    connPill.className = "pill ok mono tabular";
  } else if (conn === "closed") {
    connPill.textContent = "closed";
    connPill.className = "pill bad mono tabular";
  } else {
    connPill.textContent = conn;
    connPill.className = "pill mono tabular";
  }

  renderHud(s);
  if (status) renderCluster(status, s);
}

function closeAllMenus(except?: string): void {
  for (const id of [...openMenus]) {
    if (id !== except) openMenus.delete(id);
  }
  participantsList.querySelectorAll<HTMLDetailsElement>(".p-menu").forEach((d) => {
    if (d.dataset.sid !== except) d.open = false;
  });
}

function renderCluster(st: StatusResp, s?: PiccoloCallState): void {
  // The SFU keeps lost sessions resumable for a while; to everyone else they are gone.
  const present = st.sessions.filter((p) => p.connected || p.session_id === s?.sessionId);
  const sid = s?.sessionId ?? "";
  const on = isActive(s?.connection) && Boolean(sid);
  const selfNode = st.sessions.find((p) => p.session_id === sid)?.node ?? "";
  const tx = s?.audio.levels.tx ?? 0;
  const selfLive = Boolean(s && (s.audio.micEnabled || s.audio.sourceEnabled));
  const pendingSids = new Set(st.pending_permissions.map((p) => p.session_id));
  const liveSids = new Set(present.map((p) => p.session_id));
  for (const id of [...openMenus]) {
    if (!liveSids.has(id)) openMenus.delete(id);
  }
  for (const id of [...prevPeerCounters.keys()]) {
    if (!liveSids.has(id)) prevPeerCounters.delete(id);
  }
  for (const id of [...tiles.keys()]) {
    if (id.startsWith("s:") && !liveSids.has(id.slice(2))) tiles.delete(id);
  }

  participantCount.textContent = `${st.sessions.filter((p) => p.connected).length} online`;
  if (st.continuity) {
    clusterStats.textContent = `${st.continuity.prewarms_completed} prewarm · ${st.continuity.migrations_completed} mig · ${st.continuity.uplink_dups_deduped} dedup`;
  }

  if (present.length === 0) {
    setChildren(participantsList, [el("div", { cls: "empty", text: "No active participants" })]);
  } else {
    setChildren(
      participantsList,
      present.map((p) => {
        const isSelf = Boolean(sid && p.session_id === sid);
        const pending = pendingSids.has(p.session_id);
        const others = st.nodes.filter((n) => n.id !== p.node).map((n) => n.id);
        const key = JSON.stringify([
          isSelf, pending, others, p.name, p.connected, p.muted, p.moderator_muted, p.pinned, p.backstage, p.transport,
        ]);
        const { root, refs } = cachedTile(`s:${p.session_id}`, key, () => participantTile(p, isSelf, pending, others));

        const t = liveTelemetry.get(p.participant_id) ?? p;
        const q = Math.max(0, Math.min(3, t.conn_quality));
        refs.quality!.dataset.q = String(q);
        refs.quality!.title = QUALITY_NAMES[q]!;
        const subParts = [`${p.node} · ${p.transport.toUpperCase()} · g${p.generation}`];
        if (isSelf && latestRttMs !== undefined) subParts.push(`${latestRttMs.toFixed(1)} ms`);
        else if (p.last_qst1) subParts.push(`${p.last_qst1.rtt_ms.toFixed(1)} ms`);
        refs.meta!.textContent = subParts.join(" · ");
        const rates = prevPeerCounters.get(p.session_id);
        refs.rates!.textContent = isSelf
          ? `rx ${rxKbps.toFixed(1)}k · tx ${txKbps.toFixed(1)}k · jit ${rxJitterMs.toFixed(1)}ms`
          : `rx ${(rates?.rxKbps ?? 0).toFixed(1)}k · tx ${(rates?.txKbps ?? 0).toFixed(1)}k · jit ${p.uplink_jitter_ms.toFixed(1)}ms`;
        const pct = isSelf && selfLive ? tx : Math.min(100, Math.round((t.audio_level / 31) * 100));
        refs.level!.style.width = `${pct}%`;
        root.classList.toggle("speaking", t.is_speaking || (isSelf && tx > 10));
        return root;
      }),
    );
  }

  setChildren(
    nodesList,
    st.nodes.map((n) => {
      const cur = on && selfNode === n.id;
      const key = JSON.stringify([on, cur, n.session_count, sid]);
      return cachedTile(`n:${n.id}`, key, () => ({ root: nodeCard(n, on, cur, sid), refs: {} })).root;
    }),
  );
}

/** Like `replaceChildren`, but leaves the DOM alone when nothing moved. */
function setChildren(parent: HTMLElement, kids: HTMLElement[]): void {
  if (kids.length !== parent.children.length || kids.some((k, i) => parent.children[i] !== k)) {
    parent.replaceChildren(...kids);
  }
}

function cachedTile(id: string, key: string, build: () => Omit<Tile, "key">): Tile {
  let tile = tiles.get(id);
  if (tile?.key !== key) {
    tile = { key, ...build() };
    tiles.set(id, tile);
  }
  return tile;
}

function participantTile(p: SessionStatus, isSelf: boolean, pending: boolean, others: string[]): Omit<Tile, "key"> {
  const isAria = p.user_id === "aria";
  const quality = el("span", { cls: "q-bars" }, el("span"), el("span"), el("span"), el("span"));
  const meta = el("span");
  const rates = el("div", { cls: "tile-rates mono tabular" });
  const level = el("div");

  const badges: (Node | string)[] = [el("span", { text: p.name })];
  const badge = (cls: string, text: string) => badges.push(el("span", { cls: `pill ${cls}`, text }));
  if (isSelf) badge("accent", "You");
  if (isAria) badge("aria", "Bot");
  if (!p.connected) badge("warn", "Reconnecting");
  if (p.muted) badge("warn", "Muted");
  if (p.pinned) badge("accent", "Pinned");
  if (p.backstage) badge("aria", "Backstage");
  if (pending) badge("warn", "Hand Raised");

  const item = (label: string, fn: () => void, cls = "menu-item") =>
    el("button", {
      cls,
      text: label,
      onClick: () => {
        closeAllMenus();
        fn();
      },
    });
  const mod = (action: string, verb: string, cls?: string) =>
    item(verb, () => void postApi("/moderate", { session_id: p.session_id, action }, `${action} ${p.name}`), cls);
  const panel: Node[] = [
    mod(p.moderator_muted ? "unmute" : "mute", p.moderator_muted ? "Lift Mute" : "Mute"),
    mod(p.pinned ? "unpin" : "pin", p.pinned ? "Unpin" : "Pin"),
    mod(p.backstage ? "backstage_off" : "backstage_on", p.backstage ? "Move to Stage" : "Move Backstage"),
    item(
      "Drop Link",
      () => void postApi("/drop", { session_id: p.session_id }, `drop ${p.name}`),
      "menu-item danger",
    ),
  ];
  if (others.length) {
    panel.push(el("div", { cls: "menu-sep" }), el("div", { cls: "menu-label", text: "Migrate to" }));
    for (const target of others) {
      panel.push(
        item(target, () =>
          void postApi(
            "/migrate",
            { session_id: p.session_id, target, transport: isSelf ? "wss" : p.transport || "quic" },
            `migrate ${p.name} → ${target}`,
          ),
        ),
      );
    }
  }
  if (!isSelf) panel.push(el("div", { cls: "menu-sep" }), mod("kick", "Kick", "menu-item danger"));

  const menu = el(
    "details",
    { cls: "p-menu", open: openMenus.has(p.session_id), dataset: { sid: p.session_id } },
    el("summary", { title: "Participant actions", text: "⋯" }),
    el("div", { cls: "p-menu-panel" }, ...panel),
  );
  menu.addEventListener("toggle", () => {
    if (menu.open) {
      openMenus.add(p.session_id);
      closeAllMenus(p.session_id);
    } else {
      openMenus.delete(p.session_id);
    }
  });

  const root = el(
    "div",
    { cls: "tile" },
    el(
      "div",
      { cls: "tile-top" },
      el("div", {
        cls: `avatar${isSelf ? " self" : isAria ? " aria" : ""}`,
        text: (p.name.trim()[0] ?? "?").toUpperCase(),
      }),
      el(
        "div",
        { cls: "tile-info" },
        el("div", { cls: "tile-name" }, ...badges),
        el("div", { cls: "tile-meta mono tabular" }, quality, meta),
        rates,
      ),
      menu,
    ),
    el("div", { cls: "tile-bar" }, level),
  );
  if (pending) {
    const decide = (action: string, text: string, cls: string) =>
      el("button", {
        cls: `small ${cls}`,
        text,
        onClick: () =>
          void postApi("/permission", { session_id: p.session_id, action }, `${action} ${p.name}`),
      });
    root.append(
      el(
        "div",
        { cls: "tile-hand" },
        el("span", { text: "Mic requested" }),
        el("div", { cls: "row" }, decide("approve", "Approve", "ok"), decide("deny", "Deny", "danger")),
      ),
    );
  }
  return { root, refs: { quality, meta, rates, level } };
}

function nodeCard(n: NodeStatus, on: boolean, cur: boolean, sid: string): HTMLElement {
  return el(
    "div",
    { cls: `node-card${cur ? " active" : ""}` },
    el(
      "div",
      { cls: "node-top" },
      el("span", { cls: "node-name mono", text: n.id }),
      el("span", {
        cls: `pill ${cur ? "ok" : "subtle"} tabular`,
        text: cur ? `Active · ${n.session_count}` : `${n.session_count} sess`,
      }),
    ),
    el(
      "div",
      { cls: "node-actions" },
      el("button", {
        cls: "small",
        text: cur ? "Current" : "Migrate",
        disabled: !on || cur,
        onClick: () => {
          if (sid) {
            void postApi("/migrate", { session_id: sid, target: n.id, transport: "wss" }, `migrate → ${n.id}`);
          }
        },
      }),
      el("button", {
        cls: "small",
        text: "Drain",
        disabled: n.session_count === 0,
        onClick: () => void postApi("/drain", { node: n.id, transport: "auto" }, `drain ${n.id}`),
      }),
    ),
  );
}

async function refreshStatus(): Promise<void> {
  try {
    const r = await fetch("/api/status");
    if (!r.ok) return;
    const next = (await r.json()) as StatusResp;
    const now = performance.now();
    const dtMs = prevStatusAt > 0 ? Math.max(1, now - prevStatusAt) : 0;
    prevStatusAt = now;
    for (const p of next.sessions) {
      const prev = prevPeerCounters.get(p.session_id);
      if (prev && dtMs > 0) {
        const dRx = p.rx_bytes >= prev.rxBytes ? p.rx_bytes - prev.rxBytes : 0;
        const dTx = p.tx_bytes >= prev.txBytes ? p.tx_bytes - prev.txBytes : 0;
        prevPeerCounters.set(p.session_id, {
          rxBytes: p.rx_bytes,
          txBytes: p.tx_bytes,
          rxKbps: (dRx * 8) / dtMs,
          txKbps: (dTx * 8) / dtMs,
        });
      } else {
        prevPeerCounters.set(p.session_id, {
          rxBytes: p.rx_bytes,
          txBytes: p.tx_bytes,
          rxKbps: 0,
          txKbps: 0,
        });
      }
    }
    status = next;
    syncUI();
  } catch {
    /* ignore */
  }
}

function resetLocal(next: string): PiccoloCall | undefined {
  stopMetricLoops();
  micPending = false;
  joining = false;
  openMenus.clear();
  const old = call;
  call = undefined;
  idleState = next;
  liveTelemetry.clear();
  resetTelemetry();
  syncUI();
  return old;
}

async function joinCall(): Promise<void> {
  if (joining) return;
  if (call) {
    const prev = resetLocal("connecting");
    prev?.close();
  }
  joining = true;
  liveTelemetry.clear();
  continuityPill.textContent = "0 pkt · 0 gaps · 0 dup · 0 underrun";
  resetTelemetry();
  idleState = "connecting";
  syncUI();
  await refreshStatus();

  const firstWss = status?.nodes[0]?.wss_url ?? "";
  if (!firstWss) {
    joining = false;
    idleState = "idle";
    syncUI();
    log("errors", "join", "No SFU node available");
    return;
  }

  const cur = createBrowserCall({
    url: firstWss,
    transformUrl: bridgeUrl,
    callCid: status?.call_cid ?? "default:piccolo-showcase",
    maxRetries: 0,
    auth: {
      user_id: `web-${tabId}`,
      name: nameInput.value.trim() || `Web #${tabId}`,
      ...(listenOnly ? { roles: ["listener"] } : {}),
    },
    audio: { outputMuted: !speakerPref },
  });
  call = cur;

  cur.subscribe((s) => {
    if (call !== cur) return;
    syncUI(s);
  });

  cur.on("state_changed", (e) => {
    if (call !== cur) return;
    if (e.to === "reconnecting" || e.to === "handover") {
      if (disconnectStartedAt === 0) disconnectStartedAt = performance.now();
    }
    log("lifecycle", "state", `${e.from} → ${e.to}`);
    syncUI(cur.state);
  });

  cur.on("attached", (e) => {
    if (call !== cur) return;
    const elapsed = disconnectStartedAt > 0 ? Math.round(performance.now() - disconnectStartedAt) : 0;
    disconnectStartedAt = 0;
    log(
      "lifecycle",
      "attached",
      elapsed > 0
        ? `reconnected in ${elapsed}ms · ${e.info.transport} g${e.info.generation}`
        : `${e.info.transport} g${e.info.generation} · ${e.info.sessionId}`,
    );
    void refreshStatus();
  });

  cur.on("session_update", (e) => {
    if (call !== cur) return;
    if (e.update.grants) log("state", "grants", `mic=${e.update.grants.canPublishAudio}`);
    if (e.update.remoteMutes.length > 0) {
      log("state", "mute", `remote_mutes=${e.update.remoteMutes.length}`);
    }
  });

  cur.on("state_updated", (e) => {
    if (call !== cur) return;
    log("state", "state", `v${e.delta.version} · ${e.snapshot.total} online`);
    void refreshStatus();
  });

  cur.on("error", (e) => {
    if (call === cur) log("errors", "call", e.error.message);
  });

  cur.on("closed", (e) => {
    if (call !== cur) return;
    resetLocal("closed");
    log("lifecycle", "closed", `code=${e.code}`);
    void refreshStatus();
  });

  cur.audio.onFrame((frame) => {
    if (call !== cur || frame.isRecovered) return;
    const ssrc = frame.packet.ssrc >>> 0;
    const seq = frame.packet.sequenceNumber & 0xffff;
    const ts = frame.packet.timestamp >>> 0;
    const transit = performance.now() - ts / 48;
    let st = jitterBySsrc.get(ssrc);
    if (!st) {
      if (jitterBySsrc.size >= 64) {
        const oldest = jitterBySsrc.keys().next().value;
        if (oldest !== undefined) jitterBySsrc.delete(oldest);
      }
      st = { lastSeq: seq, lastTs: ts, lastTransit: transit, jitter: 0 };
      jitterBySsrc.set(ssrc, st);
      return;
    }
    jitterBySsrc.delete(ssrc);
    jitterBySsrc.set(ssrc, st);
    let seqDiff = (seq - st.lastSeq) & 0xffff;
    if (seqDiff >= 0x8000) seqDiff -= 0x10000;
    const tsDiff = (ts - st.lastTs) | 0;
    if ((seqDiff <= 0 && seqDiff >= -3000) || (tsDiff <= 0 && tsDiff >= -240_000)) {
      return;
    }
    const d = Math.abs(transit - st.lastTransit);
    st.lastSeq = seq;
    st.lastTs = ts;
    st.lastTransit = transit;
    if (d > 5000) return;
    st.jitter += (d - st.jitter) / 16;
    rxJitterMs = st.jitter;
    hasJitter = true;
  });

  cur.onEvent<{ seq?: number; t?: number }>("metrics.pong", (msg) => {
    if (call !== cur || typeof msg?.t !== "number") return;
    const rtt = Math.max(0.1, performance.now() - msg.t);
    latestRttMs = rtt;
    lastPongAt = performance.now();
    rttCount++;
    rttSum += rtt;
    if (rtt < rttMin) rttMin = rtt;
    if (rtt > rttMax) rttMax = rtt;
    pushHist(rttHist, rtt);
    renderHud(cur.state);
  });

  cur.onEvent<{
    participants?: Array<{
      participant_id: number;
      is_speaking: boolean;
      audio_level: number;
      conn_quality: number;
    }>;
  }>("call.telemetry", (msg) => {
    if (call !== cur || !msg?.participants) return;
    liveTelemetry.clear();
    for (const p of msg.participants) liveTelemetry.set(p.participant_id, p);
    if (status) renderCluster(status, cur.state);
  });
  cur.onEvent<{ text?: string }>("aria.reply", (msg) => {
    if (call !== cur) return;
    addBubble("Aria", msg?.text ?? "", "aria");
    log("events", "aria.reply", msg?.text ?? "");
  });
  cur.onEvent<{ text?: string; from?: string }>("chat.message", (msg) => {
    if (call !== cur) return;
    const author = msg?.from || "Peer";
    addBubble(author, msg?.text ?? "", "peer");
    log("events", "chat.message", `${author}: ${msg?.text ?? ""}`);
  });
  const onReact = (name: string) => (msg: { emoji?: string }) => {
    if (call !== cur) return;
    const emoji = msg?.emoji || "✨";
    reactionEcho.textContent = name === "aria.reaction" ? `Aria ${emoji}` : emoji;
    reactionEcho.hidden = false;
    log("events", `${name}*`, emoji);
  };
  cur.onEvent("aria.reaction", onReact("aria.reaction"));
  cur.onEvent("reaction.burst", onReact("reaction.burst"));
  cur.onEvent("permission.denied", () => {
    if (call !== cur) return;
    micPending = false;
    log("state", "permission", "denied");
    void refreshStatus();
  });
  cur.onEvent("permission.granted", () => {
    if (call !== cur) return;
    micPending = false;
    log("state", "permission", "granted");
    void refreshStatus();
  });
  cur.on("custom_event", (e) => {
    if (call !== cur) return;
    if (e.event.data.length > 4096) {
      largeEvStatus.textContent = `rx ${(e.event.data.length / 1024).toFixed(0)} KiB`;
      largeEvStatus.className = "pill ok mono";
      largeEvStatus.hidden = false;
      log("events", "large_rx", `${(e.event.data.length / 1024).toFixed(0)} KiB`);
    } else if (!NAMED_EVENTS.has(e.event.name) && !e.event.name.startsWith("permission.")) {
      log(
        "events",
        e.reliable ? e.event.name : `${e.event.name}*`,
        dec.decode(e.event.data).slice(0, 100),
      );
    }
  });

  startMetricLoops(cur);
  log("lifecycle", "join", `dialing ${firstWss}`);
  try {
    await cur.join();
    if (call === cur) {
      joining = false;
      syncUI(cur.state);
    }
  } catch (err) {
    joining = false;
    cur.close();
    if (call === cur) resetLocal("idle");
    log("errors", "join", err instanceof Error ? err.message : String(err));
  }
}

listenOnlyBtn.addEventListener("click", () => {
  if (!isActive()) {
    listenOnly = !listenOnly;
    syncUI();
  }
});

document.addEventListener("click", (e) => {
  if (!(e.target instanceof Element) || !e.target.closest(".p-menu")) {
    closeAllMenus();
  }
});

joinBtn.addEventListener("click", () => {
  if (!isActive()) {
    void joinCall();
    return;
  }
  const old = resetLocal("idle");
  log("lifecycle", "leave", "Left call");
  if (old) {
    void old
      .leave()
      .catch(() => {})
      .finally(() => {
        old.close();
        void refreshStatus();
      });
  }
});

speakerBtn.addEventListener("click", () => {
  speakerPref = call ? call.state.audio.outputMuted : !speakerPref;
  if (call) {
    call.audio.setOutputMuted(!speakerPref);
    log("state", "speaker", speakerPref ? "on" : "off");
  } else {
    syncUI();
  }
});

netSwitchBtn.addEventListener("click", () => {
  if (!call || call.state.connection !== "attached") return;
  netSwitchBtn.disabled = true;
  log("lifecycle", "handover", "networkChanged() triggered");
  void call
    .networkChanged()
    .catch((e) => log("errors", "network", String(e)))
    .finally(() => {
      syncUI();
      void refreshStatus();
    });
});

dropBtn.addEventListener("click", () => {
  if (!call || !call.sessionId) return;
  const sid = call.sessionId;
  log("lifecycle", "drop", `cutting transport for ${sid}`);
  void postApi("/drop", { session_id: sid }, `drop ${sid}`);
});

micBtn.addEventListener("click", () => {
  void (async () => {
    if (!call || !isActive()) return;
    if (call.state.grants?.canPublishAudio) {
      const next = !call.state.audio.micEnabled;
      await call.audio.setMic(next);
      log("state", "mic", next ? "started" : "stopped");
      void refreshStatus();
      return;
    }
    if (micPending) return;
    micPending = true;
    syncUI();
    await call.send("permission.request", { reason: "Requesting mic access" });
    log("events", "permission", "Raised hand for mic");
    void refreshStatus();
  })().catch((e) => {
    micPending = false;
    syncUI();
    log("errors", "mic", String(e));
  });
});

toneBtn.addEventListener("click", () => {
  void (async () => {
    if (!call || !isActive() || !call.state.grants?.canPublishAudio) return;
    const next = !call.state.audio.sourceEnabled;
    await call.audio.setTone(next);
    log("events", "tone", next ? "Publishing Opus test chime" : "Stopped test chime");
    void refreshStatus();
  })().catch((e) => {
    syncUI();
    log("errors", "tone", String(e));
  });
});

muteBtn.addEventListener("click", () => {
  if (call && (call.state.audio.micEnabled || call.state.audio.sourceEnabled)) {
    const next = !call.state.audio.muted;
    void call.audio.setMuted(next).then(() => {
      log("state", "mute", next ? "muted" : "unmuted");
      void refreshStatus();
    });
  }
});

chatForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const text = chatInput.value.trim();
  if (!text || !call || !isActive()) return;
  chatInput.value = "";
  const from = nameInput.value.trim() || `Web #${tabId}`;
  addBubble(`${from} (You)`, text, "self");
  log("events", "chat.tx", text);
  void call.send("chat.message", { text, from }).catch((err) => log("errors", "chat", String(err)));
});

document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((b) =>
  b.addEventListener("click", () => {
    const emoji = b.dataset.emoji ?? "🔥";
    if (call && isActive()) {
      log(
        "events",
        "reaction*",
        call.send("reaction.burst", { emoji }, { reliable: false }) ? emoji : "dropped",
      );
    }
  }),
);

largeEvBtn.addEventListener("click", () => {
  if (!call || !isActive()) return;
  const payload = new Uint8Array(48 * 1024);
  for (let i = 0; i < payload.length; i++) payload[i] = (i * 31 + 7) & 0xff;
  const t0 = performance.now();
  largeEvBtn.disabled = true;
  largeEvStatus.textContent = "sending…";
  largeEvStatus.className = "pill warn mono";
  largeEvStatus.hidden = false;
  void call
    .send("large.from-web", payload)
    .then(() => {
      const ms = Math.max(1, Math.round(performance.now() - t0));
      largeEvStatus.textContent = `48 KiB · ${ms}ms`;
      largeEvStatus.className = "pill ok mono";
      log("events", "large_tx", `48 KiB in ${ms}ms`);
    })
    .catch(() => {
      largeEvStatus.textContent = "failed";
      largeEvStatus.className = "pill bad mono";
      log("errors", "large_tx", "failed");
    })
    .finally(() => {
      largeEvBtn.disabled = !isActive();
    });
});

document.querySelectorAll<HTMLButtonElement>(".q-btn").forEach((b) =>
  b.addEventListener("click", () => {
    if (status) {
      void postApi(
        "/quality",
        { level: b.dataset.level ?? "" },
        `quality=${b.dataset.level || "auto"}`,
      );
    }
  }),
);

document.querySelectorAll<HTMLButtonElement>(".filter-pill").forEach((p) =>
  p.addEventListener("click", () => {
    activeFilter = p.dataset.filter ?? "all";
    document
      .querySelectorAll<HTMLButtonElement>(".filter-pill")
      .forEach((x) => x.classList.toggle("active", x === p));
    timeline.querySelectorAll<HTMLElement>(".tl-row").forEach((r) => {
      r.hidden = activeFilter !== "all" && r.dataset.cat !== activeFilter;
    });
  }),
);

$("clear-log-btn").addEventListener("click", () => {
  timeline.replaceChildren();
  logTotal = 0;
  logCount.textContent = "0";
});

window.addEventListener("online", () => log("lifecycle", "network", "browser online"));
window.addEventListener("offline", () => log("lifecycle", "network", "browser offline"));

window.addEventListener("pagehide", () => resetLocal("idle")?.close());
setInterval(() => void refreshStatus(), 1_500);
syncUI();
void refreshStatus();
log("lifecycle", "init", `tab=${tabId} ready`);
