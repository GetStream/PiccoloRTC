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
]);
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
const rxMeter = $("rx-meter");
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
let listenOnly = false;
let speakerPref = true;
let micPending = false;
let logTotal = 0;
let activeFilter = "all";
let unloaded = false;
const openMenus = new Set<string>();
const liveTelemetry = new Map<
  number,
  { is_speaking: boolean; audio_level: number; conn_quality: number }
>();

const isActive = (c = call?.state.connection) =>
  c === "attached" || c === "handover" || c === "reconnecting";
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
  joinBtn.textContent = on ? "Leave" : "Join Call";
  joinBtn.className = on ? "danger" : "primary";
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
    continuityPill.textContent = `${s.stats.rxPackets} pkt · ${s.stats.sequenceGaps} gaps · ${s.stats.duplicatesDropped} dup`;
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

  netSwitchBtn.disabled = conn !== "attached";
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
  connPill.textContent =
    on && self ? `${self.node} · ${self.transport.toUpperCase()} · g${self.generation}` : conn;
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
  const sid = s?.sessionId ?? "";
  const on = isActive(s?.connection) && Boolean(sid);
  const selfNode = st.sessions.find((p) => p.session_id === sid)?.node ?? "";
  const tx = s?.audio.levels.tx ?? 0;
  const selfLive = Boolean(s && (s.audio.micEnabled || s.audio.sourceEnabled));
  const pendingSids = new Set(st.pending_permissions.map((p) => p.session_id));
  const liveSids = new Set(st.sessions.map((p) => p.session_id));
  for (const id of [...openMenus]) {
    if (!liveSids.has(id)) openMenus.delete(id);
  }

  participantCount.textContent = `${st.sessions.length} online`;
  if (st.continuity) {
    clusterStats.textContent = `${st.continuity.prewarms_completed} prewarm · ${st.continuity.migrations_completed} mig · ${st.continuity.uplink_dups_deduped} dedup`;
  }

  if (st.sessions.length === 0) {
    participantsList.replaceChildren(el("div", { cls: "empty", text: "No active participants" }));
  } else {
    participantsList.replaceChildren(
      ...st.sessions.map((p) => {
        const isSelf = Boolean(sid && p.session_id === sid);
        const isAria = p.user_id === "aria";
        const t = liveTelemetry.get(p.participant_id) ?? p;
        const q = Math.max(0, Math.min(3, t.conn_quality));
        const qBars = el(
          "span",
          { cls: "q-bars", dataset: { q: String(q) }, title: QUALITY_NAMES[q] },
          el("span"),
          el("span"),
          el("span"),
          el("span"),
        );
        const subParts = [`${p.node} · ${p.transport.toUpperCase()} · g${p.generation}`];
        if (p.last_qst1) subParts.push(`${p.last_qst1.rtt_ms.toFixed(1)} ms`);

        const badges: (Node | string)[] = [el("span", { text: p.name })];
        const badge = (cls: string, text: string) => badges.push(el("span", { cls: `pill ${cls}`, text }));
        if (isSelf) badge("accent", "You");
        if (isAria) badge("aria", "Bot");
        if (p.muted) badge("warn", "Muted");
        if (p.pinned) badge("accent", "Pinned");
        if (p.backstage) badge("aria", "Backstage");
        if (pendingSids.has(p.session_id)) badge("warn", "Hand Raised");

        const item = (label: string, fn: () => void, cls = "menu-item") =>
          el("button", {
            cls,
            text: label,
            onClick: () => {
              closeAllMenus();
              fn();
            },
          });
        const mod = (action: string, verb: string) =>
          item(verb, () => void postApi("/moderate", { session_id: p.session_id, action }, `${action} ${p.name}`));
        const panel: Node[] = [
          mod(p.muted ? "unmute" : "mute", p.muted ? "Unmute" : "Mute"),
          mod(p.pinned ? "unpin" : "pin", p.pinned ? "Unpin" : "Pin"),
          mod(p.backstage ? "backstage_off" : "backstage_on", p.backstage ? "Move to Stage" : "Move Backstage"),
        ];
        const others = st.nodes.filter((n) => n.id !== p.node);
        if (others.length) {
          panel.push(el("div", { cls: "menu-sep" }), el("div", { cls: "menu-label", text: "Migrate to" }));
          for (const n of others) {
            panel.push(
              item(n.id, () =>
                void postApi(
                  "/migrate",
                  {
                    session_id: p.session_id,
                    target: n.id,
                    transport: isSelf ? "wss" : p.transport || "quic",
                  },
                  `migrate ${p.name} → ${n.id}`,
                ),
              ),
            );
          }
        }
        if (!isSelf) {
          panel.push(
            el("div", { cls: "menu-sep" }),
            item(
              "Kick",
              () => void postApi("/moderate", { session_id: p.session_id, action: "kick" }, `kick ${p.name}`),
              "menu-item danger",
            ),
          );
        }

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

        const levelFill = el("div");
        const pct = isSelf && selfLive ? tx : Math.min(100, Math.round((t.audio_level / 40) * 100));
        levelFill.style.width = `${pct}%`;

        const tileKids: Node[] = [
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
              el("div", { cls: "tile-meta mono tabular" }, qBars, el("span", { text: subParts.join(" · ") })),
            ),
            menu,
          ),
          el("div", { cls: "tile-bar" }, levelFill),
        ];
        if (pendingSids.has(p.session_id)) {
          tileKids.push(
            el(
              "div",
              { cls: "tile-hand" },
              el("span", { text: "Mic requested" }),
              el(
                "div",
                { cls: "row" },
                el("button", {
                  cls: "small ok",
                  text: "Approve",
                  onClick: () =>
                    void postApi("/permission", { session_id: p.session_id, action: "approve" }, `approve ${p.name}`),
                }),
                el("button", {
                  cls: "small danger",
                  text: "Deny",
                  onClick: () =>
                    void postApi("/permission", { session_id: p.session_id, action: "deny" }, `deny ${p.name}`),
                }),
              ),
            ),
          );
        }
        const speaking = t.is_speaking || (isSelf && tx > 10);
        return el("div", { cls: `tile${speaking ? " speaking" : ""}` }, ...tileKids);
      }),
    );
  }

  nodesList.replaceChildren(
    ...st.nodes.map((n) => {
      const cur = on && selfNode === n.id;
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
    }),
  );
}

async function refreshStatus(): Promise<void> {
  try {
    const r = await fetch("/api/status");
    if (r.ok) {
      status = (await r.json()) as StatusResp;
      syncUI();
    }
  } catch {
    /* ignore */
  }
}

function resetLocal(next: string): PiccoloCall | undefined {
  micPending = false;
  openMenus.clear();
  const old = call;
  call = undefined;
  idleState = next;
  syncUI();
  return old;
}

async function joinCall(): Promise<void> {
  unloaded = false;
  liveTelemetry.clear();
  continuityPill.textContent = "0 pkt · 0 gaps · 0 dup";
  idleState = "connecting";
  syncUI();
  await refreshStatus();

  const firstWss = status?.nodes[0]?.wss_url ?? "";
  if (!firstWss) {
    idleState = "idle";
    syncUI();
    log("errors", "join", "No SFU node available");
    return;
  }

  const cur = createBrowserCall({
    url: firstWss,
    transformUrl: bridgeUrl,
    callCid: status?.call_cid ?? "default:piccolo-showcase",
    auth: {
      user_id: `web-${tabId}`,
      name: nameInput.value.trim() || `Web #${tabId}`,
      ...(listenOnly ? { roles: ["listener"] } : {}),
    },
    audio: { outputMuted: !speakerPref, dtx: true },
  });
  call = cur;

  let prevConn = cur.state.connection;
  let prevGrant = cur.state.grants?.canPublishAudio;
  cur.subscribe((s) => {
    if (call !== cur) return;
    if (s.connection !== prevConn) {
      log("lifecycle", "state", `${prevConn} → ${s.connection}`);
      prevConn = s.connection;
    }
    if (s.grants?.canPublishAudio !== prevGrant) {
      prevGrant = s.grants?.canPublishAudio;
      if (prevGrant !== undefined) log("state", "grants", `mic=${prevGrant}`);
    }
    syncUI(s);
  });

  cur.on("attached", (e) => {
    if (call !== cur) return;
    log("lifecycle", "attached", `${e.info.transport} g${e.info.generation}`);
    void refreshStatus();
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

  cur.onEvent<{
    participants?: Array<{
      participant_id: number;
      is_speaking: boolean;
      audio_level: number;
      conn_quality: number;
    }>;
  }>("call.telemetry", (msg) => {
    if (call !== cur || !msg?.participants) return;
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
    } else if (!NAMED_EVENTS.has(e.event.name) && !e.event.name.startsWith("permission.")) {
      log(
        "events",
        e.reliable ? e.event.name : `${e.event.name}*`,
        dec.decode(e.event.data).slice(0, 100),
      );
    }
  });

  try {
    await cur.join();
  } catch (err) {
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
  } else {
    syncUI();
  }
});

netSwitchBtn.addEventListener("click", () => {
  if (!call || call.state.connection !== "attached") return;
  netSwitchBtn.disabled = true;
  void call
    .networkChanged()
    .catch((e) => log("errors", "network", String(e)))
    .finally(() => {
      syncUI();
      void refreshStatus();
    });
});

micBtn.addEventListener("click", () => {
  void (async () => {
    if (!call || !isActive()) return;
    if (call.state.grants?.canPublishAudio) {
      await call.audio.setMic(!call.state.audio.micEnabled);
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
    await call.audio.setTone(!call.state.audio.sourceEnabled);
    if (call.state.audio.sourceEnabled) log("events", "tone", "Publishing Opus test chime");
    void refreshStatus();
  })().catch((e) => {
    syncUI();
    log("errors", "tone", String(e));
  });
});

muteBtn.addEventListener("click", () => {
  if (call && (call.state.audio.micEnabled || call.state.audio.sourceEnabled)) {
    void call.audio.setMuted(!call.state.audio.muted).then(() => void refreshStatus());
  }
});

chatForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const text = chatInput.value.trim();
  if (!text || !call || !isActive()) return;
  chatInput.value = "";
  const from = nameInput.value.trim() || `Web #${tabId}`;
  addBubble(`${from} (You)`, text, "self");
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
      largeEvStatus.textContent = `48 KiB · ${Math.max(1, Math.round(performance.now() - t0))}ms`;
      largeEvStatus.className = "pill ok mono";
    })
    .catch(() => {
      largeEvStatus.textContent = "failed";
      largeEvStatus.className = "pill bad mono";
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

const cleanup = () => {
  if (unloaded) return;
  unloaded = true;
  const old = resetLocal("idle");
  if (old) {
    void old.leave().catch(() => {});
    old.close();
  }
};
window.addEventListener("pagehide", cleanup);
window.addEventListener("beforeunload", cleanup);
setInterval(() => void refreshStatus(), 2_000);
syncUI();
void refreshStatus();
