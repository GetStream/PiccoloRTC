import {
  BrowserNetworkWatcher,
  PiccoloPeer,
  TrackType,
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

interface TelemetrySample {
  conn_quality: number;
  is_speaking: boolean;
  audio_level: number;
}

type TimelineCategory = "lifecycle" | "state" | "events" | "errors";
type TimelineFilter = "all" | TimelineCategory;

const $ = <T extends HTMLElement>(id: string): T => document.getElementById(id) as T;
const enc = new TextEncoder();
const dec = new TextDecoder();

const QUALITY_LABELS = ["Poor", "Fair", "Good", "Excellent"] as const;
const QUALITY_DISPLAY: Record<string, string> = {
  "": "Auto",
  excellent: "Excellent",
  good: "Good",
  fair: "Fair",
  poor: "Poor",
};

const tabTag = (() => {
  const buf = new Uint8Array(2);
  crypto.getRandomValues(buf);
  return Array.from(buf, (b) => b.toString(16).padStart(2, "0")).join("");
})();

const stateDot = $("state-dot");
const statePill = $("state-pill");
const connMeta = $("conn-meta");
const nameInput = $<HTMLInputElement>("name-input");
const urlOverride = $<HTMLInputElement>("url-override");
const joinBtn = $<HTMLButtonElement>("join-btn");
const leaveBtn = $<HTMLButtonElement>("leave-btn");
const playToggle = $<HTMLButtonElement>("play-toggle");
const playoutBadge = $("playout-badge");
const micBtn = $<HTMLButtonElement>("mic-btn");
const muteBtn = $<HTMLButtonElement>("mute-btn");
const rxMeter = $("rx-meter");
const rxStats = $("rx-stats");
const codecHint = $("codec-hint");
const nodesList = $("nodes-list");
const netSwitchBtn = $<HTMLButtonElement>("net-switch-btn");
const qualityState = $("quality-state");
const participantsList = $("participants-list");
const participantCount = $("participant-count");
const callCidMeta = $("call-cid-meta");
const reqMicBtn = $<HTMLButtonElement>("req-mic-btn");
const grantPill = $("grant-pill");
const permHint = $("perm-hint");
const pendingPerms = $("pending-perms");
const chatFeed = $("chat-feed");
const chatForm = $<HTMLFormElement>("chat-form");
const chatInput = $<HTMLInputElement>("chat-input");
const chatBtn = $<HTMLButtonElement>("chat-btn");
const reactionEcho = $("reaction-echo");
const largeEvBtn = $<HTMLButtonElement>("large-ev-btn");
const largeEvStatus = $("large-ev-status");
const timeline = $("timeline");
const clearTimelineBtn = $<HTMLButtonElement>("clear-timeline-btn");

nameInput.value = `Web Guest #${tabTag}`;

const hasWebCodecs = typeof AudioDecoder !== "undefined" && typeof AudioEncoder !== "undefined";

let peer: PiccoloPeer | undefined;
let watcher: BrowserNetworkWatcher | undefined;
let statusData: StatusResp | undefined;
let uiState = "idle";
let currentNodeId = "";
let speakerEnabled = true;
let micPublished = false;
let micRequestPending = false;
let activeFilter: TimelineFilter = "all";
let rxPackets = 0;
let lastRxAt = 0;
let smoothedRms = 0;

let audioCtx: AudioContext | undefined;
let micStream: MediaStream | undefined;
let micSource: MediaStreamAudioSourceNode | undefined;
let micEncoder: AudioEncoder | undefined;
let micNode: AudioNode | undefined;
let micWorkletCtx: AudioContext | undefined;

const telemetryByPid = new Map<number, TelemetrySample>();
const nodeCards = new Map<string, HTMLElement>();
const participantCards = new Map<string, HTMLElement>();
const permCards = new Map<string, HTMLElement>();

const PLAYOUT_WORKLET_CODE = `
class PcmPlayoutProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.cap = 24000;
    this.ring = new Float32Array(this.cap);
    this.readIdx = 0;
    this.writeIdx = 0;
    this.count = 0;
    this.target = 2880;
    this.maxBuffered = 9600;
    this.playing = false;
    this.fade = 0;
    this.playedSamples = 0;
    this.underruns = 0;
    this.blocks = 0;
    this.port.onmessage = (ev) => {
      const msg = ev.data;
      if (msg && msg.type === "reset") {
        this.readIdx = 0;
        this.writeIdx = 0;
        this.count = 0;
        this.playing = false;
        this.fade = 0;
        return;
      }
      if (!(msg instanceof Float32Array)) return;
      for (let i = 0; i < msg.length; i++) {
        if (this.count >= this.cap) {
          this.readIdx = (this.readIdx + 1) % this.cap;
          this.count--;
        }
        this.ring[this.writeIdx] = msg[i];
        this.writeIdx = (this.writeIdx + 1) % this.cap;
        this.count++;
      }
      if (this.count > this.maxBuffered) {
        const drop = this.count - this.target;
        this.readIdx = (this.readIdx + drop) % this.cap;
        this.count -= drop;
      }
    };
  }
  process(_inputs, outputs) {
    const out = outputs[0]?.[0];
    if (!out) return true;
    if (!this.playing) {
      if (this.count >= this.target) {
        this.playing = true;
        this.fade = 0;
      } else {
        out.fill(0);
        return true;
      }
    }
    let underran = false;
    for (let i = 0; i < out.length; i++) {
      if (this.count > 0) {
        let s = this.ring[this.readIdx];
        this.readIdx = (this.readIdx + 1) % this.cap;
        this.count--;
        if (this.fade < 64) {
          s *= this.fade / 64;
          this.fade++;
        }
        out[i] = s;
        this.playedSamples++;
      } else {
        out[i] = 0;
        underran = true;
      }
    }
    if (underran) {
      this.playing = false;
      this.fade = 0;
      this.underruns++;
    }
    this.blocks++;
    if (this.blocks >= 180) {
      this.blocks = 0;
      this.port.postMessage({
        playedMs: Math.round((this.playedSamples * 1000) / 48000),
        underruns: this.underruns,
        bufferMs: Math.round((this.count * 1000) / 48000),
      });
    }
    return true;
  }
}
registerProcessor("pcm-playout", PcmPlayoutProcessor);
`;

class OpusPlayoutEngine {
  private decoder: AudioDecoder | undefined;
  private gainNode: GainNode | undefined;
  private workletNode: AudioWorkletNode | undefined;
  private workletUrl: string | undefined;
  private workletReady = false;
  private workletInit: Promise<void> | undefined;
  private useFallback = false;
  private nextPlayTime = 0;
  private lastSsrc = 0;
  private lastRtpTs = 0;
  private unwrappedSamples = 0;
  private hasRtpAnchor = false;
  private decoderErrors = 0;
  private lastErrorLogAt = 0;

  playedMs = 0;
  underruns = 0;
  bufferMs = 60;

  ensureContextUnlocked(): AudioContext | undefined {
    if (typeof AudioContext === "undefined") return undefined;
    if (!audioCtx || audioCtx.state === "closed") {
      audioCtx = new AudioContext({ sampleRate: 48_000 });
    }
    if (audioCtx.state === "suspended") {
      void audioCtx.resume().catch(() => {});
    }
    if (!this.gainNode) {
      this.gainNode = audioCtx.createGain();
      this.gainNode.gain.value = speakerEnabled ? 1 : 0;
      this.gainNode.connect(audioCtx.destination);
    }
    this.ensureWorklet();
    if (hasWebCodecs && (!this.decoder || this.decoder.state === "closed")) {
      this.initDecoder();
    }
    return audioCtx;
  }

  setSpeakerEnabled(enabled: boolean): void {
    if (!audioCtx || !this.gainNode) return;
    if (enabled && audioCtx.state === "suspended") {
      void audioCtx.resume().catch(() => {});
    }
    const now = audioCtx.currentTime;
    this.gainNode.gain.cancelScheduledValues(now);
    this.gainNode.gain.setTargetAtTime(enabled ? 1 : 0, now, 0.012);
  }

  reset(): void {
    this.hasRtpAnchor = false;
    this.lastSsrc = 0;
    this.lastRtpTs = 0;
    this.unwrappedSamples = 0;
    this.playedMs = 0;
    this.underruns = 0;
    this.bufferMs = 60;
    this.nextPlayTime = 0;
    this.decoderErrors = 0;
    this.workletNode?.port.postMessage({ type: "reset" });
    if (this.decoder && this.decoder.state !== "closed") {
      try {
        this.decoder.reset();
        this.decoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 1 });
      } catch {
        this.recreateDecoder();
      }
    }
  }

  decodeFrame(frame: InboundAudioFrame): void {
    if (!hasWebCodecs) return;
    if (!audioCtx || !this.gainNode) return;
    if (!this.decoder || this.decoder.state === "closed") {
      if (this.decoderErrors < 12) this.initDecoder();
      else return;
    }
    if (!this.decoder || this.decoder.state !== "configured") return;

    const rtpTs = frame.packet.timestamp >>> 0;
    const ssrc = frame.packet.ssrc >>> 0;
    if (!this.hasRtpAnchor || ssrc !== this.lastSsrc) {
      this.hasRtpAnchor = true;
      this.lastSsrc = ssrc;
      this.lastRtpTs = rtpTs;
      this.unwrappedSamples = 0;
    } else {
      const delta = (rtpTs - this.lastRtpTs) | 0;
      this.lastRtpTs = rtpTs;
      if (delta > 0 && delta <= 48_000 * 5) {
        this.unwrappedSamples += delta;
      } else {
        this.unwrappedSamples += 960;
      }
    }

    const timestampUs = Math.round((this.unwrappedSamples * 1_000_000) / 48_000);
    try {
      this.decoder.decode(
        new EncodedAudioChunk({
          type: "key",
          timestamp: timestampUs,
          data: frame.packet.payload,
        }),
      );
      this.decoderErrors = 0;
    } catch {
      this.recoverDecoder("decode failed");
    }
  }

  private ensureWorklet(): void {
    if (!audioCtx || !this.gainNode || this.workletReady || this.useFallback || this.workletInit) return;
    if (!audioCtx.audioWorklet) {
      this.useFallback = true;
      playoutBadge.textContent = "Opus · 48 kHz · Fallback";
      return;
    }
    const ctx = audioCtx;
    const gain = this.gainNode;
    this.workletInit = (async () => {
      try {
        this.workletUrl = URL.createObjectURL(new Blob([PLAYOUT_WORKLET_CODE], { type: "text/javascript" }));
        await ctx.audioWorklet.addModule(this.workletUrl);
        const node = new AudioWorkletNode(ctx, "pcm-playout", {
          numberOfInputs: 0,
          numberOfOutputs: 1,
          outputChannelCount: [1],
        });
        node.port.onmessage = (ev: MessageEvent<{ playedMs: number; underruns: number; bufferMs: number }>) => {
          this.playedMs = ev.data.playedMs;
          this.underruns = ev.data.underruns;
          this.bufferMs = ev.data.bufferMs;
        };
        node.connect(gain);
        this.workletNode = node;
        this.workletReady = true;
        playoutBadge.textContent = "Opus · 48 kHz · Worklet";
      } catch {
        this.useFallback = true;
        playoutBadge.textContent = "Opus · 48 kHz · Fallback";
      } finally {
        if (this.workletUrl) {
          URL.revokeObjectURL(this.workletUrl);
          this.workletUrl = undefined;
        }
        this.workletInit = undefined;
      }
    })();
  }

  private initDecoder(): void {
    if (!hasWebCodecs) return;
    try {
      this.decoder = new AudioDecoder({
        output: (data) => this.handleDecodedAudio(data),
        error: (err) => this.recoverDecoder(err.message),
      });
      this.decoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 1 });
    } catch (err) {
      logEvent("errors", "decoder", err instanceof Error ? err.message : String(err));
    }
  }

  private recoverDecoder(reason: string): void {
    this.decoderErrors++;
    const now = Date.now();
    if (now - this.lastErrorLogAt > 3_000) {
      this.lastErrorLogAt = now;
      logEvent("errors", "decoder", `Recovered AudioDecoder (${reason})`);
    }
    this.recreateDecoder();
  }

  private recreateDecoder(): void {
    if (this.decoder) {
      try {
        if (this.decoder.state !== "closed") this.decoder.close();
      } catch {
        // ignore close error
      }
      this.decoder = undefined;
    }
    if (this.decoderErrors < 12) {
      this.initDecoder();
    }
  }

  private handleDecodedAudio(data: AudioData): void {
    const frames = data.numberOfFrames;
    const sampleRate = data.sampleRate || 48_000;
    const pcm = new Float32Array(frames);
    try {
      data.copyTo(pcm, { planeIndex: 0, format: "f32-planar" });
    } catch {
      try {
        data.copyTo(pcm, { planeIndex: 0 });
      } catch {
        data.close();
        return;
      }
    }
    data.close();

    let sumSq = 0;
    for (let i = 0; i < pcm.length; i++) {
      const s = pcm[i]!;
      sumSq += s * s;
    }
    const rms = Math.sqrt(sumSq / Math.max(1, frames));
    smoothedRms = smoothedRms * 0.6 + rms * 0.4;
    const pct = Math.min(100, Math.round(smoothedRms * 360));
    rxMeter.style.width = `${pct}%`;
    rxMeter.parentElement?.setAttribute("aria-valuenow", String(pct));

    if (this.workletReady && this.workletNode) {
      this.workletNode.port.postMessage(pcm, [pcm.buffer]);
      return;
    }

    if (!audioCtx || !this.gainNode) return;
    const buf = audioCtx.createBuffer(1, frames, sampleRate);
    buf.copyToChannel(pcm, 0);
    const src = audioCtx.createBufferSource();
    src.buffer = buf;
    src.connect(this.gainNode);
    const now = audioCtx.currentTime;
    if (this.nextPlayTime < now + 0.01 || this.nextPlayTime > now + 0.22) {
      this.nextPlayTime = now + 0.04;
    }
    src.start(this.nextPlayTime);
    this.nextPlayTime += buf.duration;
    this.playedMs += Math.round(buf.duration * 1000);
  }
}

const playout = new OpusPlayoutEngine();

function isCallActive(): boolean {
  return uiState === "attached" || uiState === "handover" || uiState === "reconnecting";
}

function shortSessionId(sid: string): string {
  if (!sid) return "sess-—";
  if (sid.length <= 12) return sid;
  return `${sid.slice(0, 5)}…${sid.slice(-4)}`;
}

function formatClock(): string {
  const d = new Date();
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  const ms = String(d.getMilliseconds()).padStart(3, "0");
  return `${hh}:${mm}:${ss}.${ms}`;
}

function logEvent(category: TimelineCategory, tag: string, detail: string): void {
  const row = document.createElement("div");
  row.className = "tl-row";
  row.dataset.cat = category;
  if (activeFilter !== "all" && activeFilter !== category) {
    row.hidden = true;
  }

  const timeEl = document.createElement("span");
  timeEl.className = "tl-time";
  timeEl.textContent = formatClock();

  const tagEl = document.createElement("span");
  tagEl.className = `tl-tag cat-${category}`;
  tagEl.textContent = tag;

  const detailEl = document.createElement("span");
  detailEl.className = "tl-detail";
  detailEl.textContent = detail;

  row.append(timeEl, tagEl, detailEl);
  timeline.prepend(row);
  while (timeline.children.length > 150) {
    timeline.lastElementChild?.remove();
  }
}

function appendChatBubble(author: string, text: string, kind: "self" | "aria" | "peer"): void {
  const empty = chatFeed.querySelector<HTMLElement>('[data-role="empty"]');
  if (empty) empty.hidden = true;

  const bubble = document.createElement("div");
  bubble.className = `chat-bubble ${kind}`;

  const meta = document.createElement("div");
  meta.className = "chat-bubble-meta";

  const authorEl = document.createElement("span");
  authorEl.className = "chat-bubble-author";
  authorEl.textContent = author;

  const timeEl = document.createElement("span");
  timeEl.className = "mono";
  timeEl.textContent = formatClock().slice(0, 8);

  const bodyEl = document.createElement("div");
  bodyEl.className = "chat-bubble-text";
  bodyEl.textContent = text;

  meta.append(authorEl, timeEl);
  bubble.append(meta, bodyEl);
  chatFeed.appendChild(bubble);

  while (chatFeed.querySelectorAll(".chat-bubble").length > 40) {
    chatFeed.querySelector(".chat-bubble")?.remove();
  }
  chatFeed.scrollTop = chatFeed.scrollHeight;
}

function showReactionEcho(label: string): void {
  reactionEcho.textContent = label;
  reactionEcho.hidden = false;
  reactionEcho.className = "pill aria mono";
}

function syncSpeakerButton(): void {
  playToggle.classList.toggle("active", speakerEnabled);
  playToggle.setAttribute("aria-pressed", String(speakerEnabled));
  const label = playToggle.querySelector<HTMLElement>('[data-role="label"]');
  if (label) label.textContent = speakerEnabled ? "Speaker On" : "Speaker Off";
  rxMeter.classList.toggle("muted", !speakerEnabled);
}

function syncAudioControls(): void {
  const active = isCallActive();
  const granted = peer?.grants?.canPublishAudio === true;
  const muted = peer?.isMuted === true;

  micBtn.disabled = !active || !hasWebCodecs || (!granted && !micPublished);
  micBtn.textContent = micPublished ? "Unpublish Mic" : "Publish Mic";
  micBtn.classList.toggle("ok-state", micPublished);
  micBtn.title = !hasWebCodecs
    ? "WebCodecs AudioEncoder unavailable"
    : !active
      ? "Join call first"
      : !granted && !micPublished
        ? "Request mic permission first"
        : "";

  muteBtn.disabled = !active || !micPublished;
  muteBtn.textContent = muted ? "Unmute Mic" : "Mute Mic";
  muteBtn.classList.toggle("warn-state", micPublished && muted);

  const hasPendingSelf = Boolean(
    peer?.sessionId && statusData?.pending_permissions.some((p) => p.session_id === peer?.sessionId),
  );
  if (granted) {
    micRequestPending = false;
    reqMicBtn.disabled = true;
    reqMicBtn.textContent = "Mic Granted";
    grantPill.textContent = "Mic Granted";
    grantPill.className = "pill ok";
    permHint.textContent = "canPublishAudio=true — Publish Mic is unlocked.";
  } else if (!active) {
    reqMicBtn.disabled = true;
    reqMicBtn.textContent = "Request Mic Access";
    grantPill.textContent = "Mic Locked";
    grantPill.className = "pill subtle";
    permHint.textContent = "Join call to request or review mic access.";
  } else if (micRequestPending || hasPendingSelf) {
    reqMicBtn.disabled = true;
    reqMicBtn.textContent = "Mic Requested…";
    grantPill.textContent = "Pending Approval";
    grantPill.className = "pill warn";
    permHint.textContent = "Approve the pending request below to grant mic access.";
  } else {
    reqMicBtn.disabled = false;
    reqMicBtn.textContent = "Request Mic Access";
    grantPill.textContent = "Mic Locked";
    grantPill.className = "pill subtle";
    permHint.textContent = "Request mic access, then approve it to unlock Publish Mic.";
  }

  if (!hasWebCodecs) {
    codecHint.textContent =
      "WebCodecs AudioDecoder/AudioEncoder unavailable in this browser (signaling, telemetry, and events still work).";
  } else if (!active) {
    codecHint.textContent = "WebCodecs Opus ready — click Join Call to unlock audio and hear Aria immediately.";
  } else if (!granted && !micPublished) {
    codecHint.textContent = "Request mic permission first to unlock Publish Mic.";
  } else if (micPublished && muted) {
    codecHint.textContent = "Microphone track published (currently muted).";
  } else if (micPublished) {
    codecHint.textContent = "Publishing live Opus 48 kHz microphone audio.";
  } else {
    codecHint.textContent = "Mic permission granted — click Publish Mic to transmit live Opus audio.";
  }
}

function syncCallControls(): void {
  const active = isCallActive();
  const canJoin = uiState === "idle" || uiState === "closed";

  statePill.textContent = uiState;
  stateDot.className = `dot ${uiState}`;
  joinBtn.disabled = !canJoin;
  leaveBtn.disabled = canJoin;
  nameInput.disabled = !canJoin;
  urlOverride.disabled = !canJoin;
  netSwitchBtn.disabled = uiState !== "attached";

  chatInput.disabled = !active;
  chatBtn.disabled = !active;
  largeEvBtn.disabled = !active;
  document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((b) => {
    b.disabled = !active;
  });

  syncQualityControls();
  syncAudioControls();
  if (statusData) {
    reconcileNodes(statusData);
    reconcileParticipants(statusData);
    reconcilePendingPerms(statusData);
  }
}

function syncQualityControls(): void {
  const active = isCallActive();
  const current = statusData?.quality_override ?? "";
  qualityState.textContent = QUALITY_DISPLAY[current] ?? current;
  document.querySelectorAll<HTMLButtonElement>(".q-btn").forEach((btn) => {
    const level = btn.dataset.level ?? "";
    const isActive = level === current;
    btn.classList.toggle("active", isActive);
    btn.setAttribute("aria-pressed", String(isActive));
    btn.disabled = !active;
    btn.title = active
      ? `Set cluster quality override to ${QUALITY_DISPLAY[level] ?? level}`
      : "Join call to change cluster quality override";
  });
}

function setUIState(next: string): void {
  uiState = next;
  syncCallControls();
}

function bridgeUrl(target: string): string {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  return `${proto}//${location.host}/ws?target=${encodeURIComponent(target)}`;
}

async function postApi(path: string, body: Record<string, unknown>, label: string): Promise<boolean> {
  try {
    const resp = await fetch(`/api${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const data = (await resp.json()) as { error?: string };
    if (!resp.ok) {
      logEvent("errors", "control", `${label}: ${data.error ?? resp.status}`);
      return false;
    }
    logEvent("events", "control", label);
    await refreshStatus();
    return true;
  } catch (err) {
    logEvent("errors", "control", `${label}: ${err instanceof Error ? err.message : String(err)}`);
    return false;
  }
}

function onInboundAudio(frame: InboundAudioFrame): void {
  rxPackets++;
  lastRxAt = Date.now();
  rxStats.textContent = `Opus · 48 kHz · ${rxPackets} pkt`;
  peer?.recordRxStats({
    trackId: frame.route.trackId || 1,
    sourceEpoch: 1,
    playedMs: playout.playedMs || rxPackets * 20,
    concealedMs: 0,
    underruns: playout.underruns,
    bufferMs: playout.bufferMs,
    packetsLost: 0,
    packetsRecovered: 0,
  });
  playout.decodeFrame(frame);
}

function resolveCurrentNodeId(st: StatusResp): string {
  if (!peer?.sessionId) return "";
  const selfSess = st.sessions.find((s) => s.session_id === peer?.sessionId);
  if (selfSess?.node) return selfSess.node;
  const activeUrl = peer.client.url;
  const matched = st.nodes.find((n) => activeUrl.includes(n.addr) || activeUrl.includes(encodeURIComponent(n.wss_url)));
  return matched?.id ?? currentNodeId;
}

function createNodeCard(nodeId: string): HTMLElement {
  const card = document.createElement("div");
  card.className = "node-card";
  card.dataset.nodeId = nodeId;

  const top = document.createElement("div");
  top.className = "node-top";

  const titleWrap = document.createElement("div");
  titleWrap.className = "node-title-wrap";

  const idEl = document.createElement("span");
  idEl.dataset.role = "node-id";
  idEl.textContent = nodeId;

  const activePill = document.createElement("span");
  activePill.className = "pill ok";
  activePill.dataset.role = "node-active";
  activePill.textContent = "Active";
  activePill.hidden = true;

  titleWrap.append(idEl, activePill);

  const countPill = document.createElement("span");
  countPill.className = "pill subtle tabular";
  countPill.dataset.role = "node-count";

  top.append(titleWrap, countPill);

  const addrEl = document.createElement("div");
  addrEl.className = "mono meta";
  addrEl.dataset.role = "node-addr";

  const btn = document.createElement("button");
  btn.type = "button";
  btn.dataset.role = "migrate-btn";
  btn.dataset.target = nodeId;
  btn.addEventListener("click", () => {
    if (!peer?.sessionId || !isCallActive()) return;
    const target = btn.dataset.target ?? nodeId;
    void postApi(
      "/migrate",
      { session_id: peer.sessionId, target, transport: "wss" },
      `migrate → ${target} (wss)`,
    );
  });

  card.append(top, addrEl, btn);
  return card;
}

function reconcileNodes(st: StatusResp): void {
  currentNodeId = resolveCurrentNodeId(st);
  const seen = new Set<string>();
  const attached = isCallActive() && Boolean(peer?.sessionId);

  for (const n of st.nodes) {
    seen.add(n.id);
    let card = nodeCards.get(n.id);
    if (!card) {
      card = createNodeCard(n.id);
      nodeCards.set(n.id, card);
      nodesList.appendChild(card);
    }

    const isCurrent = attached && currentNodeId === n.id;
    card.classList.toggle("active", isCurrent);

    const activePill = card.querySelector<HTMLElement>('[data-role="node-active"]')!;
    activePill.hidden = !isCurrent;

    const countPill = card.querySelector<HTMLElement>('[data-role="node-count"]')!;
    countPill.textContent = `${n.session_count} ${n.session_count === 1 ? "session" : "sessions"}`;

    const addrEl = card.querySelector<HTMLElement>('[data-role="node-addr"]')!;
    addrEl.textContent = n.addr;

    const btn = card.querySelector<HTMLButtonElement>('[data-role="migrate-btn"]')!;
    if (!attached) {
      btn.disabled = true;
      btn.textContent = `Migrate → ${n.id}`;
      btn.title = "Join call to migrate sessions";
    } else if (isCurrent) {
      btn.disabled = true;
      btn.textContent = "Current Node";
      btn.title = `Connected to ${n.id}`;
    } else {
      btn.disabled = false;
      btn.textContent = `Migrate → ${n.id}`;
      btn.title = `Live handover to ${n.id} over WSS`;
    }
  }

  for (const [id, el] of nodeCards) {
    if (!seen.has(id)) {
      el.remove();
      nodeCards.delete(id);
    }
  }
}

function createParticipantCard(sessionId: string): HTMLElement {
  const card = document.createElement("div");
  card.className = "participant";
  card.dataset.sessionId = sessionId;

  const main = document.createElement("div");
  main.className = "participant-main";

  const avatar = document.createElement("div");
  avatar.className = "avatar";
  avatar.dataset.role = "avatar";

  const info = document.createElement("div");
  info.className = "participant-info";

  const header = document.createElement("div");
  header.className = "participant-header";

  const nameEl = document.createElement("strong");
  nameEl.className = "participant-name";
  nameEl.dataset.role = "name";

  const youBadge = document.createElement("span");
  youBadge.className = "pill accent";
  youBadge.dataset.role = "you-badge";
  youBadge.textContent = "You";
  youBadge.hidden = true;

  const sidChip = document.createElement("span");
  sidChip.className = "pill subtle mono";
  sidChip.dataset.role = "sid";

  const qstEl = document.createElement("span");
  qstEl.className = "mono meta tabular";
  qstEl.dataset.role = "qst1";

  header.append(nameEl, youBadge, sidChip, qstEl);

  const metaRow = document.createElement("div");
  metaRow.className = "participant-meta-row";

  const lvlWrap = document.createElement("div");
  lvlWrap.className = "lvl-meter";
  const lvlTrack = document.createElement("div");
  lvlTrack.className = "lvl-track";
  const lvlFill = document.createElement("div");
  lvlFill.className = "lvl-fill";
  lvlFill.dataset.role = "lvl-fill";
  lvlTrack.appendChild(lvlFill);
  const lvlNum = document.createElement("span");
  lvlNum.className = "mono tabular";
  lvlNum.dataset.role = "lvl-num";
  lvlWrap.append(lvlTrack, lvlNum);

  const qWrap = document.createElement("div");
  qWrap.className = "q-bars-wrap";
  const qBars = document.createElement("span");
  qBars.className = "q-bars";
  qBars.dataset.role = "q-bars";
  for (let i = 0; i < 4; i++) qBars.appendChild(document.createElement("span"));
  const qLabel = document.createElement("span");
  qLabel.dataset.role = "q-label";
  qWrap.append(qBars, qLabel);

  const badges = document.createElement("div");
  badges.className = "badges";
  const makePill = (role: string, cls = "pill subtle"): HTMLSpanElement => {
    const sp = document.createElement("span");
    sp.className = cls;
    sp.dataset.role = role;
    return sp;
  };
  const nodePill = makePill("node", "pill");
  const transportPill = makePill("transport", "pill subtle mono");
  const genPill = makePill("gen", "pill subtle mono");
  const micPill = makePill("badge-mic", "pill ok");
  micPill.textContent = "mic";
  micPill.hidden = true;
  const mutedPill = makePill("badge-muted", "pill warn");
  mutedPill.textContent = "muted";
  mutedPill.hidden = true;
  const pinnedPill = makePill("badge-pinned", "pill accent");
  pinnedPill.textContent = "pinned";
  pinnedPill.hidden = true;
  const backstagePill = makePill("badge-backstage", "pill aria");
  backstagePill.textContent = "backstage";
  backstagePill.hidden = true;

  badges.append(nodePill, transportPill, genPill, micPill, mutedPill, pinnedPill, backstagePill);
  metaRow.append(lvlWrap, qWrap, badges);
  info.append(header, metaRow);
  main.append(avatar, info);

  const actions = document.createElement("div");
  actions.className = "participant-actions";

  const makeActBtn = (role: string, cls = ""): HTMLButtonElement => {
    const b = document.createElement("button");
    b.type = "button";
    b.dataset.role = role;
    if (cls) b.className = cls;
    b.addEventListener("click", () => {
      if (!isCallActive()) return;
      const action = b.dataset.action ?? "";
      const targetName = card.dataset.name ?? sessionId;
      if (!action) return;
      void postApi("/moderate", { session_id: sessionId, action }, `${action} ${targetName}`);
    });
    return b;
  };

  actions.append(
    makeActBtn("act-mute", "small-btn"),
    makeActBtn("act-pin", "small-btn"),
    makeActBtn("act-backstage", "small-btn"),
    makeActBtn("act-kick", "small-btn danger"),
  );

  card.append(main, actions);
  return card;
}

function updateParticipantTelemetryCard(card: HTMLElement, isSpeaking: boolean, level: number, connQuality: number): void {
  card.classList.toggle("speaking", isSpeaking);

  const clamped = Math.max(0, Math.min(31, level));
  const pct = Math.round((clamped / 31) * 100);
  const lvlFill = card.querySelector<HTMLElement>('[data-role="lvl-fill"]')!;
  lvlFill.style.width = `${pct}%`;

  const lvlNum = card.querySelector<HTMLElement>('[data-role="lvl-num"]')!;
  lvlNum.textContent = `${clamped}/31`;

  const qIdx = Math.max(0, Math.min(3, connQuality));
  const qBars = card.querySelector<HTMLElement>('[data-role="q-bars"]')!;
  qBars.dataset.q = String(qIdx);

  const qLabel = card.querySelector<HTMLElement>('[data-role="q-label"]')!;
  qLabel.textContent = QUALITY_LABELS[qIdx] ?? "?";
}

function reconcileParticipants(st: StatusResp): void {
  const empty = participantsList.querySelector<HTMLElement>('[data-role="empty"]');
  if (empty) empty.hidden = st.sessions.length > 0;
  participantCount.textContent = `${st.sessions.length} online`;
  callCidMeta.textContent = st.call_cid || "—";

  const attached = isCallActive();
  const seen = new Set<string>();

  for (const s of st.sessions) {
    seen.add(s.session_id);
    let card = participantCards.get(s.session_id);
    if (!card) {
      card = createParticipantCard(s.session_id);
      participantCards.set(s.session_id, card);
      participantsList.appendChild(card);
    }

    card.dataset.pid = String(s.participant_id);
    card.dataset.name = s.name;

    const isSelf = Boolean(peer?.sessionId && s.session_id === peer.sessionId);
    const isAria = s.user_id === "aria";

    const avatar = card.querySelector<HTMLElement>('[data-role="avatar"]')!;
    avatar.textContent = (s.name.trim()[0] ?? "?").toUpperCase();
    avatar.className = `avatar${isSelf ? " self" : isAria ? " aria" : ""}`;

    const nameEl = card.querySelector<HTMLElement>('[data-role="name"]')!;
    nameEl.textContent = s.name;

    const youBadge = card.querySelector<HTMLElement>('[data-role="you-badge"]')!;
    youBadge.hidden = !isSelf;

    const sidChip = card.querySelector<HTMLElement>('[data-role="sid"]')!;
    sidChip.textContent = shortSessionId(s.session_id);
    sidChip.title = `Session ID: ${s.session_id} · Participant #${s.participant_id}`;

    const qstEl = card.querySelector<HTMLElement>('[data-role="qst1"]')!;
    qstEl.textContent = s.last_qst1
      ? `QST1 #${s.last_qst1.seq} · ${s.last_qst1.rtt_ms}ms · glitch ${s.last_qst1.max_glitch_ms}ms`
      : "QST1 —";

    const live = telemetryByPid.get(s.participant_id);
    updateParticipantTelemetryCard(
      card,
      live?.is_speaking ?? s.is_speaking,
      live?.audio_level ?? s.audio_level,
      live?.conn_quality ?? s.conn_quality,
    );

    card.querySelector<HTMLElement>('[data-role="node"]')!.textContent = s.node;
    card.querySelector<HTMLElement>('[data-role="transport"]')!.textContent = s.transport.toUpperCase();
    card.querySelector<HTMLElement>('[data-role="gen"]')!.textContent = `g${s.generation}`;
    card.querySelector<HTMLElement>('[data-role="badge-mic"]')!.hidden = !s.can_publish_audio;
    card.querySelector<HTMLElement>('[data-role="badge-muted"]')!.hidden = !s.muted;
    card.querySelector<HTMLElement>('[data-role="badge-pinned"]')!.hidden = !s.pinned;
    card.querySelector<HTMLElement>('[data-role="badge-backstage"]')!.hidden = !s.backstage;

    const muteActionBtn = card.querySelector<HTMLButtonElement>('[data-role="act-mute"]')!;
    muteActionBtn.textContent = s.muted ? "Unmute" : "Mute";
    muteActionBtn.dataset.action = s.muted ? "unmute" : "mute";
    muteActionBtn.disabled = !attached;
    muteActionBtn.title = attached ? "" : "Join call to moderate participants";

    const pinActionBtn = card.querySelector<HTMLButtonElement>('[data-role="act-pin"]')!;
    pinActionBtn.textContent = s.pinned ? "Unpin" : "Pin";
    pinActionBtn.dataset.action = s.pinned ? "unpin" : "pin";
    pinActionBtn.disabled = !attached;

    const stageActionBtn = card.querySelector<HTMLButtonElement>('[data-role="act-backstage"]')!;
    stageActionBtn.textContent = s.backstage ? "Stage" : "Backstage";
    stageActionBtn.dataset.action = s.backstage ? "backstage_off" : "backstage_on";
    stageActionBtn.disabled = !attached;

    const kickActionBtn = card.querySelector<HTMLButtonElement>('[data-role="act-kick"]')!;
    kickActionBtn.textContent = "Kick";
    kickActionBtn.dataset.action = "kick";
    kickActionBtn.hidden = isSelf;
    kickActionBtn.disabled = !attached;
  }

  for (const [sid, el] of participantCards) {
    if (!seen.has(sid)) {
      el.remove();
      participantCards.delete(sid);
    }
  }
}

function updateTelemetryInPlace(): void {
  if (!statusData) return;
  for (const s of statusData.sessions) {
    const card = participantCards.get(s.session_id);
    if (!card) continue;
    const live = telemetryByPid.get(s.participant_id);
    if (!live) continue;
    updateParticipantTelemetryCard(card, live.is_speaking, live.audio_level, live.conn_quality);
  }
}

function createPermCard(sessionId: string): HTMLElement {
  const row = document.createElement("div");
  row.className = "perm-item";
  row.dataset.sessionId = sessionId;

  const info = document.createElement("div");
  info.className = "perm-info";

  const title = document.createElement("div");
  title.className = "row";

  const nameEl = document.createElement("strong");
  nameEl.dataset.role = "perm-name";

  const sidEl = document.createElement("span");
  sidEl.className = "pill subtle mono";
  sidEl.dataset.role = "perm-sid";

  title.append(nameEl, sidEl);

  const reasonEl = document.createElement("span");
  reasonEl.className = "meta";
  reasonEl.dataset.role = "perm-reason";

  info.append(title, reasonEl);

  const actions = document.createElement("div");
  actions.className = "row";

  for (const action of ["approve", "deny"] as const) {
    const b = document.createElement("button");
    b.type = "button";
    b.className = action === "approve" ? "small-btn ok-state" : "small-btn danger";
    b.dataset.role = `perm-${action}`;
    b.textContent = action === "approve" ? "Approve" : "Deny";
    b.addEventListener("click", () => {
      if (!isCallActive()) return;
      const who = row.dataset.name ?? sessionId;
      void postApi("/permission", { session_id: sessionId, action }, `${action} ${who}`);
    });
    actions.appendChild(b);
  }

  row.append(info, actions);
  return row;
}

function reconcilePendingPerms(st: StatusResp): void {
  const empty = pendingPerms.querySelector<HTMLElement>('[data-role="empty"]');
  if (empty) empty.hidden = st.pending_permissions.length > 0;

  const attached = isCallActive();
  const seen = new Set<string>();

  for (const p of st.pending_permissions) {
    seen.add(p.session_id);
    let row = permCards.get(p.session_id);
    if (!row) {
      row = createPermCard(p.session_id);
      permCards.set(p.session_id, row);
      pendingPerms.appendChild(row);
    }

    row.dataset.name = p.name;
    row.querySelector<HTMLElement>('[data-role="perm-name"]')!.textContent = p.name;
    row.querySelector<HTMLElement>('[data-role="perm-sid"]')!.textContent = shortSessionId(p.session_id);
    row.querySelector<HTMLElement>('[data-role="perm-reason"]')!.textContent = p.reason;
    row.querySelector<HTMLButtonElement>('[data-role="perm-approve"]')!.disabled = !attached;
    row.querySelector<HTMLButtonElement>('[data-role="perm-deny"]')!.disabled = !attached;
  }

  for (const [sid, el] of permCards) {
    if (!seen.has(sid)) {
      el.remove();
      permCards.delete(sid);
    }
  }
}

function renderStatus(st: StatusResp): void {
  statusData = st;
  reconcileNodes(st);
  reconcileParticipants(st);
  reconcilePendingPerms(st);
  syncQualityControls();
  syncAudioControls();
  if (isCallActive() && peer?.sessionId && currentNodeId) {
    const selfSess = st.sessions.find((s) => s.session_id === peer?.sessionId);
    if (selfSess) {
      connMeta.textContent = `${selfSess.transport.toUpperCase()} · ${selfSess.node} · gen ${selfSess.generation} · ${shortSessionId(selfSess.session_id)}`;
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

async function stopMic(): Promise<void> {
  micSource?.disconnect();
  micSource = undefined;
  micNode?.disconnect();
  micNode = undefined;
  if (micEncoder) {
    try {
      if (micEncoder.state !== "closed") micEncoder.close();
    } catch {
      // ignore
    }
    micEncoder = undefined;
  }
  micStream?.getTracks().forEach((t) => t.stop());
  micStream = undefined;
  micPublished = false;
  syncAudioControls();
}

function handleCustomEvent(ev: Extract<CallEvent, { type: "custom_event" }>): void {
  const { name, data } = ev.event;
  if (name === "call.telemetry") {
    try {
      const tele = JSON.parse(dec.decode(data)) as {
        participants: Array<{ participant_id: number; conn_quality: number; is_speaking: boolean; audio_level: number }>;
      };
      for (const p of tele.participants) {
        telemetryByPid.set(p.participant_id, p);
      }
      updateTelemetryInPlace();
    } catch {
      // ignore malformed telemetry
    }
    return;
  }

  if (name === "aria.reply") {
    try {
      const msg = JSON.parse(dec.decode(data)) as { text?: string; from?: string };
      const text = msg.text ?? dec.decode(data);
      appendChatBubble("Aria", text, "aria");
      logEvent("events", "aria.reply", text);
      return;
    } catch {
      // fall through
    }
  }

  if (name === "chat.message") {
    try {
      const msg = JSON.parse(dec.decode(data)) as { text?: string; from?: string };
      const author = msg.from || "Peer";
      const text = msg.text ?? dec.decode(data);
      appendChatBubble(author, text, "peer");
      logEvent("events", "chat.message", `${author}: ${text}`);
      return;
    } catch {
      // fall through
    }
  }

  if (name === "aria.reaction") {
    try {
      const msg = JSON.parse(dec.decode(data)) as { emoji?: string };
      const emoji = msg.emoji || "✨";
      showReactionEcho(`Aria echoed ${emoji}`);
      logEvent("events", "aria.reaction*", emoji);
      return;
    } catch {
      // fall through
    }
  }

  if (name === "reaction.burst") {
    try {
      const msg = JSON.parse(dec.decode(data)) as { emoji?: string };
      const emoji = msg.emoji || "✨";
      showReactionEcho(`Peer burst ${emoji}`);
      logEvent("events", "reaction.burst*", emoji);
      return;
    } catch {
      // fall through
    }
  }

  if (name === "permission.requested" || name === "permission.granted" || name === "permission.denied") {
    if (name === "permission.denied") micRequestPending = false;
    logEvent("state", name, dec.decode(data).slice(0, 140));
    void refreshStatus();
    return;
  }

  if (data.length > 4 * 1024) {
    largeEvStatus.textContent = `0x30 rx · ${(data.length / 1024).toFixed(0)} KiB`;
    largeEvStatus.className = "pill ok mono";
    largeEvStatus.hidden = false;
    logEvent("events", `${name} [0x30]`, `Received ${data.length} bytes fragmented payload`);
    return;
  }

  const preview = data.length > 160 ? `${data.length} bytes` : dec.decode(data);
  logEvent("events", ev.reliable ? name : `${name}*`, preview);
}

async function joinCall(): Promise<void> {
  // Unlock WebAudio + initialize AudioDecoder synchronously inside the click gesture!
  playout.ensureContextUnlocked();
  playout.setSpeakerEnabled(speakerEnabled);
  syncSpeakerButton();

  rxPackets = 0;
  smoothedRms = 0;
  rxStats.textContent = "Opus · 48 kHz · 0 pkt";
  rxMeter.style.width = "0%";
  telemetryByPid.clear();
  playout.reset();
  micRequestPending = false;
  setUIState("connecting");
  connMeta.textContent = "Connecting…";

  await refreshStatus();
  const direct = urlOverride.value.trim();
  const useBridge = direct === "";
  const entry = useBridge ? bridgeUrl(statusData?.nodes[0]?.wss_url ?? "") : direct;
  if (!entry || entry.endsWith("target=")) {
    setUIState("idle");
    connMeta.textContent = "Not connected · No SFU node found";
    logEvent("errors", "join", "No SFU node found in /api/status");
    return;
  }

  const baseWs = new WebSocketConnector();
  const connector = {
    connect(target: string, signal: AbortSignal) {
      const rewritten =
        useBridge && !target.startsWith("ws://") && !target.includes("/ws?target=")
          ? bridgeUrl(target)
          : target;
      return baseWs.connect(rewritten, signal);
    },
  };

  const displayName = nameInput.value.trim() || `Web Guest #${tabTag}`;
  const currentPeer = new PiccoloPeer({
    url: entry,
    callCid: statusData?.call_cid ?? "default:piccolo-showcase",
    connector,
    tokens: () => JSON.stringify({ user_id: `web-${tabTag}`, name: displayName }),
    statsIntervalMs: 2_000,
  });
  peer = currentPeer;

  currentPeer.onAudioFrame(onInboundAudio);
  currentPeer.on("state_changed", (ev) => {
    if (peer !== currentPeer) return;
    setUIState(ev.to);
    logEvent("lifecycle", "state", `${ev.from} → ${ev.to}`);
  });
  currentPeer.on("attached", (ev) => {
    if (peer !== currentPeer) return;
    connMeta.textContent = `${ev.info.transport.toUpperCase()} · gen ${ev.info.generation} · epoch ${ev.info.epoch} · ${shortSessionId(ev.info.sessionId)}`;
    logEvent("lifecycle", "attached", `${ev.info.sessionId} via ${ev.info.transport} (gen=${ev.info.generation})`);
    syncAudioControls();
    void refreshStatus();
  });
  currentPeer.on("state_updated", (ev) => {
    if (peer !== currentPeer) return;
    const parts: string[] = [`v${ev.delta.version}`, `${ev.snapshot.total} online`];
    if (ev.delta.upserted.length > 0) parts.push(`+${ev.delta.upserted.length} upserted`);
    if (ev.delta.removed.length > 0) parts.push(`-${ev.delta.removed.length} removed`);
    if (ev.delta.pinsChanged) parts.push(`pins=[${ev.delta.pins.join(",")}]`);
    logEvent("state", "call_state", parts.join(" · "));
    void refreshStatus();
  });
  currentPeer.onGrantsChanged((g) => {
    if (peer !== currentPeer) return;
    logEvent("state", "grants", `canPublishAudio=${g.canPublishAudio}`);
    syncAudioControls();
  });
  currentPeer.onRemoteMute((rm) => {
    if (peer !== currentPeer) return;
    logEvent("state", "remote_mute", `track=${rm.trackId} reason=${rm.reason}`);
    syncAudioControls();
  });
  currentPeer.on("session_update", (ev) => {
    if (peer !== currentPeer) return;
    if (ev.update.publishOptions?.some((o) => o.trackType === TrackType.Audio || o.trackId === 1)) {
      logEvent("state", "session_update", `audio paused=${currentPeer.isMuted}`);
    }
    syncAudioControls();
  });
  currentPeer.on("custom_event", (ev) => {
    if (peer !== currentPeer) return;
    handleCustomEvent(ev);
  });
  currentPeer.on("error", (ev) => {
    if (peer !== currentPeer) return;
    logEvent("errors", "peer", ev.error.message);
  });
  currentPeer.on("closed", (ev) => {
    if (peer !== currentPeer) return;
    void stopMic();
    watcher?.stop();
    watcher = undefined;
    playout.reset();
    smoothedRms = 0;
    rxMeter.style.width = "0%";
    rxMeter.parentElement?.setAttribute("aria-valuenow", "0");
    peer = undefined;
    currentNodeId = "";
    micRequestPending = false;
    connMeta.textContent = `Closed (code=${ev.code})`;
    setUIState("closed");
    logEvent("lifecycle", "closed", `code=${ev.code}`);
    void refreshStatus();
  });

  watcher = new BrowserNetworkWatcher(currentPeer.client);
  watcher.start();

  try {
    await currentPeer.join();
  } catch (err) {
    if (peer === currentPeer) {
      watcher?.stop();
      watcher = undefined;
      peer = undefined;
      setUIState("idle");
      connMeta.textContent = "Connection failed";
    }
    logEvent("errors", "join", err instanceof Error ? err.message : String(err));
  }
}

let unloadCleaned = false;
function cleanupOnUnload(): void {
  if (unloadCleaned) return;
  unloadCleaned = true;
  watcher?.stop();
  watcher = undefined;
  if (micStream) {
    micStream.getTracks().forEach((t) => t.stop());
    micStream = undefined;
  }
  if (peer) {
    const activePeer = peer;
    peer = undefined;
    // Synchronously enqueues ClientClose(Leave) on the WebSocket, then closes cleanly.
    void activePeer.leave().catch(() => {});
    activePeer.close();
  }
}

window.addEventListener("pagehide", cleanupOnUnload);
window.addEventListener("beforeunload", cleanupOnUnload);

playToggle.addEventListener("click", () => {
  speakerEnabled = !speakerEnabled;
  playout.ensureContextUnlocked();
  playout.setSpeakerEnabled(speakerEnabled);
  syncSpeakerButton();
  logEvent("lifecycle", "speaker", speakerEnabled ? "Speaker enabled" : "Speaker muted");
});

joinBtn.addEventListener("click", () => {
  unloadCleaned = false;
  void joinCall();
});

leaveBtn.addEventListener("click", () => {
  void stopMic();
  watcher?.stop();
  watcher = undefined;
  playout.reset();
  smoothedRms = 0;
  rxMeter.style.width = "0%";
  rxMeter.parentElement?.setAttribute("aria-valuenow", "0");
  const activePeer = peer;
  peer = undefined;
  currentNodeId = "";
  micRequestPending = false;
  connMeta.textContent = "Disconnected";
  setUIState("idle");
  logEvent("lifecycle", "leave", "Left call");
  if (activePeer) {
    void activePeer.leave().finally(() => void refreshStatus());
  } else {
    void refreshStatus();
  }
});

netSwitchBtn.addEventListener("click", () => {
  if (!peer || uiState !== "attached") return;
  netSwitchBtn.disabled = true;
  netSwitchBtn.textContent = "Switching…";
  logEvent("lifecycle", "network", "Triggering make-before-break handover (networkChanged)");
  void peer
    .networkChanged()
    .catch((err) => logEvent("errors", "network", err instanceof Error ? err.message : String(err)))
    .finally(() => {
      netSwitchBtn.textContent = "Network Switch";
      netSwitchBtn.disabled = uiState !== "attached";
      void refreshStatus();
    });
});

micBtn.addEventListener("click", () => {
  void (async () => {
    if (!peer || !hasWebCodecs || !isCallActive()) return;
    if (micPublished) {
      await stopMic();
      await peer.unpublishAudio();
      logEvent("lifecycle", "mic", "Unpublished microphone audio track");
      void refreshStatus();
      return;
    }
    if (peer.grants?.canPublishAudio !== true) {
      syncAudioControls();
      return;
    }
    const ctx = playout.ensureContextUnlocked();
    if (!ctx) return;

    micStream = await navigator.mediaDevices.getUserMedia({
      audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true },
    });
    await peer.publishAudio({ dtx: true });

    micEncoder = new AudioEncoder({
      output: (chunk) => {
        const buf = new Uint8Array(chunk.byteLength);
        chunk.copyTo(buf);
        peer?.sendAudioFrame(buf, 960);
      },
      error: (err) => logEvent("errors", "encoder", err.message),
    });
    micEncoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 1, bitrate: 32_000 });

    const src = ctx.createMediaStreamSource(micStream);
    micSource = src;
    let tsUs = 0;
    const encodeSamples = (samples: Float32Array, sampleRate: number): void => {
      if (!micEncoder || micEncoder.state !== "configured" || peer?.isMuted) return;
      micEncoder.encode(
        new AudioData({
          format: "f32",
          sampleRate,
          numberOfFrames: samples.length,
          numberOfChannels: 1,
          timestamp: tsUs,
          data: samples,
        }),
      );
      tsUs += Math.round((samples.length / sampleRate) * 1_000_000);
    };

    if (ctx.audioWorklet) {
      if (micWorkletCtx !== ctx) {
        const procCode = `class PcmTap extends AudioWorkletProcessor { process(inputs) { const ch = inputs[0]?.[0]; if (ch) this.port.postMessage(ch.slice()); return true; } } registerProcessor("pcm-tap", PcmTap);`;
        const url = URL.createObjectURL(new Blob([procCode], { type: "text/javascript" }));
        try {
          await ctx.audioWorklet.addModule(url);
          micWorkletCtx = ctx;
        } finally {
          URL.revokeObjectURL(url);
        }
      }
      const worklet = new AudioWorkletNode(ctx, "pcm-tap");
      worklet.port.onmessage = (ev: MessageEvent<Float32Array>) => encodeSamples(ev.data, ctx.sampleRate);
      src.connect(worklet);
      micNode = worklet;
    } else {
      const script = ctx.createScriptProcessor(1024, 1, 1);
      script.onaudioprocess = (ev) => encodeSamples(ev.inputBuffer.getChannelData(0), ev.inputBuffer.sampleRate);
      src.connect(script);
      script.connect(ctx.destination);
      micNode = script;
    }

    micPublished = true;
    syncAudioControls();
    logEvent("lifecycle", "mic", "Published live Opus 48 kHz microphone track");
    void refreshStatus();
  })().catch((err) => {
    void stopMic();
    logEvent("errors", "mic", err instanceof Error ? err.message : String(err));
  });
});

muteBtn.addEventListener("click", () => {
  if (!peer || !micPublished) return;
  const next = !peer.isMuted;
  void peer
    .setMuted(next)
    .then(() => {
      syncAudioControls();
      logEvent("state", "mic", next ? "Muted local mic" : "Unmuted local mic");
      void refreshStatus();
    })
    .catch((err) => logEvent("errors", "mute", err instanceof Error ? err.message : String(err)));
});

reqMicBtn.addEventListener("click", () => {
  if (!peer || !isCallActive()) return;
  micRequestPending = true;
  syncAudioControls();
  void peer
    .sendEvent("permission.request", enc.encode(JSON.stringify({ reason: "Requesting mic access from Web Studio" })))
    .then(() => {
      logEvent("events", "permission.request", "Requested mic publish grant");
      void refreshStatus();
    })
    .catch((err) => {
      micRequestPending = false;
      syncAudioControls();
      logEvent("errors", "permission", err instanceof Error ? err.message : String(err));
    });
});

chatForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const text = chatInput.value.trim();
  if (!text || !peer || !isCallActive()) return;
  chatInput.value = "";
  const from = nameInput.value.trim() || `Web Guest #${tabTag}`;
  appendChatBubble(`${from} (You)`, text, "self");
  void peer
    .sendEvent("chat.message", enc.encode(JSON.stringify({ text, from })))
    .then(() => logEvent("events", "chat.message", `Sent: ${text}`))
    .catch((err) => logEvent("errors", "chat", err instanceof Error ? err.message : String(err)));
});

document.querySelectorAll<HTMLButtonElement>(".react-btn").forEach((btn) => {
  btn.addEventListener("click", () => {
    if (!peer || !isCallActive()) return;
    const emoji = btn.dataset.emoji ?? "🔥";
    const ok = peer.sendUnreliableEvent("reaction.burst", enc.encode(JSON.stringify({ emoji })));
    logEvent("events", "reaction.burst*", ok ? `Sent ${emoji}` : `Dropped ${emoji}`);
  });
});

largeEvBtn.addEventListener("click", () => {
  if (!peer || !isCallActive()) return;
  const payload = new Uint8Array(48 * 1024);
  for (let i = 0; i < payload.length; i++) payload[i] = (i * 31 + 7) & 0xff;
  const started = performance.now();
  largeEvBtn.disabled = true;
  largeEvStatus.textContent = "0x30 sending…";
  largeEvStatus.className = "pill warn mono";
  largeEvStatus.hidden = false;
  void peer
    .sendEvent("large.from-web", payload)
    .then(() => {
      const elapsed = Math.max(1, Math.round(performance.now() - started));
      largeEvStatus.textContent = `0x30 · 48 KiB sent (${elapsed}ms)`;
      largeEvStatus.className = "pill ok mono";
      logEvent("events", "large.from-web", `Sent 48 KiB via 0x30 fragmentation in ${elapsed}ms`);
    })
    .catch((err) => {
      largeEvStatus.textContent = "0x30 failed";
      largeEvStatus.className = "pill bad mono";
      logEvent("errors", "large.from-web", err instanceof Error ? err.message : String(err));
    })
    .finally(() => {
      largeEvBtn.disabled = !isCallActive();
    });
});

document.querySelectorAll<HTMLButtonElement>(".q-btn").forEach((btn) => {
  btn.addEventListener("click", () => {
    if (!isCallActive()) return;
    const level = btn.dataset.level ?? "";
    const label = QUALITY_DISPLAY[level] ?? level;
    void postApi("/quality", { level }, `quality=${label}`);
  });
});

document.querySelectorAll<HTMLButtonElement>(".filter-pill").forEach((pill) => {
  pill.addEventListener("click", () => {
    const next = (pill.dataset.filter ?? "all") as TimelineFilter;
    activeFilter = next;
    document.querySelectorAll<HTMLButtonElement>(".filter-pill").forEach((p) => {
      p.classList.toggle("active", p === pill);
    });
    timeline.querySelectorAll<HTMLElement>(".tl-row").forEach((row) => {
      row.hidden = activeFilter !== "all" && row.dataset.cat !== activeFilter;
    });
  });
});

clearTimelineBtn.addEventListener("click", () => {
  timeline.replaceChildren();
});

// Smooth downlink RMS decay when audio pauses or peer mutes.
setInterval(() => {
  if (Date.now() - lastRxAt > 260 && smoothedRms > 0.001) {
    smoothedRms *= 0.55;
    const pct = smoothedRms < 0.002 ? 0 : Math.min(100, Math.round(smoothedRms * 360));
    rxMeter.style.width = `${pct}%`;
    rxMeter.parentElement?.setAttribute("aria-valuenow", String(pct));
  }
}, 100);

syncSpeakerButton();
syncCallControls();
void refreshStatus();
setInterval(() => void refreshStatus(), 2_000);
