import assert from "node:assert/strict";
import { test } from "node:test";
import { PiccoloClient } from "../src/client.ts";
import { PiccoloError } from "../src/errors.ts";
import { PiccoloPeer } from "../src/peer.ts";
import { encodeNackCompound, parseRtpPacket, RED_PAYLOAD_TYPE, RTX_PAYLOAD_TYPE } from "../src/rtp.ts";
import {
  ClientState,
  CloseCode,
  CodecId,
  FLOW_EPHEMERAL,
  FLOW_RTP,
  TrackType,
  TransportKind,
  TransportMode,
  type CallEvent,
  type StatsReport,
  type TransportLink,
} from "../src/types.ts";
import { loadCoreWasm, WasmMediaEngine, WasmSignalEngine } from "../src/wasm-core.ts";
import { MEDIA_WASM_BASE64 } from "../src/wasm-media-bytes.ts";
import { decodeBase64, loadMediaWasm } from "../src/wasm-media.ts";
import { encodeEvent } from "./helpers/proto.ts";
import { encodeStatsReport } from "./helpers/qst1.ts";
import { decodeCustomEvent, encodeCustomEventPayload } from "./helpers/wire.ts";

test("WasmSignalEngine preserves FIFO commands/events, onFlow, nextDeadlineMs, and >64 KiB sendEvent", async () => {
  const ex = await loadCoreWasm();
  const eng = new WasmSignalEngine(ex, {
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:fifo",
    transportMode: TransportMode.Auto,
    includeMetadata: true,
    hasTokenProvider: false,
    wantsStateSnapshots: true,
    wantsStateDeltas: true,
    reconnectBackoffMs: 100,
    maxBackoffMs: 1000,
    maxRetries: 2,
    attachTimeoutMs: 5000,
    tokenTimeoutMs: 5000,
    handoverOverlapMs: 200,
    hostSelectsTransport: true,
    codecs: [CodecId.Opus],
  });
  try {
    assert.equal(eng.join(new Uint8Array([9, 9]), 0), 0);
    const dial = eng.pollCommand();
    assert.equal(dial?.kind, "dial");
    assert.equal(dial.url, "https://sfu.example.com/signal/v2");

    eng.onLinkConnectedWithTransport(dial.linkId, TransportKind.Ws, 10);
    assert.equal(eng.activeTransport, TransportKind.Ws);
    assert.equal(eng.pollCommand()?.kind, "send_stream");
    assert.equal(eng.pollEvent()?.kind, "json"); // state_changed -> connecting

    // Verify 8-byte aligned u64 deadline read succeeds while attach timeout is armed.
    const dl = eng.nextDeadlineMs();
    assert.equal(typeof dl, "number");
    assert.ok(dl !== undefined && dl >= 5_000, `expected attach deadline >= 5000, got ${dl}`);

    eng.onLinkMessage(
      dial.linkId,
      encodeEvent({
        type: "attached",
        attached: {
          sessionId: "s-fifo",
          resumeToken: new Uint8Array([1, 2]),
          resumeTtlSeconds: 60,
          selfParticipantId: 7,
          epoch: 1,
          startedAtUnix: 100,
          e2eeEnabled: false,
          sessionUpdate: {
            grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
            publishOptions: [],
            remoteMutes: [],
          },
        },
      }),
      20,
    );
    assert.equal(eng.state, ClientState.Attached);
    const evTypes: string[] = [];
    for (;;) {
      const ev = eng.pollEvent();
      if (!ev) break;
      if (ev.kind === "json") evTypes.push(String(ev.payload.type));
    }
    assert.deepEqual(evTypes, ["state_changed", "attached", "session_update"]);

    // Verify onFlow decodes FLOW_EPHEMERAL CustomEvent without duplicating into pollEvent, and classifies FLOW_RTP.
    const ephemPayload = encodeCustomEventPayload("ping", new Uint8Array([0xca, 0xfe]), false);
    const ephemRes = eng.onFlow(dial.linkId, FLOW_EPHEMERAL, ephemPayload, 25);
    assert.equal(ephemRes.kind, 4);
    assert.equal(ephemRes.event?.name, "ping");
    assert.deepEqual(ephemRes.event?.data, new Uint8Array([0xca, 0xfe]));
    assert.equal(eng.pollEvent(), undefined);
    const rtpDummy = new Uint8Array([0x80, 111, 0, 1, 0, 0, 3, 192, 0, 0, 0, 7, 0xaa]);
    assert.equal(eng.onFlow(dial.linkId, FLOW_RTP, rtpDummy, 25).kind, 1);
    assert.equal(eng.onFlow(dial.linkId + 42, FLOW_RTP, rtpDummy, 25).kind, 0);

    // Even when both wantsStateSnapshots and wantsStateDeltas are true, pollEvent emits incremental state_delta.
    eng.onLinkMessage(
      dial.linkId,
      encodeEvent({
        type: "call_state",
        callState: {
          epoch: 1,
          version: 1,
          isSnapshot: true,
          chunkIndex: 0,
          moreChunks: false,
          truncated: false,
          removedParticipantIds: [],
          participants: [
            { participantId: 1, backstage: false, userId: "u1", sessionId: "s1", tracks: [] },
            { participantId: 2, backstage: false, userId: "u2", sessionId: "s2", tracks: [] },
          ],
        },
      }),
      26,
    );
    const snapEv = eng.pollEvent();
    assert.equal(snapEv?.kind, "json");
    assert.equal(snapEv.payload.type, "state_snapshot");
    eng.onLinkMessage(
      dial.linkId,
      encodeEvent({
        type: "call_state",
        callState: {
          epoch: 1,
          version: 2,
          isSnapshot: false,
          chunkIndex: 0,
          moreChunks: false,
          truncated: false,
          removedParticipantIds: [2],
          participants: [],
        },
      }),
      27,
    );
    const deltaEv = eng.pollEvent();
    assert.equal(deltaEv?.kind, "json");
    assert.equal(deltaEv.payload.type, "state_delta");
    assert.deepEqual(deltaEv.payload.removed, [2]);

    assert.equal(eng.sendEvent("a", new Uint8Array([1]), false), 0);
    assert.equal(eng.sendEvent("b", new Uint8Array([2]), false), 0);
    assert.equal(eng.pollCommand()?.kind, "send_stream");
    assert.equal(eng.pollCommand()?.kind, "send_stream");
    assert.equal(eng.pollCommand(), undefined);

    // Regression: >64 KiB CustomEvent forces ScratchSlab growth; name and payload must survive intact.
    const big = new Uint8Array(100 * 1024);
    for (let i = 0; i < big.length; i++) big[i] = (i * 31 + 7) & 0xff;
    assert.equal(eng.sendEvent("big.payload", big, true), 0);
    const chunks: Uint8Array[] = [];
    for (;;) {
      const cmd = eng.pollCommand();
      if (!cmd) break;
      assert.equal(cmd.kind, "send_stream");
      chunks.push(cmd.bytes);
    }
    assert.ok(chunks.length > 1, "100 KiB event should fragment across multiple frames");
    // Reassemble 0x30 fragments manually to verify exact name + payload integrity.
    const reassembled: number[] = [];
    for (const c of chunks) {
      assert.equal(c[0], 0x30);
      for (let i = 7; i < c.length; i++) reassembled.push(c[i]!);
    }
    const frame = Uint8Array.from(reassembled);
    assert.equal(frame[0], 0x14); // FRAME_CLIENT_EVENT
    const decoded = decodeCustomEvent(frame.subarray(1), true);
    assert.equal(decoded.name, "big.payload");
    assert.deepEqual(decoded.data, big);

    // Oversized >512 KiB event returns -1 cleanly instead of throwing scratch overflow.
    assert.equal(eng.sendEvent("too.big", new Uint8Array(520 * 1024), true), -1);
  } finally {
    eng.dispose();
  }
});

test("WasmMediaEngine drives TX RED+fallback, pause/skip, RTCP SR/RR/NACK->RTX, mute, and path change", async () => {
  const ex = await loadCoreWasm();
  const tx = new WasmMediaEngine(ex, 0x3333_4444, 0x3333_4445, 111, RTX_PAYLOAD_TYPE, RED_PAYLOAD_TYPE);
  try {
    tx.configureTx({
      ssrc: 0x3333_4444,
      rtxSsrc: 0x3333_4445,
      pt: 111,
      rtxPt: RTX_PAYLOAD_TYPE,
      redPt: RED_PAYLOAD_TYPE,
      red: true,
      rtx: true,
      publish: true,
      dtx: true,
      preserveClock: false,
      bitrateBps: 32_000,
      initialSeq: 100,
      initialRtxSeq: 1,
      initialTs: 9600,
    });

    const f1 = tx.pushEncodedOpusExt(new Uint8Array([0xf8, 1, 2]), 0, 1200, 960, false, 1000);
    assert.ok(f1 && !f1.fallback);
    const p1 = parseRtpPacket(f1.packet);
    assert.equal(p1.payloadType, 111);
    assert.equal(p1.sequenceNumber, 100);
    assert.equal(p1.timestamp, 9600);

    // Emit initial SR and feed RR loss to escalate RED depth.
    const srs = tx.tickRtcp(1000, 0);
    assert.equal(srs.length, 1);
    assert.equal(srs[0]![1], 200);

    const rr = new Uint8Array(32);
    const dv = new DataView(rr.buffer);
    rr[0] = 0x81;
    rr[1] = 201;
    dv.setUint16(2, 7, false);
    dv.setUint32(4, 0x9999_0001, false);
    dv.setUint32(8, 0x3333_4444, false);
    rr[12] = 26;
    assert.deepEqual(tx.ingestRtcp(rr, true, 0, 1020), []);

    const adv = tx.rateAdvice(true, 1020);
    assert.equal(adv.bitrateBps, 16_000);
    assert.ok(adv.redDepth >= 1);

    const f2 = tx.pushEncodedOpusExt(
      new Uint8Array([0xf8, 3, 4]),
      adv.redDepth,
      1200,
      960,
      true,
      1020,
    );
    assert.ok(f2 && f2.fallback);
    const p2Red = parseRtpPacket(f2.packet);
    const p2Plain = parseRtpPacket(f2.fallback);
    assert.equal(p2Red.payloadType, RED_PAYLOAD_TYPE);
    assert.equal(p2Plain.payloadType, 111);
    assert.equal(p2Plain.marker, true);
    assert.equal(p2Plain.timestamp, 9600 + 960);
    tx.noteTxFallback(f2.packet.byteLength, f2.fallback.byteLength, false);

    // Pause clock and skip samples: next packet advances timestamp by 2 * 960 and sets marker.
    tx.pauseTxClock();
    tx.skipTxSamples(1920);
    const f3 = tx.pushEncodedOpusExt(new Uint8Array([0xf8, 5, 6]), 0, 1200, 960, false, 1040);
    assert.ok(f3);
    const p3 = parseRtpPacket(f3.packet);
    assert.equal(p3.marker, true);
    assert.equal(p3.timestamp, 9600 + 960 + 960 + 1920);

    // Generic NACK for seq 100 emits RTX packet on rtxSsrc with PT 112.
    const nack = encodeNackCompound(0x9999_0001, 0x3333_4444, [100]);
    const rtxPkts = tx.ingestRtcp(nack, true, 20, 1040);
    assert.equal(rtxPkts.length, 1);
    const rtx = parseRtpPacket(rtxPkts[0]!);
    assert.equal(rtx.payloadType, RTX_PAYLOAD_TYPE);
    assert.equal(rtx.ssrc, 0x3333_4445);

    // Mute suppresses TX; path change preserves active RED protection until clean RRs arrive.
    tx.setMuted(true);
    assert.equal(
      tx.pushEncodedOpusExt(new Uint8Array([0xf8, 5, 6]), 0, 1200, 960, false, 1060),
      undefined,
    );
    tx.setMuted(false);
    tx.onPathChanged();
    assert.equal(tx.rateAdvice(true, 1080).redDepth, adv.redDepth);
  } finally {
    tx.dispose();
  }
});

test("PiccoloClient delivers ephemeral custom_event once, respects inboundTracks priority/unbind, and reports sendStats failure", async () => {
  let activeLink: TransportLink | undefined;
  let allowStats = false;
  let sentAttach = false;
  const link: TransportLink = {
    transport: TransportKind.Quic,
    mediaCapable: true,
    usesDatagrams: true,
    maxDatagramSize: 1200,
    onFrame: undefined,
    onUniFrame: undefined,
    onRTP: undefined,
    onRTCP: undefined,
    onStats: undefined,
    onEphemeral: undefined,
    onClose: undefined,
    sendFrame: async () => {
      if (sentAttach) return;
      sentAttach = true;
      queueMicrotask(() => {
        link.onFrame?.(
          encodeEvent({
            type: "attached",
            attached: {
              sessionId: "sess-1",
              resumeToken: new Uint8Array([1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 9,
              epoch: 1,
              startedAtUnix: 100,
              e2eeEnabled: false,
            },
          }),
        );
      });
    },
    sendRTP: () => true,
    sendRTCP: () => true,
    sendStats: () => allowStats,
    sendEphemeral: () => true,
    close: () => {},
  };
  const connector: { connect: (url: string, signal: AbortSignal) => Promise<TransportLink> } = {
    async connect() {
      activeLink = link;
      return link;
    },
  };
  const client = new PiccoloClient({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:regressions",
    tokens: () => "tok",
    connector,
  });
  const customEvents: Array<Extract<CallEvent, { type: "custom_event" }>> = [];
  client.on("custom_event", (ev) => customEvents.push(ev));

  await client.join();
  assert.ok(activeLink);

  // Inbound ephemeral event must arrive once with reliable=false.
  const ephemPayload = encodeCustomEventPayload("burst", new Uint8Array([1, 2, 3]), false);
  link.onEphemeral?.(ephemPayload);
  assert.equal(customEvents.length, 1);
  assert.equal(customEvents[0]!.reliable, false);
  assert.equal(customEvents[0]!.event.name, "burst");
  assert.deepEqual(customEvents[0]!.event.data, new Uint8Array([1, 2, 3]));

  // sendStats must reflect link.sendStats() refusal.
  assert.equal(client.sendStats({ seq: 1, tracks: [] }), false);
  allowStats = true;
  assert.equal(client.sendStats({ seq: 2, tracks: [] }), true);

  // Explicit inboundTracks must override participant.tracks SSRC owner, with higher receiverId winning.
  link.onFrame?.(
    encodeEvent({
      type: "call_state",
      callState: {
        epoch: 1,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [
          {
            participantId: 1,
            backstage: false,
            userId: "u1",
            sessionId: "sess-p1",
            tracks: [
              {
                trackId: 1,
                trackType: TrackType.Audio,
                muted: false,
                paused: false,
                encodings: [{ codec: CodecId.Opus, payloadType: 111, rtxPayloadType: 0, redPayloadType: 0, clockRate: 48000, channels: 1, dtx: false }],
                layers: [{ ssrc: 0x1111, rtxSsrc: 0 }],
              },
            ],
          },
          { participantId: 2, backstage: false, userId: "u2", sessionId: "sess-p2", tracks: [] },
          { participantId: 3, backstage: false, userId: "u3", sessionId: "sess-p3", tracks: [] },
        ],
      },
    }),
  );
  link.onFrame?.(
    encodeEvent({
      type: "session_update",
      sessionUpdate: {
        publishOptions: [],
        remoteMutes: [],
        inboundTracks: {
          isSnapshot: true,
          removedReceiverIds: [],
          tracks: [
            { receiverId: 20, participantId: 3, trackId: 1, paused: false, ssrc: 0x1111, rtxSsrc: 0 },
            { receiverId: 10, participantId: 2, trackId: 1, paused: false, ssrc: 0x1111, rtxSsrc: 0 },
            { receiverId: 0, participantId: 2, trackId: 1, paused: false, ssrc: 0x2222, rtxSsrc: 0 },
          ],
        },
      },
    }),
  );
  assert.equal(client.publisherSessionFor(1, 0x1111), "sess-p3");
  assert.equal(client.inboundTrack(0), undefined);

  // Unbinding receiverId 20 (participantId=0) must remove it and fall back to receiverId 10 (participant 2).
  link.onFrame?.(
    encodeEvent({
      type: "session_update",
      sessionUpdate: {
        publishOptions: [],
        remoteMutes: [],
        inboundTracks: {
          isSnapshot: false,
          removedReceiverIds: [],
          tracks: [{ receiverId: 20, participantId: 0, trackId: 0, paused: false, ssrc: 0, rtxSsrc: 0 }],
        },
      },
    }),
  );
  assert.equal(client.inboundTrack(20), undefined);
  assert.equal(client.publisherSessionFor(1, 0x1111), "sess-p2");

  // Re-attaching with a new sessionId on a new link (handover/cold rejoin) clears stale inboundTracks.
  let sentAttach2 = false;
  const link2: TransportLink = {
    ...link,
    onFrame: undefined,
    onUniFrame: undefined,
    onRTP: undefined,
    onRTCP: undefined,
    onStats: undefined,
    onEphemeral: undefined,
    onClose: undefined,
    sendFrame: async () => {
      if (sentAttach2) return;
      sentAttach2 = true;
      queueMicrotask(() => {
        link2.onFrame?.(
          encodeEvent({
            type: "attached",
            attached: {
              sessionId: "sess-2",
              resumeToken: new Uint8Array([2]),
              resumeTtlSeconds: 60,
              selfParticipantId: 9,
              epoch: 1,
              startedAtUnix: 101,
              e2eeEnabled: false,
            },
          }),
        );
      });
    },
  };
  let nextLink: TransportLink | undefined = link2;
  const origConnect = connector.connect;
  connector.connect = async (url, signal) => {
    const l = nextLink;
    nextLink = undefined;
    return l ?? origConnect(url, signal);
  };
  const reattached = new Promise<void>((resolve) => {
    const off = client.on("attached", (ev) => {
      if (ev.info.sessionId === "sess-2") {
        off();
        resolve();
      }
    });
  });
  await client.networkChanged();
  await reattached;
  assert.equal(client.inboundTracks().length, 0);

  await client.leave();
});

test("PiccoloClient gates non-active/closed media, decodes QST1 stats with monotonic dedup, keeps omitted tracks undefined, and populates inboundTracks on attached", async () => {
  const links: TransportLink[] = [];
  const makeLink = (onAttach: (l: TransportLink) => void): TransportLink => {
    let sent = false;
    const l: TransportLink = {
      transport: TransportKind.Quic,
      mediaCapable: true,
      usesDatagrams: true,
      maxDatagramSize: 1200,
      onFrame: undefined,
      onUniFrame: undefined,
      onRTP: undefined,
      onRTCP: undefined,
      onStats: undefined,
      onEphemeral: undefined,
      onClose: undefined,
      sendFrame: async () => {
        if (sent) return;
        sent = true;
        queueMicrotask(() => onAttach(l));
      },
      sendRTP: () => true,
      sendRTCP: () => true,
      sendStats: () => true,
      sendEphemeral: () => true,
      close: () => {},
    };
    return l;
  };
  const connector = {
    async connect() {
      const l = makeLink((lnk) => {
        if (links.indexOf(lnk) === 0) {
          lnk.onFrame?.(
            encodeEvent({
              type: "attached",
              attached: {
                sessionId: "sess-a",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 5,
                epoch: 1,
                startedAtUnix: 10,
                e2eeEnabled: false,
                sessionUpdate: {
                  grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
                  publishOptions: [],
                  remoteMutes: [],
                  resumeTtlSeconds: 60,
                  inboundTracks: {
                    isSnapshot: true,
                    removedReceiverIds: [],
                    tracks: [
                      { receiverId: 7, participantId: 2, trackId: 1, paused: false, ssrc: 0x5555, rtxSsrc: 0 },
                    ],
                  },
                },
              },
            }),
          );
        }
      });
      links.push(l);
      return l;
    },
  };
  const client = new PiccoloClient({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:parity",
    tokens: () => "tok",
    connector,
  });
  let rtpCount = 0;
  let rtcpCount = 0;
  const statsSeen: StatsReport[] = [];
  client.setMediaSink({
    onRTP: () => {
      rtpCount++;
    },
    onRTCP: () => {
      rtcpCount++;
    },
    onStats: (r) => statsSeen.push(r),
  });
  let inboundOnAttached = -1;
  let ttlOnAttached = 0;
  client.on("attached", (ev) => {
    inboundOnAttached = client.inboundTracks().length;
    ttlOnAttached = ev.info.sessionUpdate?.resumeTtlSeconds ?? 0;
  });

  await client.join();
  assert.equal(inboundOnAttached, 1);
  assert.equal(ttlOnAttached, 60);

  const link1 = links[0]!;
  // Omitted tracks on participant must remain undefined (not []).
  link1.onFrame?.(
    encodeEvent({
      type: "call_state",
      callState: {
        epoch: 1,
        version: 1,
        isSnapshot: true,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [
          { participantId: 2, backstage: false, userId: "u2", sessionId: "s2" },
        ],
      },
    }),
  );
  assert.equal(client.participantById(2)?.tracks, undefined);

  // QST1 inbound stats decode through Rust WASM and drop non-monotonic duplicate seq.
  const q1 = encodeStatsReport({
    seq: 5,
    tracks: [
      {
        trackId: 1,
        sourceEpoch: 1,
        playedMs: 300,
        concealedMs: 0,
        underruns: 0,
        bufferMs: 40,
        packetsLost: 0,
        packetsRecovered: 0,
      },
    ],
    health: { maxGlitchMs: 20, uplinkDrops: 1 },
  });
  link1.onStats?.(q1);
  link1.onStats?.(q1); // duplicate seq must be dropped
  assert.equal(statsSeen.length, 1);
  assert.equal(statsSeen[0]!.seq, 5);
  assert.equal(statsSeen[0]!.tracks[0]!.playedMs, 300);
  assert.equal(statsSeen[0]!.health?.maxGlitchMs, 20);

  // Start handover so a second (non-attached) link exists; RTP/RTCP on it must NOT reach sink.
  await client.networkChanged();
  await Promise.resolve();
  const rtp = new Uint8Array([0x80, 111, 0, 1, 0, 0, 3, 192, 0, 0, 0, 7, 0xaa]);
  const rtcp = new Uint8Array([0x80, 201, 0, 1, 0, 0, 0, 7]);
  if (links[1]) {
    links[1].onRTP?.(rtp);
    links[1].onRTCP?.(rtcp);
    assert.equal(rtpCount, 0);
    assert.equal(rtcpCount, 0);
  }
  // Valid RTP/RTCP on active link still delivers.
  link1.onRTP?.(rtp);
  link1.onRTCP?.(rtcp);
  assert.equal(rtpCount, 1);
  assert.equal(rtcpCount, 1);

  await client.leave();
  // Closed link must ignore trailing media.
  link1.onRTP?.(rtp);
  link1.onRTCP?.(rtcp);
  assert.equal(rtpCount, 1);
  assert.equal(rtcpCount, 1);
});

test("WasmSource supports precompiled WebAssembly.Module and shared streaming Response", async () => {
  const bytes = decodeBase64(MEDIA_WASM_BASE64);
  const mod = await WebAssembly.compile(bytes);
  const exMod = await loadCoreWasm(mod);
  assert.equal(exMod.mw_abi_version(), 2);

  // One Response shared between loadCoreWasm and loadMediaWasm must compile once without bodyUsed errors.
  const res = new Response(bytes, { headers: { "content-type": "application/wasm" } });
  const [exRes, mediaRes] = await Promise.all([loadCoreWasm(res), loadMediaWasm(res)]);
  assert.equal(exRes.mw_abi_version(), 2);
  assert.ok(mediaRes);
  const jb = mediaRes.createJitter();
  jb.dispose();
});

test("join() times out cleanly, concurrent join() preserves first waiter, close() emits closed once, and session_update preserves layers and audioBitrates", async () => {
  // 1. join() deadline settles when connector keeps failing.
  let attempts = 0;
  const timeoutClient = new PiccoloClient({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:timeout",
    tokens: () => "tok",
    attachTimeoutMs: 60,
    reconnectBackoffMs: 15,
    connector: {
      async connect() {
        attempts++;
        throw new PiccoloError("transport", "dial refused");
      },
    },
  });
  const timeoutClosed: CloseCode[] = [];
  timeoutClient.on("closed", (ev) => timeoutClosed.push(ev.code));
  await assert.rejects(
    timeoutClient.join(),
    (err: unknown) => err instanceof PiccoloError && err.code === "timeout",
  );
  assert.ok(attempts >= 1);
  assert.equal(timeoutClient.state, ClientState.Closed);
  assert.deepEqual(timeoutClosed, [CloseCode.Unavailable]);

  // 2. Concurrent join() rejects the second call without orphaning the first promise.
  let liveLink: TransportLink | undefined;
  let sentAttach = false;
  const makeLink = (): TransportLink => {
    const l: TransportLink = {
      transport: TransportKind.Quic,
      mediaCapable: true,
      usesDatagrams: true,
      maxDatagramSize: 1200,
      onFrame: undefined,
      onUniFrame: undefined,
      onRTP: undefined,
      onRTCP: undefined,
      onStats: undefined,
      onEphemeral: undefined,
      onClose: undefined,
      sendFrame: async () => {
        if (sentAttach) return;
        sentAttach = true;
        queueMicrotask(() => {
          l.onFrame?.(
            encodeEvent({
              type: "attached",
              attached: {
                sessionId: "s-conc",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 3,
                epoch: 1,
                startedAtUnix: 1,
                e2eeEnabled: false,
              },
            }),
          );
        });
      },
      sendRTP: () => true,
      sendRTCP: () => true,
      sendStats: () => true,
      sendEphemeral: () => true,
      close: () => {},
    };
    return l;
  };
  const peer = new PiccoloPeer({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:concurrent",
    tokens: () => "tok",
    statsIntervalMs: 50,
    connector: {
      async connect() {
        liveLink = makeLink();
        return liveLink;
      },
    },
  });
  const closedCodes: CloseCode[] = [];
  peer.client.on("closed", (ev) => closedCodes.push(ev.code));
  const p1 = peer.join();
  const p2 = peer.join();
  await assert.rejects(
    p2,
    (err: unknown) => err instanceof PiccoloError && err.code === "invalid_state",
  );
  const info = await p1;
  assert.equal(info.sessionId, "s-conc");
  assert.ok(liveLink);

  // 4. session_update preserves scaleResolutionDownByBits, scalabilityMode, and audioBitrates.
  const updates: Array<Extract<CallEvent, { type: "session_update" }>["update"]> = [];
  peer.client.on("session_update", (ev) => updates.push(ev.update));
  liveLink.onFrame?.(
    encodeEvent({
      type: "session_update",
      sessionUpdate: {
        publishOptions: [
          {
            trackId: 1,
            trackType: TrackType.Video,
            codec: CodecId.Vp8,
            maxBitrateBps: 500_000,
            maxWidth: 1280,
            maxHeight: 720,
            maxFps: 30,
            paused: false,
            layers: [
              {
                rid: "f",
                active: true,
                maxBitrateBps: 500_000,
                scaleResolutionDownByBits: 0x4000_0000,
                scalabilityMode: "L1T2",
              },
            ],
            audioBitrates: [{ profile: 1, maxBitrateBps: 64_000 }],
            degradationPreference: 1,
          },
        ],
        remoteMutes: [],
      },
    }),
  );
  assert.equal(updates.length, 1);
  const opt = updates[0]!.publishOptions![0]!;
  assert.equal(opt.layers[0]!.scaleResolutionDownByBits, 0x4000_0000);
  assert.equal(opt.layers[0]!.scalabilityMode, "L1T2");
  assert.deepEqual(opt.audioBitrates, [{ profile: 1, maxBitrateBps: 64_000 }]);

  // 3. Direct client.close() emits closed once (and peer.close() / repeat close() do not duplicate).
  peer.client.close();
  peer.close();
  assert.deepEqual(closedCodes, [CloseCode.Leave]);

  // leave() also emits closed once.
  sentAttach = false;
  const leaveCli = new PiccoloClient({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:leave-once",
    tokens: () => "tok",
    connector: {
      async connect() {
        return makeLink();
      },
    },
  });
  const leaveClosed: CloseCode[] = [];
  leaveCli.on("closed", (ev) => leaveClosed.push(ev.code));
  await leaveCli.join();
  await leaveCli.leave();
  assert.deepEqual(leaveClosed, [CloseCode.Leave]);
});

test("PiccoloPeer unpublishAudio preserves RTP clock on unchanged SSRC and sets marker on resume", async () => {
  const sentRtp: Uint8Array[] = [];
  let sentAttach = false;
  const peer = new PiccoloPeer({
    url: "https://sfu.example.com/signal/v2",
    callCid: "default:unpub-clock",
    tokens: () => "tok",
    connector: {
      async connect() {
        const l: TransportLink = {
          transport: TransportKind.Quic,
          mediaCapable: true,
          usesDatagrams: true,
          maxDatagramSize: 1200,
          onFrame: undefined,
          onUniFrame: undefined,
          onRTP: undefined,
          onRTCP: undefined,
          onStats: undefined,
          onEphemeral: undefined,
          onClose: undefined,
          sendFrame: async () => {
            if (sentAttach) return;
            sentAttach = true;
            queueMicrotask(() => {
              l.onFrame?.(
                encodeEvent({
                  type: "attached",
                  attached: {
                    sessionId: "s-unpub",
                    resumeToken: new Uint8Array([1]),
                    resumeTtlSeconds: 30,
                    selfParticipantId: 7,
                    epoch: 1,
                    startedAtUnix: 1,
                    e2eeEnabled: false,
                  },
                }),
              );
            });
          },
          sendRTP: (pkt) => {
            sentRtp.push(pkt.slice());
            return true;
          },
          sendRTCP: () => true,
          sendStats: () => true,
          sendEphemeral: () => true,
          close: () => {},
        };
        return l;
      },
    },
  });

  await peer.join();
  await peer.publishAudio({ red: false, rtx: false, dtx: false });
  assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 1, 2, 3]), 960), true);
  assert.equal(sentRtp.length, 1);
  const first = parseRtpPacket(sentRtp[0]!);
  assert.ok(first);

  await peer.unpublishAudio();
  await peer.publishAudio({ red: false, rtx: false, dtx: false });
  assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 4, 5, 6]), 960), true);
  assert.equal(sentRtp.length, 2);
  const resumed = parseRtpPacket(sentRtp[1]!);
  assert.ok(resumed);

  assert.equal(resumed.ssrc, first.ssrc);
  assert.equal(resumed.sequenceNumber, (first.sequenceNumber + 1) & 0xffff);
  const tsDelta = (resumed.timestamp - first.timestamp) >>> 0;
  assert.ok(tsDelta >= 960 && tsDelta < 48000 * 5, `unexpected timestamp jump: ${tsDelta}`);
  assert.equal(resumed.marker, true);

  peer.close();
});
