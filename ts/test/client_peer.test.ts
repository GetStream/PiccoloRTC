import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PiccoloClient } from "../src/client.ts";
import { PiccoloError } from "../src/errors.ts";
import { PiccoloPeer } from "../src/peer.ts";
import {
  decodeRequest,
  encodeEvent,
  type SfuEvent,
  type SfuRequest,
} from "./helpers/proto.ts";
import { decodeStatsReport, MAX_STATS_FRAME } from "./helpers/qst1.ts";
import {
  encodeNackCompound,
  encodeRtpPacket,
  parseRtpPacket,
  RED_PAYLOAD_TYPE,
  RTX_PAYLOAD_TYPE,
  unpackRedPacket,
  unwrapRtxPacket,
} from "../src/rtp.ts";
import {
  ClientState,
  CloseCode,
  CodecId,
  TrackType,
  TransportKind,
  type CallEvent,
  type Connector,
  type TransportLink,
} from "../src/types.ts";
import {
  decodeCustomEvent,
  encodeCustomEventFrame,
  FRAME_CLIENT_EVENT,
  FRAME_FRAGMENT,
  FRAME_SERVER_EVENT,
  WireFragmentAssembler,
} from "./helpers/wire.ts";

class MockLink implements TransportLink {
  readonly transport: TransportKind;
  readonly mediaCapable = true;
  readonly maxDatagramSize = 1400;
  readonly usesDatagrams: boolean;
  onFrame: ((frame: Uint8Array) => void) | undefined;
  onUniFrame: ((frame: Uint8Array) => void) | undefined;
  onRTP: ((packet: Uint8Array) => void) | undefined;
  onRTCP: ((packet: Uint8Array) => void) | undefined;
  onStats: ((frame: Uint8Array) => void) | undefined;
  onEphemeral: ((frame: Uint8Array) => void) | undefined;
  onClose: ((error?: Error) => void) | undefined;

  readonly sentFrames: Uint8Array[] = [];
  readonly sentRTP: Uint8Array[] = [];
  readonly sentStats: Uint8Array[] = [];
  readonly sentEphemeral: Uint8Array[] = [];
  closed = false;
  onSend?: (frame: Uint8Array) => void;
  onSendRTP?: (packet: Uint8Array) => boolean;

  constructor(transport: TransportKind = TransportKind.Ws) {
    this.transport = transport;
    this.usesDatagrams = transport === TransportKind.Quic;
  }

  sendFrame(frame: Uint8Array): Promise<void> {
    if (this.closed) return Promise.reject(new PiccoloError("closed", "closed"));
    this.sentFrames.push(frame.slice());
    this.onSend?.(frame);
    return Promise.resolve();
  }

  sendRTP(packet: Uint8Array): boolean {
    if (this.closed) return false;
    if (this.onSendRTP && !this.onSendRTP(packet)) return false;
    this.sentRTP.push(packet.slice());
    return true;
  }

  readonly sentRTCP: Uint8Array[] = [];
  sendRTCP(packet: Uint8Array): boolean {
    this.sentRTCP.push(packet.slice());
    return !this.closed;
  }

  sendStats(frame: Uint8Array): boolean {
    if (this.closed) return false;
    this.sentStats.push(frame.slice());
    return true;
  }

  sendEphemeral(frame: Uint8Array): boolean {
    if (this.closed) return false;
    this.sentEphemeral.push(frame.slice());
    return true;
  }

  pushServerEvent(ev: SfuEvent): void {
    this.onFrame?.(encodeEvent(ev));
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.onClose?.();
  }
}

function makeConnector(onDial: (target: string, link: MockLink, idx: number) => void): {
  connector: Connector;
  links: MockLink[];
} {
  const links: MockLink[] = [];
  return {
    links,
    connector: {
      async connect(target: string): Promise<TransportLink> {
        const link = new MockLink(TransportKind.Ws);
        links.push(link);
        queueMicrotask(() => onDial(target, link, links.length - 1));
        return link;
      },
    },
  };
}

function decodeReq(frame: Uint8Array): SfuRequest {
  return decodeRequest(frame);
}

describe("PiccoloClient & PiccoloPeer", () => {
  it("fails closed when e2ee is requested in config or Attached", async () => {
    const { connector } = makeConnector(() => {});
    assert.throws(
      () => new PiccoloClient({ url: "sfu.test:443", callCid: "c", connector, tokens: () => "t", e2ee: true }),
      (e: unknown) => e instanceof PiccoloError && e.code === "e2ee_unsupported",
    );

    const mock = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "s1",
              resumeToken: new Uint8Array([1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: true,
            },
          });
        }
      };
    });
    const cli = new PiccoloClient({ url: "sfu.test:443", callCid: "c", connector: mock.connector, tokens: () => "t" });
    await assert.rejects(
      () => cli.join(),
      (e: unknown) => e instanceof PiccoloError && e.code === "e2ee_unsupported",
    );
    assert.equal(cli.state, ClientState.Closed);
  });

  it("handles 1-RTT join, TrackList presence on resume, Migrate handover, and Close(REPLACED)", async () => {
    const { connector, links } = makeConnector((_target, link, idx) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "sess-1",
              resumeToken: new Uint8Array([idx + 1, 9]),
              resumeTtlSeconds: 60,
              selfParticipantId: 5,
              epoch: idx + 1,
              startedAtUnix: 100,
              e2eeEnabled: false,
            },
          });
        }
      };
    });
    const cli = new PiccoloClient({
      url: "sfu-a.test:443",
      callCid: "default:call",
      connector,
      allowCrossHostMigrate: true,
      tokens: () => "tok-1",
    });
    const info = await cli.join();
    assert.equal(info.sessionId, "sess-1");
    assert.equal(info.generation, 1);
    const joinReq = decodeReq(links[0]!.sentFrames[0]!);
    assert.equal(joinReq.type, "attach");
    assert.equal(joinReq.attach.activeTracks, undefined);

    // Publish then unpublish -> resume MUST send activeTracks: [] (empty TrackList).
    await cli.publish([
      {
        trackId: 1,
        trackType: TrackType.Audio,
        encodings: [{ codec: CodecId.Opus, payloadType: 111 }],
        layers: [{ ssrc: 0x1234 }],
      },
    ]);
    await cli.publish([]);

    // Trigger Migrate to sfu-b.
    links[0]!.pushServerEvent({
      type: "migrate",
      migrate: {
        url: "sfu-b.test:443",
        resumeToken: new Uint8Array([42]),
        deadlineMs: 5000,
        reason: 2,
      },
    });
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(links.length, 2);
    assert.equal(cli.url, "sfu-b.test:443");
    assert.equal(cli.generation, 2);

    const resumeReq = decodeReq(links[1]!.sentFrames[0]!);
    assert.equal(resumeReq.type, "attach");
    assert.deepEqual(resumeReq.attach.activeTracks, []);
    assert.deepEqual(resumeReq.attach.resume?.token, new Uint8Array([42]));

    // Wait past default 150ms hitless overlap timer so old link retires cleanly.
    await new Promise((r) => setTimeout(r, 200));
    const lastOld = decodeReq(links[0]!.sentFrames.at(-1)!);
    assert.deepEqual(lastOld, { type: "close", code: CloseCode.Replaced });

    await cli.leave();
    assert.equal(cli.state, ClientState.Closed);
  });

  it("roundtrips 48 KiB fragmented CustomEvent and unreliable CustomEvent", async () => {
    const { connector, links } = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "sess-ev",
              resumeToken: new Uint8Array([1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 2,
              epoch: 1,
              startedAtUnix: 10,
              e2eeEnabled: false,
            },
          });
        }
      };
    });
    const cli = new PiccoloClient({ url: "sfu.test:443", callCid: "c", connector, tokens: () => "t" });
    await cli.join();

    const payload = new Uint8Array(48 * 1024);
    for (let i = 0; i < payload.length; i++) payload[i] = (i * 29 + 5) & 0xff;
    await cli.sendEvent("large.upload", payload);

    const asm = new WireFragmentAssembler(256 * 1024 + 128, FRAME_CLIENT_EVENT);
    let assembled: Uint8Array | undefined;
    for (const f of links[0]!.sentFrames) {
      if (f[0] === FRAME_FRAGMENT) {
        const res = asm.push(f.subarray(1));
        if (res) assembled = res;
      }
    }
    assert.ok(assembled);
    const decoded = decodeCustomEvent(assembled.subarray(1), true);
    assert.equal(decoded.name, "large.upload");
    assert.deepEqual(decoded.data, payload);

    // Inbound server event (single frame).
    const received: CallEvent[] = [];
    cli.on("custom_event", (ev) => received.push(ev));
    links[0]!.onFrame?.(encodeCustomEventFrame(FRAME_SERVER_EVENT, "srv.hello", new Uint8Array([9, 8])));
    assert.equal(received.length, 1);
    assert.equal(received[0]!.type, "custom_event");
    assert.equal(received[0]!.reliable, true);

    assert.equal(cli.sendUnreliableEvent("react", new Uint8Array([1, 2])), true);
    assert.equal(links[0]!.sentEphemeral.length, 1);
    await cli.leave();
  });

  it("refreshes token on UNAUTHORIZED and stops on terminal KICKED", async () => {
    let tokenCalls = 0;
    const { connector, links } = makeConnector((_target, link, idx) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: `s-${idx}`,
              resumeToken: new Uint8Array([idx + 1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 3,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
            },
          });
        }
      };
    });
    const cli = new PiccoloClient({
      url: "sfu.test:443",
      callCid: "c",
      connector,
      tokens: () => `tok-${++tokenCalls}`,
      reconnectBackoffMs: 5,
    });
    await cli.join();
    assert.equal(tokenCalls, 1);

    links[0]!.pushServerEvent({ type: "close", code: CloseCode.Unauthorized });
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(tokenCalls, 2);
    assert.equal(cli.state, ClientState.Attached);

    let closedCode: CloseCode | undefined;
    cli.on("closed", (ev) => {
      closedCode = ev.code;
    });
    links[1]!.pushServerEvent({ type: "close", code: CloseCode.Kicked });
    assert.equal(closedCode, CloseCode.Kicked);
    assert.equal(cli.state, ClientState.Closed);
  });

  it("routes audio frames, respects mute, and sends final QST1 in PiccoloPeer", async () => {
    const { connector, links } = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "sess-peer",
              resumeToken: new Uint8Array([1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 10,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
              sessionUpdate: {
                remoteMutes: [],
                inboundTracks: {
                  isSnapshot: true,
                  tracks: [
                    { receiverId: 1, participantId: 99, trackId: 1, paused: false, ssrc: 0xa121_a001, rtxSsrc: 0 },
                  ],
                  removedReceiverIds: [],
                },
              },
            },
          });
        }
      };
    });
    const peer = new PiccoloPeer({
      url: "sfu.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      statsIntervalMs: 0,
      audioSsrc: 0x2222_3333,
    });
    await peer.join();
    await peer.publishAudio();
    assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 1, 2])), true);
    assert.equal(links[0]!.sentRTP.length, 1);

    await peer.setMuted(true);
    assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 3, 4])), false);
    assert.equal(links[0]!.sentRTP.length, 1);

    // After a mute the sequence stays contiguous but the timestamp covers the silent time.
    await new Promise((r) => setTimeout(r, 65));
    await peer.setMuted(false);
    assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 5, 6])), true);
    const before = parseRtpPacket(links[0]!.sentRTP[0]!);
    const after = parseRtpPacket(links[0]!.sentRTP[1]!);
    assert.equal(after.sequenceNumber, before.sequenceNumber + 1);
    const jump = after.timestamp - before.timestamp;
    assert.ok(jump >= 4 * 960 && jump % 960 === 0, `timestamp advanced by ${jump}`);
    await peer.setMuted(true);

    const gotAudio: number[] = [];
    peer.onAudioFrame((f) => gotAudio.push(f.route.participantId));
    links[0]!.onRTP?.(
      encodeRtpPacket({
        payloadType: 111,
        sequenceNumber: 1,
        timestamp: 0,
        ssrc: 0xa121_a001,
        payload: new Uint8Array([0xf8, 9, 9]),
      }),
    );
    assert.deepEqual(gotAudio, [99]);

    peer.recordRxStats({
      trackId: 1,
      sourceEpoch: 1,
      playedMs: 1200,
      concealedMs: 20,
      underruns: 0,
      bufferMs: 40,
      packetsLost: 1,
      packetsRecovered: 1,
    });
    await peer.leave();
    assert.equal(links[0]!.sentStats.length, 1);
    const decoded = decodeStatsReport(links[0]!.sentStats[0]!);
    assert.equal(decoded.isFinal, true);
    assert.equal(decoded.tracks[0]!.playedMs, 1200);
  });

  it("bounds pending events queue under custom_event flood without dropping closed", async () => {
    const { connector, links } = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "s",
              resumeToken: new Uint8Array([1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
            },
          });
        }
      };
    });
    const cli = new PiccoloClient({ url: "sfu.test:443", callCid: "c", connector, tokens: () => "t" });
    await cli.join();
    for (let i = 0; i < 400; i++) {
      links[0]!.onFrame?.(encodeCustomEventFrame(FRAME_SERVER_EVENT, "spam", new Uint8Array([i & 0xff])));
    }
    links[0]!.pushServerEvent({ type: "close", code: CloseCode.Kicked });

    const seen: CallEvent[] = [];
    for await (const ev of cli.events()) {
      seen.push(ev);
    }
    assert.ok(seen.length <= 256);
    assert.deepEqual(seen.at(-1), { type: "closed", code: CloseCode.Kicked });
  });

  it("delivers same-chunk Attached + CallState + CustomEvent in exact order", async () => {
    const order: string[] = [];
    const { connector } = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          // Simulate all 3 frames arriving back-to-back in the same TCP/WS chunk.
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "sess-burst",
              resumeToken: new Uint8Array([1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
            },
          });
          link.pushServerEvent({
            type: "call_state",
            callState: {
              epoch: 1,
              version: 1,
              isSnapshot: true,
              chunkIndex: 0,
              moreChunks: false,
              truncated: false,
              removedParticipantIds: [],
              participants: [{ participantId: 1, backstage: false, userId: "me", sessionId: "sess-burst" }],
            },
          });
          link.onFrame?.(encodeCustomEventFrame(FRAME_SERVER_EVENT, "welcome", new Uint8Array([1])));
        }
      };
    });
    const cli = new PiccoloClient({ url: "sfu.test:443", callCid: "c", connector, tokens: () => "t" });
    cli.on("attached", () => order.push("attached"));
    cli.on("state_updated", () => order.push("state"));
    cli.on("custom_event", (ev) => order.push(`custom:${ev.event.name}`));
    await cli.join();
    assert.deepEqual(order, ["attached", "state", "custom:welcome"]);
    await cli.leave();
  });

  it("fails initial join immediately on Close(CALL_FULL)", async () => {
    const { connector } = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({ type: "close", code: CloseCode.CallFull });
        }
      };
    });
    const cli = new PiccoloClient({
      url: "sfu.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      attachTimeoutMs: 5_000,
    });
    await assert.rejects(
      () => cli.join(),
      (e: unknown) => e instanceof PiccoloError && e.closeCode === CloseCode.CallFull,
    );
    assert.equal(cli.state, ClientState.Closed);
  });

  it("falls back to cold Join on Migrate RESUME_EXPIRED and retires old link with LEAVE", async () => {
    let tokens = 0;
    const { connector, links } = makeConnector((_target, link, idx) => {
      link.onSend = (f) => {
        if (f[0] !== 0x10) return;
        const req = decodeReq(f);
        if (idx === 1 && req.type === "attach" && req.attach.resume) {
          link.pushServerEvent({ type: "close", code: CloseCode.ResumeExpired });
          return;
        }
        link.pushServerEvent({
          type: "attached",
          attached: {
            sessionId: idx === 0 ? "s-old" : "s-new",
            resumeToken: new Uint8Array([idx + 10]),
            resumeTtlSeconds: 60,
            selfParticipantId: 1,
            epoch: idx + 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
          },
        });
      };
    });
    const cli = new PiccoloClient({
      url: "sfu-a.test:443",
      callCid: "c",
      connector,
      allowMigrate: () => true,
      tokens: () => `tok-${++tokens}`,
    });
    await cli.join();
    links[0]!.pushServerEvent({
      type: "migrate",
      migrate: { url: "sfu-b.test:443", resumeToken: new Uint8Array([99]), deadlineMs: 2_000, reason: 2 },
    });
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(tokens, 2);
    assert.equal(cli.sessionId, "s-new");
    assert.deepEqual(decodeReq(links[0]!.sentFrames.at(-1)!), { type: "close", code: CloseCode.Leave });
    await cli.leave();
  });

  it("retries transient Migrate failure and rolls back to incumbent link after deadline", async () => {
    let dialIdx = 0;
    const links: MockLink[] = [];
    const connector: Connector = {
      async connect(): Promise<TransportLink> {
        const myIdx = dialIdx++;
        if (myIdx > 0) {
          throw new PiccoloError("unavailable", "target busy");
        }
        const link = new MockLink(TransportKind.Ws);
        links.push(link);
        link.onSend = (f) => {
          if (f[0] === 0x10) {
            link.pushServerEvent({
              type: "attached",
              attached: {
                sessionId: "s-keep",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 1,
                epoch: 1,
                startedAtUnix: 1,
                e2eeEnabled: false,
              },
            });
          }
        };
        return link;
      },
    };
    const cli = new PiccoloClient({ url: "sfu-a.test:443", callCid: "c", connector, allowCrossHostMigrate: true, tokens: () => "t" });
    await cli.join();
    links[0]!.pushServerEvent({
      type: "migrate",
      migrate: { url: "sfu-b.test:443", resumeToken: new Uint8Array([2]), deadlineMs: 280, reason: 2 },
    });
    await new Promise((r) => setTimeout(r, 450));
    assert.ok(dialIdx >= 2);
    assert.equal(cli.state, ClientState.Attached);
    assert.equal(cli.url, "sfu-a.test:443");
    assert.equal(links[0]!.closed, false);
    await cli.leave();
  });

  it("triggers resync Resume with cursor (0,0) on state gap", async () => {
    const { connector, links } = makeConnector((_target, link, idx) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "s-gap",
              resumeToken: new Uint8Array([idx + 1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
            },
          });
        }
      };
    });
    const cli = new PiccoloClient({ url: "sfu.test:443", callCid: "c", connector, tokens: () => "t" });
    await cli.join();
    // Gap delta before any snapshot triggers resync handover with cursor (0,0).
    links[0]!.pushServerEvent({
      type: "call_state",
      callState: {
        epoch: 1,
        version: 5,
        isSnapshot: false,
        chunkIndex: 0,
        moreChunks: false,
        truncated: false,
        removedParticipantIds: [],
        participants: [],
      },
    });
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(links.length, 2);
    const resReq = decodeReq(links[1]!.sentFrames[0]!);
    assert.equal(resReq.type, "attach");
    assert.equal(resReq.attach.resume?.epoch, 0);
    assert.equal(resReq.attach.resume?.stateVersion, 0);
    await cli.leave();
  });

  it("rejects Stream-0 0x25 CustomEvent larger than 4 KiB and closes link", async () => {
    const { connector, links } = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "s-big",
              resumeToken: new Uint8Array([1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
            },
          });
        }
      };
    });
    const cli = new PiccoloClient({ url: "sfu.test:443", callCid: "c", connector, tokens: () => "t", maxRetries: 1 });
    let sawErr = false;
    cli.on("error", () => {
      sawErr = true;
    });
    await cli.join();
    links[0]!.onFrame?.(encodeCustomEventFrame(FRAME_SERVER_EVENT, "oversized", new Uint8Array(4097)));
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(sawErr, true);
    assert.deepEqual(decodeReq(links[0]!.sentFrames.at(-1)!), { type: "close", code: CloseCode.Invalid });
    cli.close();
  });

  it("enforces SessionUpdate grants/remote mute and supports asyncDispose on PiccoloPeer", async () => {
    const { connector, links } = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "s-disp",
              resumeToken: new Uint8Array([1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
              sessionUpdate: {
                grants: { canPublishAudio: false, canPublishVideo: false, canScreenshare: false },
                remoteMutes: [],
              },
            },
          });
        }
      };
    });
    let closed = false;
    const peer = new PiccoloPeer({
      url: "sfu.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      statsIntervalMs: 0,
      audioSsrc: 0x5566,
    });
    try {
      peer.on("closed", () => {
        closed = true;
      });
      await peer.join();
      assert.equal(peer.grants?.canPublishAudio, false);
      await peer.publishAudio();
      assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 1])), true);

      let mutedTrack = 0;
      peer.onRemoteMute((m) => {
        mutedTrack = m.trackId;
      });
      links[0]!.pushServerEvent({
        type: "session_update",
        sessionUpdate: {
          grants: { canPublishAudio: true, canPublishVideo: false, canScreenshare: false },
          remoteMutes: [{ trackId: 1, reason: 3 }],
        },
      });
      assert.equal(peer.grants?.canPublishAudio, true);
      assert.equal(mutedTrack, 1);
      assert.equal(peer.isMuted, true);
      assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 2])), false);
    } finally {
      await peer[Symbol.asyncDispose]();
    }
    assert.equal(closed, true);
  });

  it("ignores Close(REPLACED) on incumbent link while handover Attach is in flight", async () => {
    const { connector, links } = makeConnector((_target, link, idx) => {
      link.onSend = (f) => {
        if (f[0] !== 0x10) return;
        if (idx === 0) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "s-mig",
              resumeToken: new Uint8Array([1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
            },
          });
          return;
        }
        // Simulate SFU closing incumbent link with REPLACED *before* candidate Attached arrives.
        links[0]!.pushServerEvent({ type: "close", code: CloseCode.Replaced });
        setTimeout(() => {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "s-mig",
              resumeToken: new Uint8Array([2]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: 2,
              startedAtUnix: 1,
              e2eeEnabled: false,
            },
          });
        }, 15);
      };
    });
    const cli = new PiccoloClient({
      url: "sfu-a.test:443",
      callCid: "c",
      connector,
      allowCrossHostMigrate: true,
      tokens: () => "t",
    });
    await cli.join();
    links[0]!.pushServerEvent({
      type: "migrate",
      migrate: { url: "sfu-b.test:443", resumeToken: new Uint8Array([9]), deadlineMs: 2_000, reason: 2 },
    });
    await new Promise((r) => setTimeout(r, 80));
    assert.equal(cli.state, ClientState.Attached);
    assert.equal(cli.url, "sfu-b.test:443");
    assert.equal(cli.generation, 2);
    assert.equal(links[0]!.closed, true);
    await cli.leave();
  });

  it("defaults allowCrossHostMigrate to false and checks sameHost against entrypoint url", async () => {
    const dialed: string[] = [];
    const { connector, links } = makeConnector((target, link, idx) => {
      dialed.push(target);
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: "s-host",
              resumeToken: new Uint8Array([idx + 1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: idx + 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
            },
          });
        }
      };
    });
    const cli = new PiccoloClient({
      url: "sfu-a.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
    });
    await cli.join();
    links[0]!.pushServerEvent({
      type: "migrate",
      migrate: { url: "sfu-b.test:443", resumeToken: new Uint8Array([9]), deadlineMs: 500, reason: 2 },
    });
    await new Promise((r) => setTimeout(r, 30));
    assert.deepEqual(dialed, ["sfu-a.test:443"]);
    assert.equal(cli.url, "sfu-a.test:443");
    await cli.leave();
  });

  it("retries transient Drain/Unavailable/transport errors in join() but fails terminally on CallFull", async () => {
    let attempt = 0;
    const { connector } = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] !== 0x10) return;
        attempt++;
        if (attempt === 1) {
          link.pushServerEvent({ type: "close", code: CloseCode.Drain });
          return;
        }
        if (attempt === 2) {
          link.pushServerEvent({ type: "close", code: CloseCode.Unavailable });
          return;
        }
        link.pushServerEvent({
          type: "attached",
          attached: {
            sessionId: "s-retry-join",
            resumeToken: new Uint8Array([1]),
            resumeTtlSeconds: 60,
            selfParticipantId: 1,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
          },
        });
      };
    });
    const cli = new PiccoloClient({
      url: "sfu-a.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      reconnectBackoffMs: 5,
      maxBackoffMs: 20,
      maxRetries: 5,
      attachTimeoutMs: 1_000,
    });
    const info = await cli.join();
    assert.equal(info.sessionId, "s-retry-join");
    assert.equal(attempt, 3);
    await cli.leave();

    let fullAttempts = 0;
    const fullConn = makeConnector((_target, link) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          fullAttempts++;
          link.pushServerEvent({ type: "close", code: CloseCode.CallFull });
        }
      };
    });
    const fullCli = new PiccoloClient({
      url: "sfu-a.test:443",
      callCid: "c",
      connector: fullConn.connector,
      tokens: () => "t",
      reconnectBackoffMs: 5,
      maxRetries: 5,
    });
    await assert.rejects(
      fullCli.join(),
      (e: unknown) => e instanceof PiccoloError && e.closeCode === CloseCode.CallFull,
    );
    assert.equal(fullAttempts, 1);

    let transportAttempts = 0;
    const transportConnector: Connector = {
      async connect(): Promise<TransportLink> {
        transportAttempts++;
        if (transportAttempts === 1) {
          throw new PiccoloError("transport", "dial reset");
        }
        const link = new MockLink(TransportKind.Ws);
        link.onSend = (f) => {
          if (f[0] === 0x10) {
            link.pushServerEvent({
              type: "attached",
              attached: {
                sessionId: "s-transport-ok",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 1,
                epoch: 1,
                startedAtUnix: 1,
                e2eeEnabled: false,
              },
            });
          }
        };
        return link;
      },
    };
    const transportCli = new PiccoloClient({
      url: "sfu-a.test:443",
      callCid: "c",
      connector: transportConnector,
      tokens: () => "t",
      reconnectBackoffMs: 5,
      maxRetries: 3,
      attachTimeoutMs: 1_000,
    });
    assert.equal((await transportCli.join()).sessionId, "s-transport-ok");
    assert.equal(transportAttempts, 2);
    await transportCli.leave();
  });

  it("passes handover targetUrl to reconnectLoop and falls back to entrypoint after 2 consecutive failures", async () => {
    const dialed: string[] = [];
    const links: MockLink[] = [];
    let dialIdx = 0;
    const connector: Connector = {
      async connect(target: string): Promise<TransportLink> {
        dialed.push(target);
        const myIdx = dialIdx++;
        if (myIdx === 0) {
          const link = new MockLink(TransportKind.Ws);
          links.push(link);
          link.onSend = (f) => {
            if (f[0] === 0x10) {
              link.pushServerEvent({
                type: "attached",
                attached: {
                  sessionId: "s-fb",
                  resumeToken: new Uint8Array([1]),
                  resumeTtlSeconds: 60,
                  selfParticipantId: 1,
                  epoch: 1,
                  startedAtUnix: 1,
                  e2eeEnabled: false,
                },
              });
            }
          };
          return link;
        }
        if (target === "sfu-b.test:443") {
          throw new PiccoloError("unavailable", "sfu-b down");
        }
        const link = new MockLink(TransportKind.Ws);
        links.push(link);
        link.onSend = (f) => {
          if (f[0] === 0x10) {
            link.pushServerEvent({
              type: "attached",
              attached: {
                sessionId: "s-fb",
                resumeToken: new Uint8Array([2]),
                resumeTtlSeconds: 60,
                selfParticipantId: 1,
                epoch: 2,
                startedAtUnix: 1,
                e2eeEnabled: false,
              },
            });
          }
        };
        return link;
      },
    };
    const cli = new PiccoloClient({
      url: "sfu-a.test:443",
      callCid: "c",
      connector,
      allowCrossHostMigrate: true,
      tokens: () => "t",
      reconnectBackoffMs: 5,
      maxBackoffMs: 20,
      maxRetries: 10,
    });
    await cli.join();
    links[0]!.pushServerEvent({
      type: "migrate",
      migrate: { url: "sfu-b.test:443", resumeToken: new Uint8Array([9]), deadlineMs: 250, reason: 2 },
    });
    // Drop the incumbent source link during handover so handover falls through to reconnectLoop(targetUrl).
    await new Promise((r) => setTimeout(r, 10));
    links[0]!.close();
    const deadline = Date.now() + 2_000;
    while (cli.state !== ClientState.Attached && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 15));
    }
    assert.equal(cli.state, ClientState.Attached);
    assert.equal(cli.url, "sfu-a.test:443");
    assert.equal(dialed.at(-1), "sfu-a.test:443");
    assert.ok(dialed.filter((u) => u === "sfu-b.test:443").length >= 2);
    await cli.leave();
  });

  it("PiccoloPeer defaults statsIntervalMs to 1000, dtx to true, sheds trailing QST1 tracks to 600B, clears rxStats on rejoin, and skips stats loop when closed", async () => {
    const { connector, links } = makeConnector((_target, link, idx) => {
      link.onSend = (f) => {
        if (f[0] === 0x10) {
          link.pushServerEvent({
            type: "attached",
            attached: {
              sessionId: idx === 0 ? "s-peer-1" : "s-peer-2",
              resumeToken: new Uint8Array([idx + 1]),
              resumeTtlSeconds: 60,
              selfParticipantId: 1,
              epoch: idx + 1,
              startedAtUnix: 1,
              e2eeEnabled: false,
            },
          });
        }
      };
    });
    const peer = new PiccoloPeer({
      url: "sfu-a.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      reconnectBackoffMs: 5,
    });
    assert.equal((peer as unknown as { statsIntervalMs: number }).statsIntervalMs, 1_000);
    await peer.join();

    // publishAudio() defaults dtx to true.
    const track = await peer.publishAudio();
    assert.equal(track.encodings[0]!.dtx, true);

    // Populate 16 tracks with huge uint32 varints (8 bytes each -> > 600 B total) and confirm shedding fits in MAX_STATS_FRAME.
    for (let i = 1; i <= 16; i++) {
      peer.recordRxStats({
        trackId: 0xf000_0000 + i,
        sourceEpoch: 0xe000_0000 + i,
        playedMs: 0xd000_0000 + i,
        concealedMs: 0xc000_0000 + i,
        underruns: 0xb000_0000 + i,
        bufferMs: 0xa000_0000 + i,
        packetsLost: 0x9000_0000 + i,
        packetsRecovered: 0x8000_0000 + i,
      });
    }
    const report = peer.sendStatsNow();
    assert.ok(report.tracks.length > 0 && report.tracks.length < 16);
    const frame = links[0]!.sentStats.at(-1)!;
    assert.ok(frame.length <= MAX_STATS_FRAME);
    assert.equal(decodeStatsReport(frame).tracks.length, report.tracks.length);

    // Cold rejoin with a new sessionId clears stale rxStats.
    links[0]!.pushServerEvent({ type: "close", code: CloseCode.ResumeExpired });
    const deadline = Date.now() + 1_000;
    while (peer.sessionId !== "s-peer-2" && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 10));
    }
    assert.equal(peer.sessionId, "s-peer-2");
    assert.equal(peer.sendStatsNow().tracks.length, 0);
    await peer.leave();

    // Closed client must not start stats timer.
    const closedPeer = new PiccoloPeer({
      url: "sfu-a.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
    });
    closedPeer.close();
    (closedPeer as unknown as { startStatsLoop(): void }).startStatsLoop();
    assert.equal((closedPeer as unknown as { statsTimer: unknown }).statsTimer, undefined);
  });

  it("couples RED depth with recommendedBitrateBps and onTargetBitrate in PiccoloPeer", async (t) => {
    const links: MockLink[] = [];
    const connector: Connector = {
      async connect(): Promise<TransportLink> {
        const link = new MockLink(TransportKind.Quic);
        links.push(link);
        link.onSend = (f) => {
          if (f[0] === 0x10) {
            link.pushServerEvent({
              type: "attached",
              attached: {
                sessionId: "s-bwe",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 1,
                epoch: 1,
                startedAtUnix: 1,
                e2eeEnabled: false,
              },
            });
          }
        };
        return link;
      },
    };
    const targets: number[] = [];
    const peer = new PiccoloPeer({
      url: "sfu.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      statsIntervalMs: 0,
      audioSsrc: 0x3333_4444,
      audioBitrateBps: 32_000,
      onTargetBitrate: (bps) => targets.push(bps),
    });
    await peer.join();
    await peer.publishAudio();

    assert.equal(peer.recommendedBitrateBps, 32_000);
    assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 1, 2])), true);
    assert.deepEqual(targets, []);

    // Inject RTCP RR with fraction_lost=26 -> AdaptiveRed depth 3 -> coupled Opus bitrate 16000 bps.
    const rr = new Uint8Array(32);
    const dv = new DataView(rr.buffer);
    rr[0] = 0x81;
    rr[1] = 201;
    dv.setUint16(2, 7, false);
    dv.setUint32(4, 0x9999, false);
    dv.setUint32(8, 0x3333_4444, false);
    rr[12] = 26;
    links[0]!.onRTCP?.(rr);

    assert.equal(peer.recommendedBitrateBps, 16_000);
    assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 3, 4])), true);
    assert.deepEqual(targets, [16_000]);

    const pkt2 = parseRtpPacket(links[0]!.sentRTP[1]!);
    assert.equal(pkt2.payloadType, RED_PAYLOAD_TYPE);
    const blocks = unpackRedPacket(links[0]!.sentRTP[1]!, 111);
    assert.ok(blocks && blocks.length === 2);
    assert.deepEqual(blocks[0]!.payload, new Uint8Array([0xf8, 1, 2]));
    assert.deepEqual(blocks[1]!.payload, new Uint8Array([0xf8, 3, 4]));
    let now = 1000;
    t.mock.method(performance, "now", () => now);
    await peer.publishAudio({ ssrc: 0x3333_4445 });
    assert.equal(peer.recommendedBitrateBps, 32_000);
    dv.setUint32(8, 0x3333_4445);
    rr[12] = 0;
    for (const delay of [20, 400]) {
      peer.sendAudioFrame(Uint8Array.of(0xf8, 1));
      const sr = links[0]!.sentRTCP.at(-1)!;
      assert.equal(sr[1], 200);
      rr.set(sr.subarray(10, 14), 24);
      now += delay;
      links[0]!.onRTCP?.(rr);
      now += 500;
    }
    assert.equal(peer.recommendedBitrateBps, 20_000);
    await peer.leave();
  });

  it("keeps a separate RTT baseline per listener and lets the slowest one pick RED depth", async (t) => {
    const links: MockLink[] = [];
    const connector: Connector = {
      async connect(): Promise<TransportLink> {
        const link = new MockLink(TransportKind.Quic);
        links.push(link);
        link.onSend = (f) => {
          if (f[0] === 0x10) {
            link.pushServerEvent({
              type: "attached",
              attached: {
                sessionId: "s-two",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 1,
                epoch: 1,
                startedAtUnix: 1,
                e2eeEnabled: false,
              },
            });
          }
        };
        return link;
      },
    };
    const peer = new PiccoloPeer({
      url: "sfu.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      statsIntervalMs: 0,
      audioSsrc: 0x3333_4444,
      audioBitrateBps: 32_000,
    });
    let now = 1_000;
    t.mock.method(performance, "now", () => now);
    await peer.join();
    await peer.publishAudio();
    const rr = new Uint8Array(32);
    const dv = new DataView(rr.buffer);
    rr[0] = 0x81;
    rr[1] = 201;
    dv.setUint16(2, 7, false);
    dv.setUint32(8, 0x3333_4444, false);
    const redBlocks = (): number => {
      peer.sendAudioFrame(Uint8Array.of(0xf8, 1, 2));
      const pkt = links[0]!.sentRTP.at(-1)!;
      return parseRtpPacket(pkt).payloadType === RED_PAYLOAD_TYPE
        ? unpackRedPacket(pkt, 111)!.length - 1
        : 0;
    };
    const report = (listener: number, rttMs: number, lost: number): void => {
      now += 1_000;
      peer.sendAudioFrame(Uint8Array.of(0xf8, 1, 2));
      rr.set(links[0]!.sentRTCP.at(-1)!.subarray(10, 14), 24);
      dv.setUint32(4, listener, false);
      rr[12] = lost;
      now += rttMs;
      links[0]!.onRTCP?.(rr);
    };
    for (let i = 0; i < 6; i++) {
      report(0x9001, 20, 0);
      report(0x9002, 250, 0);
    }
    assert.equal(peer.recommendedBitrateBps, 32_000);
    assert.equal(redBlocks(), 1);
    report(0x9001, 20, 3);
    assert.equal(redBlocks(), 2);
    // Once the distant listener stops reporting past RTT_WINDOW_MS, nearby loss stays at depth 1.
    now += 10_000;
    report(0x9001, 20, 3);
    assert.equal(redBlocks(), 1);
    await peer.leave();
  });

  it("falls back from RED to primary on send refusal without escalating RED", async () => {
    const links: MockLink[] = [];
    const connector: Connector = {
      async connect(): Promise<TransportLink> {
        const link = new MockLink(TransportKind.Quic);
        links.push(link);
        link.onSend = (f) => {
          if (f[0] === 0x10) {
            link.pushServerEvent({
              type: "attached",
              attached: {
                sessionId: "s-fb-red",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 1,
                epoch: 1,
                startedAtUnix: 1,
                e2eeEnabled: false,
              },
            });
          }
        };
        return link;
      },
    };
    const peer = new PiccoloPeer({
      url: "sfu.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      statsIntervalMs: 0,
      audioSsrc: 0x4444_5555,
      audioBitrateBps: 32_000,
    });
    await peer.join();
    await peer.publishAudio();

    // Clean link: repeated send refusals must record uplinkDrops without escalating RED.
    links[0]!.onSendRTP = () => false;
    for (let i = 0; i < 4; i++) {
      assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 1, i])), false);
    }
    assert.equal(peer.sendStatsNow().health?.uplinkDrops, 4);
    assert.equal(peer.recommendedBitrateBps, 32_000);

    // Raise RED to depth 1 via RR (fraction_lost=12 -> 24000 bps).
    const rr = new Uint8Array(32);
    const dv = new DataView(rr.buffer);
    rr[0] = 0x81;
    rr[1] = 201;
    dv.setUint16(2, 7, false);
    dv.setUint32(4, 0x9999, false);
    dv.setUint32(8, 0x4444_5555, false);
    rr[12] = 12;
    links[0]!.onRTCP?.(rr);
    assert.equal(peer.recommendedBitrateBps, 24_000);

    // Refuse only RED packets: PiccoloPeer must fall back to primary Opus without dropping or escalating.
    let redRefused = 0;
    links[0]!.onSendRTP = (pkt) => {
      if (parseRtpPacket(pkt).payloadType === RED_PAYLOAD_TYPE) {
        redRefused++;
        return false;
      }
      return true;
    };
    assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 0xaa, 0xbb])), true);
    assert.equal(redRefused, 1);
    const fallbackPkt = parseRtpPacket(links[0]!.sentRTP.at(-1)!);
    assert.equal(fallbackPkt.payloadType, 111);
    assert.deepEqual(fallbackPkt.payload, new Uint8Array([0xf8, 0xaa, 0xbb]));
    assert.equal(peer.sendStatsNow().health?.uplinkDrops, 4);
    assert.equal(peer.recommendedBitrateBps, 24_000);
    await peer.leave();
  });

  it("deduplicates repeated NACKs per sequence via RtxHistory.markNacked in PiccoloPeer", async (t) => {
    const links: MockLink[] = [];
    const connector: Connector = {
      async connect(): Promise<TransportLink> {
        const link = new MockLink(TransportKind.Quic);
        links.push(link);
        link.onSend = (f) => {
          if (f[0] === 0x10) {
            link.pushServerEvent({
              type: "attached",
              attached: {
                sessionId: "s-nack-dedup",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 1,
                epoch: 1,
                startedAtUnix: 1,
                e2eeEnabled: false,
              },
            });
          }
        };
        return link;
      },
    };
    const peer = new PiccoloPeer({
      url: "sfu.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      statsIntervalMs: 0,
      audioSsrc: 0x5555_6666,
      audioBitrateBps: 32_000,
    });
    let now = 5_000;
    t.mock.method(performance, "now", () => now);
    await peer.join();
    await peer.publishAudio();

    assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 0x11, 0x22])), true);
    const seq1 = parseRtpPacket(links[0]!.sentRTP[0]!).sequenceNumber;

    // Unknown seq must not escalate RED.
    links[0]!.onRTCP?.(encodeNackCompound(0x9999, 0x5555_6666, [(seq1 + 50) & 0xffff]));
    assert.equal(peer.recommendedBitrateBps, 32_000);

    // Repeating NACK for the same seq stays at RED depth 1 (24000 bps) and enforces >=40ms RTX cooldown.
    const nack1 = encodeNackCompound(0x9999, 0x5555_6666, [seq1]);
    for (let i = 0; i < 4; i++) {
      links[0]!.onRTCP?.(nack1);
    }
    assert.equal(peer.recommendedBitrateBps, 24_000);
    assert.equal(links[0]!.sentRTP.length, 2);
    const rtxPkt = parseRtpPacket(links[0]!.sentRTP[1]!);
    assert.equal(rtxPkt.payloadType, RTX_PAYLOAD_TYPE);
    assert.equal(rtxPkt.ssrc, peer.audioRtxSsrc);
    const unwrapped = unwrapRtxPacket(links[0]!.sentRTP[1]!, 0x5555_6666, 111);
    assert.ok(unwrapped);
    assert.equal(unwrapped.origSeq, seq1);
    assert.deepEqual(unwrapped.payload, new Uint8Array([0xf8, 0x11, 0x22]));

    // After 40ms cooldown expires, RTX may resend once.
    now += 40;
    links[0]!.onRTCP?.(nack1);
    assert.equal(links[0]!.sentRTP.length, 3);

    // NACKing a second distinct seq escalates RED to depth 2 (20000 bps).
    assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 0x22, 0x33])), true);
    const seq2 = (seq1 + 1) & 0xffff;
    links[0]!.onRTCP?.(encodeNackCompound(0x9999, 0x5555_6666, [seq2]));
    assert.equal(peer.recommendedBitrateBps, 20_000);
    await peer.leave();
  });

  it("keeps local mute when server publishOptions reports paused false", async () => {
    const links: MockLink[] = [];
    const connector: Connector = {
      async connect(): Promise<TransportLink> {
        const link = new MockLink(TransportKind.Quic);
        links.push(link);
        link.onSend = (f) => {
          if (f[0] === 0x10) {
            link.pushServerEvent({
              type: "attached",
              attached: {
                sessionId: "sess-mute",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 2,
                epoch: 1,
                startedAtUnix: 10,
                e2eeEnabled: false,
              },
            });
          }
        };
        return link;
      },
    };
    const peer = new PiccoloPeer({ url: "sfu.test:443", callCid: "c", connector, tokens: () => "t", statsIntervalMs: 0 });
    await peer.join();
    try {
      const pub = await peer.publishAudio();
      await peer.setMuted(true);
      assert.equal(peer.isMuted, true);

      const baseOpt = {
        trackId: pub.trackId,
        trackType: TrackType.Audio,
        codec: CodecId.Opus,
        maxBitrateBps: 0,
        maxWidth: 0,
        maxHeight: 0,
        maxFps: 0,
        layers: [],
        audioBitrates: [],
        degradationPreference: 0,
      };
      links[0]!.pushServerEvent({
        type: "session_update",
        sessionUpdate: {
          publishOptions: [{ ...baseOpt, paused: false }],
          remoteMutes: [],
        },
      });
      assert.equal(peer.isMuted, true);
      assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 0x33])), false);

      // Server pause still gates sending even when locally unmuted.
      await peer.setMuted(false);
      links[0]!.pushServerEvent({
        type: "session_update",
        sessionUpdate: {
          publishOptions: [{ ...baseOpt, paused: true }],
          remoteMutes: [],
        },
      });
      assert.equal(peer.isMuted, true);
      assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 0x44])), false);
    } finally {
      await peer.leave();
    }
  });

  it("suppresses repeated 1-byte DTX frames, ignores outage gaps, defers bad RTCP, and rotates QST1 tracks", async () => {
    const links: MockLink[] = [];
    const connector: Connector = {
      async connect(): Promise<TransportLink> {
        const link = new MockLink(TransportKind.Quic);
        links.push(link);
        link.onSend = (f) => {
          if (f[0] === 0x10) {
            link.pushServerEvent({
              type: "attached",
              attached: {
                sessionId: "s-peer-parity",
                resumeToken: new Uint8Array([1]),
                resumeTtlSeconds: 60,
                selfParticipantId: 1,
                epoch: 1,
                startedAtUnix: 1,
                e2eeEnabled: false,
              },
            });
          }
        };
        return link;
      },
    };
    const peer = new PiccoloPeer({
      url: "sfu.test:443",
      callCid: "c",
      connector,
      tokens: () => "t",
      statsIntervalMs: 0,
      audioSsrc: 0x7777_8888,
      audioBitrateBps: 32_000,
    });
    try {
      await peer.join();
      await peer.publishAudio();

      // First 1-byte DTX frame sends; repeated 1-byte DTX frame is suppressed and advances timestamp.
      assert.equal(peer.sendAudioFrame(Uint8Array.of(0xf8)), true);
      assert.equal(peer.sendAudioFrame(Uint8Array.of(0xf8)), false);
      assert.equal(links[0]!.sentRTP.length, 1);
      const dtxPkt = parseRtpPacket(links[0]!.sentRTP[0]!);
      assert.equal(peer.sendAudioFrame(new Uint8Array([0xf8, 0xaa, 0xbb])), true);
      const afterDtx = parseRtpPacket(links[0]!.sentRTP[1]!);
      assert.equal(afterDtx.marker, true);
      assert.equal((afterDtx.timestamp - dtxPkt.timestamp) >>> 0, 960 * 2);

      // Malformed compound (valid RR with loss + bad trailing SDES) must NOT mutate RED/BWE.
      const badCompound = new Uint8Array(36);
      const bdv = new DataView(badCompound.buffer);
      badCompound[0] = 0x81;
      badCompound[1] = 201;
      bdv.setUint16(2, 7, false);
      bdv.setUint32(4, 0x9999, false);
      bdv.setUint32(8, 0x7777_8888, false);
      badCompound[12] = 40;
      // Malformed trailing sub-packet (version 0).
      badCompound[32] = 0x00;
      badCompound[33] = 202;
      links[0]!.onRTCP?.(badCompound);
      assert.equal(peer.recommendedBitrateBps, 32_000);

      // Valid RR baseline followed by cumulative_lost jump >= 64 (outage_gap) must NOT escalate RED.
      const rr = new Uint8Array(32);
      const dv = new DataView(rr.buffer);
      rr[0] = 0x81;
      rr[1] = 201;
      dv.setUint16(2, 7, false);
      dv.setUint32(4, 0x9999, false);
      dv.setUint32(8, 0x7777_8888, false);
      rr[12] = 0;
      rr[15] = 0;
      links[0]!.onRTCP?.(rr);
      rr[12] = 120;
      rr[15] = 70;
      links[0]!.onRTCP?.(rr);
      assert.equal(peer.recommendedBitrateBps, 32_000);

      // QST1 report selection rotates across >16 active tracks so track 17+ are reported.
      for (let id = 1; id <= 20; id++) {
        peer.recordRxStats({
          trackId: id,
          sourceEpoch: 1,
          playedMs: 100,
          concealedMs: 0,
          underruns: 0,
          bufferMs: 40,
          packetsLost: 0,
          packetsRecovered: 0,
        });
      }
      const r1 = peer.sendStatsNow(false);
      const r2 = peer.sendStatsNow(false);
      const seen = new Set([...r1.tracks, ...r2.tracks].map((tr) => tr.trackId));
      assert.equal(seen.size, 20);
    } finally {
      await peer.leave();
    }
  });
});
