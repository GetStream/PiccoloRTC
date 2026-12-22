import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PiccoloClient } from "../src/client.ts";
import { PiccoloError } from "../src/errors.ts";
import { PiccoloPeer } from "../src/peer.ts";
import { decodeRequest, encodeEvent } from "../src/proto.ts";
import { decodeStatsReport } from "../src/qst1.ts";
import { encodeRtpPacket } from "../src/rtp.ts";
import {
  ClientState,
  CloseCode,
  CodecId,
  FRAME_CLIENT_EVENT,
  FRAME_FRAGMENT,
  FRAME_SERVER_EVENT,
  TrackType,
  TransportKind,
  type CallEvent,
  type Connector,
  type SfuEvent,
  type SfuRequest,
  type TransportLink,
} from "../src/types.ts";
import { decodeCustomEvent, encodeCustomEventFrame, WireFragmentAssembler } from "../src/wire.ts";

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
    this.sentRTP.push(packet.slice());
    return true;
  }

  sendRTCP(): boolean {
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
    assert.equal(cli.currentGeneration, 2);

    const resumeReq = decodeReq(links[1]!.sentFrames[0]!);
    assert.equal(resumeReq.type, "attach");
    assert.deepEqual(resumeReq.attach.activeTracks, []);
    assert.deepEqual(resumeReq.attach.resume?.token, new Uint8Array([42]));

    // Old link retired with Close(REPLACED).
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
});
