import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { parseConnectorTarget, sameHost } from "../src/policy.ts";
import { ClientState, CodecId, TrackType, TransportKind, TransportMode } from "../src/types.ts";
import { loadCoreWasm, WasmSignalEngine } from "../src/wasm-core.ts";
import { encodeEvent, GoAwayReason } from "./helpers/proto.ts";

describe("policy & WasmSignalEngine state", () => {
  it("parses targets strictly and blocks ws:// migrate downgrades via WasmSignalEngine", async () => {
    assert.deepEqual(parseConnectorTarget("sfu.example.com:443"), {
      hostPort: "sfu.example.com:443",
      host: "sfu.example.com",
      wsUrl: "wss://sfu.example.com:443/signal/v2",
      httpsUrl: "https://sfu.example.com:443/signal/v2",
      wsOnly: false,
    });
    assert.equal(parseConnectorTarget("[::1]:14543").host, "::1");
    assert.equal(sameHost("sfu-a.local:443", "wss://SFU-A.LOCAL:8443/signal/v2"), true);
    assert.throws(() => parseConnectorTarget("wss://user:pass@sfu.example.com/signal/v2"));
    assert.throws(() => parseConnectorTarget("http://sfu.example.com"));
    for (const bad of [
      "sfu.example.com?foo=1:443",
      "sfu.example.com#frag:443",
      "sfu.example.com\\path:443",
      "sfu.example.com%2f:443",
      "bad_host.example.com:443",
      "..:443",
      ".example.com:443",
      "a..b.example.com:443",
      "::1:443",
      "[::1:443",
      "::1]:443",
      "[not-ipv6]:443",
    ]) {
      assert.throws(() => parseConnectorTarget(bad), `expected reject for "${bad}"`);
    }

    const ex = await loadCoreWasm();
    const eng = new WasmSignalEngine(ex, {
      url: "wss://sfu-a.example.com/signal/v2",
      callCid: "default:mig",
      transportMode: TransportMode.Ws,
      includeMetadata: true,
      allowCrossHostMigrate: true,
      hasTokenProvider: false,
      wantsStateSnapshots: true,
      wantsStateDeltas: false,
      reconnectBackoffMs: 100,
      maxBackoffMs: 1000,
      maxRetries: 1,
      attachTimeoutMs: 5000,
      tokenTimeoutMs: 5000,
      handoverOverlapMs: 200,
      codecs: [CodecId.Opus],
    });
    try {
      assert.equal(eng.join(new Uint8Array([1, 2]), 0), 0);
      const dial = eng.pollCommand();
      assert.equal(dial?.kind, "dial");
      eng.onLinkConnectedWithTransport(dial.linkId, TransportKind.Ws, 10);
      while (eng.pollCommand()) {
        // drain attach
      }
      eng.onLinkMessage(
        dial.linkId,
        encodeEvent({
          type: "attached",
          attached: {
            sessionId: "s-mig",
            resumeToken: new Uint8Array([9]),
            resumeTtlSeconds: 60,
            selfParticipantId: 1,
            epoch: 1,
            startedAtUnix: 1,
            e2eeEnabled: false,
          },
        }),
        20,
      );
      while (eng.pollEvent()) {
        // drain attached
      }
      eng.onLinkMessage(
        dial.linkId,
        encodeEvent({
          type: "migrate",
          migrate: {
            url: "ws://evil.example.com/signal/v2",
            resumeToken: new Uint8Array([7]),
            deadlineMs: 5000,
            reason: GoAwayReason.Rebalance,
          },
        }),
        30,
      );
      assert.equal(eng.pollCommand(), undefined, "plaintext ws:// downgrade must not dial");
      assert.equal(eng.state, ClientState.Attached);
    } finally {
      eng.dispose();
    }
  });

  it("commits multi-chunk snapshots atomically and resolves SSRC/session via WasmSignalEngine", async () => {
    const ex = await loadCoreWasm();
    const eng = new WasmSignalEngine(ex, {
      url: "wss://sfu.example.com/signal/v2",
      callCid: "default:state",
      transportMode: TransportMode.Ws,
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
      codecs: [CodecId.Opus],
    });
    try {
      assert.equal(eng.join(new Uint8Array([1, 2, 3]), 0), 0);
      const dial = eng.pollCommand();
      assert.equal(dial?.kind, "dial");
      eng.onLinkConnectedWithTransport(dial.linkId, TransportKind.Ws, 10);
      assert.equal(eng.pollCommand()?.kind, "send_stream");

      const attWire = encodeEvent({
        type: "attached",
        attached: {
          sessionId: "s1",
          resumeToken: new Uint8Array([9]),
          resumeTtlSeconds: 60,
          selfParticipantId: 1,
          epoch: 1,
          startedAtUnix: 1,
          e2eeEnabled: false,
        },
      });
      eng.onLinkMessage(dial.linkId, attWire, 20);
      assert.equal(eng.state, ClientState.Attached);
      while (eng.pollEvent()) {
        // drain attached events
      }

      // Chunk 0 (moreChunks: true) must NOT emit snapshot yet.
      eng.onLinkMessage(
        dial.linkId,
        encodeEvent({
          type: "call_state",
          callState: {
            epoch: 1,
            version: 10,
            isSnapshot: true,
            chunkIndex: 0,
            moreChunks: true,
            truncated: false,
            participantCount: { total: 2, anonymous: 0 },
            pins: [2],
            removedParticipantIds: [],
            participants: [
              {
                participantId: 2,
                backstage: false,
                userId: "alice",
                sessionId: "sess-a",
                tracks: [
                  {
                    trackId: 1,
                    trackType: TrackType.Audio,
                    encodings: [{ codec: CodecId.Opus, payloadType: 111, rtxPayloadType: 112, redPayloadType: 63 }],
                    layers: [{ ssrc: 0x1111_1111, rtxSsrc: 0x2222_2222 }],
                  },
                ],
              },
            ],
          },
        }),
        30,
      );
      assert.equal(eng.pollEvent(), undefined);

      // Chunk 1 commits atomically and exposes primary + RTX routes.
      eng.onLinkMessage(
        dial.linkId,
        encodeEvent({
          type: "call_state",
          callState: {
            epoch: 1,
            version: 10,
            isSnapshot: true,
            chunkIndex: 1,
            moreChunks: false,
            truncated: false,
            participantCount: { total: 2, anonymous: 0 },
            pins: [2],
            removedParticipantIds: [],
            participants: [
              {
                participantId: 3,
                backstage: false,
                userId: "bob",
                sessionId: "sess-b",
                tracks: [],
              },
            ],
          },
        }),
        40,
      );
      const ev = eng.pollEvent();
      assert.equal(ev?.kind, "json");
      assert.equal(ev.payload.type, "state_snapshot");
      assert.equal((ev.payload.participants as unknown[]).length, 2);
      const pri = eng.resolveSsrc(0x1111_1111, 111);
      assert.equal(pri?.participantId, 2);
      assert.equal(pri?.isRtx, false);
      const rtx = eng.resolveSsrc(0x2222_2222, 112);
      assert.equal(rtx?.participantId, 2);
      assert.equal(rtx?.isRtx, true);
      assert.equal(eng.resolveSsrc(0x1111_1111, 0), undefined);
      assert.equal(eng.resolveSsrcBasic(0x1111_1111)?.participantId, 2);
    } finally {
      eng.dispose();
    }
  });
});
