# Piccolo Wire Protocol & Architecture (`stream.video.sfu.piccolo`)

This document specifies the wire protocol, transport channels, media redundancy, client lifecycle, and security invariants implemented across Rust (`crates/media-signal`), Go (`go/piccolo`, `go/quicmedia`), TypeScript (`ts/`), iOS (`ios/PiccoloRTC`), and Android (`android/piccolo`).

The canonical protobuf schema lives at [go/piccolopb/piccolo.proto](../../go/piccolopb/piccolo.proto).

## Rust Core Layout

| Feature / Module | What it contains |
|---|---|
| `--no-default-features` (`#![no_std]` + `alloc`) | `proto.rs` (single-pass hand-coded proto3 codec), `wire.rs` (LEB128 stream framing + strict 1-byte flow helpers), `state.rs` (`CallStateStore`), `fsm.rs` (`ClientState`), `policy.rs` (target parser, migrate URL guard, subscription tracker), `engine.rs` (sans-IO `SignalEngine`) |
| `transport` (default) | `transport.rs` (`ReliableReader`/`ReliableWriter`, `EphemeralSender`/`EphemeralReceiver`, `QuicMediaConn`, `dial_quic`/`dial_tcp`/`dial_ws`, `DefaultConnector`), `client.rs` (`Client`, `Listener`, `TokenProvider`) |
| `crates/media-signal-ffi` | `#![no_std]` C ABI v1 (`include/qa_signal.h`) wrapping `SignalEngine` for iOS |

`media-signal` has zero dependency on Opus or platform audio stacks. On iOS, `PiccoloRTC` links `QuicAudioSignalCore` (codec-free) alongside `PiccoloOpusCore` (plain `libopus 1.6.1`, float + NEON, `-Oz`, zero neural weights). On Android, `media-android` links `media-codec-opus` with `default-features = false`.

## Universal 1-Byte Wire Frame Registry

There is **no outer `SfuRequest` / `SfuEvent` protobuf envelope** on the wire. Every frame begins with a universal 1-byte type tag followed by either a flat proto3 message or raw binary payload.

| Tag | Name | Direction | Payload |
|---|---|---|---|
| `0x00` | `FrameRTP` | bidi | Raw RTP or RFC 2198 RED packet |
| `0x01` | `FrameRTCP` | bidi | Raw compound RTCP |
| `0x02` | `FrameStats` | bidi | Compact binary `QST1` stats report |
| `0x03` | `FrameEphemeral` | bidi | Raw `[u8 name_len][utf8 name (1..64)][data <= 1,100 B]` (no chunking) |
| `0x10` | `FrameAttach` | C → S | Proto3 `Attach` (`Join` or `Resume`) |
| `0x11` | `FramePublish` | C → S | Proto3 `Publish` |
| `0x12` | `FrameSubscribe` | C → S | Proto3 `Subscribe` |
| `0x13` | `FrameClientClose` | C → S | Proto3 `Close` |
| `0x14` | `FrameClientEvent` | C → S | Raw reliable `CustomEvent`: `[u8 name_len][utf8 name][data]` |
| `0x15` | `FrameClientRtc` | C → S | *Reserved in `piccolo.proto`* (hybrid WebRTC; unused by QUIC-native audio SDKs) |
| `0x16` | `FramePing` | C → S | *Reserved in `piccolo.proto`* (keepalive ping) |
| `0x20` | `FrameAttached` | S → C | Proto3 `Attached` |
| `0x21` | `FrameCallState` | S → C | Proto3 `CallState` (snapshot or delta chunk) |
| `0x22` | `FrameSessionUpdate` | S → C | Proto3 `SessionUpdate` |
| `0x23` | `FrameMigrate` | S → C | Proto3 `Migrate` |
| `0x24` | `FrameServerClose` | S → C | Proto3 `Close` |
| `0x25` | `FrameServerEvent` | S → C | Raw reliable `CustomEvent`: `[u8 name_len][utf8 name][data]` |
| `0x26` | `FrameServerRtc` | S → C | *Reserved in `piccolo.proto`* (hybrid WebRTC; unused by QUIC-native audio SDKs) |
| `0x27` | `FramePong` | S → C | *Reserved in `piccolo.proto`* (keepalive pong) |
| `0x30` | `FrameFragment` | bidi (TCP/WSS only) | `[u32 BE msg_id != 0][u8 chunk_idx 0..64][u8 flags (bit0=more)][<= 4 KiB]` |

**Direction safety:** Servers reject `0x2x` frames received from clients; clients reject `0x1x` frames received from servers.

## Transport Channels & Framing

| Channel | Transport | Wire framing | Delivery & bounds |
|---|---|---|---|
| Control stream | QUIC stream 0 (`ALPN: stream-sfu-v2`) | `[uvarint len][type][payload]` (`1..=64 KiB`) | Reliable, ordered; signaling frames only (`0x10..0x25`) |
| Control + tunnel | TLS/TCP (`ALPN: stream-sfu-v2`) | `[uvarint len][type][payload]` (`1..=64 KiB`) | Reliable, ordered; signaling (`>= 0x08`) prioritized over media (`< 0x08`) |
| Control + tunnel | WSS (`ALPN: http/1.1`, `/signal/v2`) | 1 binary WS message = `[type][payload]` (`<= 64 KiB`) | Reliable, ordered; signaling prioritized over media |
| Media datagrams | QUIC datagram | Strict 1-byte flow ID (`0x00..0x03`) + payload | Unreliable; multi-byte QUIC varints are rejected |
| Media tunnel | TLS/TCP or WSS | Same frame tag `0x00..0x03` + payload | `1,400 B` payload cap; 64-slot non-blocking media write queue |
| Large `CustomEvent` | QUIC uni-stream | `[type][payload → FIN]` | `<= 256 KiB + 128 B`; priority `-1` (`quinn`) / `0.5` (`NWConnection`), max 16 concurrent, 10 s timeout |
| Large `CustomEvent` | TCP/WSS `0x30 FrameFragment` | 6-byte header + chunk (`<= 4 KiB`) | Never nested; rejected on QUIC Stream 0; max 65 chunks, 4 concurrent, 512 KiB buffered/link |

Reliable `CustomEvent`s carry a `1..=64` byte UTF-8 name and up to `256 KiB` of data: payloads `<= 4 KiB` ride directly on Stream 0; larger payloads use QUIC unidirectional streams or `0x30` fragments on TCP/WSS.

### TLS & Dial Strategy

- `dial_quic`, `dial_tcp`, and `dial_ws` enforce **TLS 1.3**, disable 0-RTT early data, and require explicit trust anchors (`Arc<rustls::RootCertStore>`, `SecCertificate`, `caPem`, or `tls.Config.RootCAs`). No insecure skip-verify mode exists.
- `DefaultConnector` tries **QUIC → TLS/TCP → WSS** using budget splitting (`split_budget(deadline, 3, 2s)` for QUIC, `split_budget(deadline, 2, 2s)` for TLS/TCP, and the remaining connect deadline for WSS).

## Media Plane, Redundancy & `QST1` Stats

- **Codec defaults:** Opus `PT 111`, `48 kHz` mono, `32 kbps` VOIP, `fmtp: minptime=10;useinbandfec=1`, DTX on.
- **RFC 2198 RED (`PT 63`):** Up to 2 redundant prior frames (`n-2`, `n-1`) packed over datagram transports (QUIC); automatically skipped on TCP/WSS fallback. Receivers handle `0..=3` redundant blocks out of the box even in listener-only mode.
- **RFC 4588 RTX (`PT 112`):** Distinct `rtx_ssrc != ssrc`, 64-slot primary TX history ring, and Generic NACK responder. Inbound RTX is always unwrapped and deduplicated against the primary sequence space.
- **Loss & jitter adaptation:** iOS and Android adapt Opus LBRR in-band FEC from RTCP RR `fraction_lost`. `crates/media-base` implements a zero-alloc steady-state jitter buffer (`jitter_alloc`) with a NetEQ-style `DelayEstimator`, reorder optimizer, and RTT-informed loss floor that decays back to `0` on clean networks.
- **`QST1` (`0x02` `FrameStats`):** Compact binary audio playout report carrying `seq`, flags (`FINAL = 0x01`, `HAS_EXT = 0x02`), up to `16` per-track records (`track_id`, `source_epoch`, `played_ms`, `concealed_ms`, `underruns`, `buffer_ms`, `packets_lost`, `packets_recovered`), and optional `EXT_AUDIO_HEALTH` TLV (`max_glitch_ms`, `uplink_drops`). Maximum wire size is `600 B` in Rust/Go (`MAX_STATS_FRAME` in `ts/src/types.ts` currently allows up to `1200 B` on receive).

## Single `MediaSink` Ownership & Routing

`Client::set_media_sink(Option<Arc<dyn MediaSink>>)` (and Go's `SetMediaSink(quicmedia.Sink)`) stores **one sink at a time** — installing a new sink replaces the previous one.

- `on_rtp` and `on_rtcp` pass borrowed slices straight from the receive loop with zero extra copies.
- `Client` consumes `0x03` (`FrameEphemeral`) internally (`Listener::on_custom_event`) and forwards flows `0x00..0x02` to the installed `MediaSink`.
- `resolve_ssrc(ssrc)` / `resolve_ssrc_media(ssrc, pt)` returns `TrackRoute` / `ResolvedMediaRoute` backed by a sorted `Vec` synced atomically with `CallStateStore::apply` and `SessionUpdate.inbound_tracks` — zero-alloc multi-track demuxing.
- `SessionUpdate.inbound_tracks` (`is_snapshot`, `tracks`, `removed_receiver_ids`) syncs subscriber-scoped receiver slots (`InboundTrack`). Non-zero inbound SSRCs take precedence over `CallState` publisher SSRCs.
- `QuicMediaConn::set_sink(sink, generation)` rejects stale generations so a superseded link cannot clobber a newer sink during handover or reconnect.

## Client Lifecycle & State Invariants

- **6-state FSM (`ClientState`):** `Idle` → `Connecting` → `Attached` ↔ `Handover` → `Reconnecting` → `Closed`.
- **Callback ordering:** `install_link` delivers `on_attached` and initial `on_session_update` before spawning `read_loop`, so listeners never see `CallState` ahead of `on_attached`. Re-entrant `leave()` or replacement cleans up both links without spawning zombie readers.
- **Drop-safe join:** `JoinGuard` transitions `Connecting` → `Closed` if `join()` is cancelled or dropped before committing to `Attached`.
- **`CallStateStore`:** Atomic multi-chunk commit (`chunk_index == 0` resets partial buffer; `MAX_PENDING_CHUNKS = 256`; `MAX_TRACKED_PARTICIPANTS = 10_000`). Backed by a sorted `Vec` (`O(log N)` lookup, `O(1)` ordered append) to avoid `BTreeMap` code bloat in `#![no_std]`. Omitting `tracks` / `metadata` / `pins` preserves stored values; empty wrappers clear them. Epoch change wipes state and re-sends declarative `Subscribe`.
- **`CloseCode` policy:**
  - `Drain` and `Unavailable` retry with exponential backoff.
  - `CallFull` is **terminal on initial `Join`** (no established session) and retries with backoff after attach.
  - `ResumeExpired` and `Unauthorized` fetch a fresh token and cold `Join` (subject to cross-host policy below).
  - Everything else (including unknown codes) is terminal.
- **Graceful `leave`:** Sends optional `QST1` `FINAL`, sends `Close(LEAVE)`, waits up to `200 ms` for peer close, shuts down tasks, and invokes `on_closed` once.
- **Bounded buffers:** Steady-state `send_req` reuses `LinkTx::tx_buf` (shrunk above `8 KiB`), `VarintFrameReader` shrinks above `16 KiB`, and `CallStateStore` resets `pend_chunks` above `16` entries.

## Hitless Migration & Cross-Host Security

Planned server-to-server moves (`Migrate`) run make-before-break with a bounded overlap window:

1. **Pre-warm target SFU:** The coordinator picks target node(s) matching the client's transport (`wss://.../signal/v2` for WSS, `host:port` for QUIC/TCP) and `StreamReplicator` pre-warms remote speaker forwarding before emitting `Migrate`. On drain, subscribers move before publishers (`15 ms` head start).
2. **Parallel `Attach(Resume, gen + 1)`:** The incumbent link stays active while dialing the target. Failure or timeout rolls back cleanly to the live incumbent link.
3. **`200 ms` overlap & dedup:** Default overlap is `200 ms` (capped at `500 ms`; `0` disables).
   - **Downlink:** Both SFUs forward RTP during overlap; clients keep existing Opus decoders keyed by stable publisher `session_id` and deduplicate overlap packets.
   - **Uplink:** Clients switch primary send to the new link immediately and bicast the first `8` packets (`~160 ms`) to the draining link; the SFU deduplicates uplink RTP with a 12-byte 64-bit sliding bitmap (`RTPSeqDedup`).
4. **Retire & fence:** After overlap expires (or earlier on `Close(REPLACED)`), the old link closes and the monotonic `generation` fence drops stale frames. Abrupt crashes fall back to Opus in-band FEC + PLC until `Resume` reattaches.

### Cross-Host Migrate Security

- **Same-host default:** `same_host()` blocks cross-host `Migrate` targets unless explicitly permitted (`allow_cross_host_migrate` / `migrate_policy` in Rust & iOS, `AllowMigrate` in Go, `allowMigrate` in TS).
- **No plaintext downgrade:** Migrating from `wss://` or `host:port` to `ws://` is unconditionally rejected.
- **No credential exfiltration:** On `RESUME_EXPIRED` or `UNAUTHORIZED`, clients refuse to mint or send a fresh JWT to an unapproved cross-host migrate target.

## Measured ARM64 iOS Size

| Artifact | `.a` on disk (`ios-arm64`) | gzipped | ARM64 `__TEXT,__text` | Exported symbols |
|---|---:|---:|---:|---|
| `ios/QuicAudioSignalCore.xcframework` | 228,832 B (223.5 KiB) | 102,319 B (99.9 KiB) | 117,600 B (114.8 KiB) | 46 (`_qa_signal_*` only) |
| `ios/PiccoloOpusCore.xcframework` | 353,480 B (345.2 KiB) | 192,941 B (188.4 KiB) | 198,116 B (193.5 KiB) | 11 (`_qa_opus_*` only) |

Crash debuggability is preserved: no `-Zlocation-detail=none`, `-Zfmt-debug=none`, or `panic=immediate-abort`. Shared helpers are outlined (`#[inline(never)]`) to shrink code size and keep stack traces readable; ship stripped binaries with archived dSYMs.

## Verification

- `./.agents/skills/rust/scripts/verify-rust.sh fast` (`fmt`, `media-signal --no-default-features`, workspace clippy/tests, `media-base --features tsm`, `jitter_alloc`)
- `./.agents/skills/rust/scripts/verify-rust.sh miri` (`media-rtp`, `media-base`, `media-signal-ffi`, `media-protocol`)
- `./tools/test-sanitizers.sh` (strict C11 pedantic headers, ASan/UBSan, TSan)
- `./tools/test-android-jni.sh` (Kotlin SDK + `libpiccolo` under `java -Xcheck:jni`)
- `xcodebuild test -scheme PiccoloRTC ...` (iOS XCTest loopback, Opus, jitter buffer, QST1, `NetworkWatcher`)
- `cd ts && npm test` (proto3 goldens, wire framing, RTP/QST1, hitless handover, `PiccoloCall`)
- `cd go && go test -race -count=1 ./...` and `cd examples/showcase/sfu && go test -race -count=1 ./...`
