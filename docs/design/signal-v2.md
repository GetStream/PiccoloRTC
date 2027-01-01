# Piccolo Wire Protocol & Architecture (`stream.video.sfu.piccolo`)

This document specifies the wire protocol, transport channels, media redundancy, client lifecycle, and security invariants implemented across Rust (`crates/media-signal`), Go (`go/piccolo`, `go/quicmedia`), TypeScript (`ts/`), iOS (`ios/PiccoloRTC`), and Android (`android/piccolo`).

The canonical protobuf schema lives at [go/piccolopb/piccolo.proto](../../go/piccolopb/piccolo.proto).

## Rust Core Layout

- `--no-default-features` (`#![no_std]` + `alloc`): `proto.rs` (single-pass proto3 codec), `wire.rs` (LEB128 framing and strict 1-byte flow helpers), `state.rs` (`CallStateStore`), `fsm.rs` (`ClientState`), `policy.rs` (target parser, migrate URL guard, subscription tracker), and `engine.rs` (sans-IO `SignalEngine`).
- `transport` (default feature): `transport.rs` (`ReliableReader`/`ReliableWriter`, `EphemeralSender`/`EphemeralReceiver`, `QuicMediaConn`, `dial_quic`, `dial_tcp`, `dial_ws`, `DefaultConnector`) and `client.rs` (`Client`, `Listener`, `TokenProvider`).
- `crates/media-base/src/engine.rs`: shared `#![no_std]` + `alloc` sans-IO `MediaEngine` (RTP packetization, RFC 2198 RED, RFC 4588 RTX, RTCP SR/RR/NACK feedback and end-to-end RTT, RED-coupled `BitrateController`, NetEQ jitter buffering, mixing, RMS metering, and `QST1` counters) used across Rust, Android, and iOS.
- `crates/media-signal-ffi`: `#![no_std]` C ABI v2 (`include/qa_signal.h`) wrapping `SignalEngine` and `MediaEngine` (`QAMedia` / `qa_signal_media_*`) for iOS.

`media-signal` has zero dependency on Opus or platform audio stacks. On iOS, `PiccoloRTC` links `QuicAudioSignalCore` (codec-free, wrapping `SignalEngine` and `MediaEngine` over a caller-supplied codec vtable) alongside `PiccoloOpusCore` (plain `libopus 1.6.1`, float + NEON, `-Oz`, zero neural weights). `PiccoloAudio.swift` is thin Apple hardware glue (`AVAudioSession`, `AVAudioEngine`, `AVAudioConverter`, and SPSC float rings). On Android, `media-android` drives the same `MediaEngine` with `media-codec-opus` (`default-features = false`).

## Universal 1-Byte Wire Frame Registry

Every frame begins with a 1-byte type tag followed by either a flat proto3 message or a raw binary payload.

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
| `0x15` | `FrameClientRtc` | C → S | Reserved in `piccolo.proto` (hybrid WebRTC; unused by QUIC-native audio SDKs) |
| `0x16` | `FramePing` | C → S | Reserved in `piccolo.proto` (keepalive ping) |
| `0x20` | `FrameAttached` | S → C | Proto3 `Attached` |
| `0x21` | `FrameCallState` | S → C | Proto3 `CallState` (snapshot or delta chunk) |
| `0x22` | `FrameSessionUpdate` | S → C | Proto3 `SessionUpdate` |
| `0x23` | `FrameMigrate` | S → C | Proto3 `Migrate` |
| `0x24` | `FrameServerClose` | S → C | Proto3 `Close` |
| `0x25` | `FrameServerEvent` | S → C | Raw reliable `CustomEvent`: `[u8 name_len][utf8 name][data]` |
| `0x26` | `FrameServerRtc` | S → C | Reserved in `piccolo.proto` (hybrid WebRTC; unused by QUIC-native audio SDKs) |
| `0x27` | `FramePong` | S → C | Reserved in `piccolo.proto` (keepalive pong) |
| `0x30` | `FrameFragment` | bidi (TCP/WSS only) | `[u32 BE msg_id != 0][u8 chunk_idx 0..64][u8 flags (bit0=more)][<= 4 KiB]` |

Direction is enforced strictly: servers reject `0x2x` frames received from clients, and clients reject `0x1x` frames received from servers.

## Transport Channels & Framing

| Channel | Transport | Wire framing | Delivery & bounds |
|---|---|---|---|
| Control stream | QUIC stream 0 (`ALPN: stream-sfu-v2`) | `[uvarint len][type][payload]` (`1..=64 KiB`) | Reliable, ordered; signaling frames only (`0x10..0x25`) |
| Control + tunnel | TLS/TCP (`ALPN: stream-sfu-v2`) | `[uvarint len][type][payload]` (`1..=64 KiB`) | Reliable, ordered; signaling (`>= 0x08`) prioritized over media (`< 0x08`) |
| Control + tunnel | WSS (`ALPN: http/1.1`, `/signal/v2`) | 1 binary WS message = `[type][payload]` (`<= 64 KiB`) | Reliable, ordered; signaling prioritized over media |
| Media datagrams | QUIC datagram | Strict 1-byte flow ID (`0x00..=0x03` defined; `0x04..=0x07` reserved and ignored for forward compatibility) + payload | Unreliable; multi-byte QUIC varints are rejected |
| Media tunnel | TLS/TCP or WSS | Same frame tag (`0x00..=0x03` defined; `0x04..=0x07` reserved and ignored for forward compatibility) + payload | `1,400 B` payload cap; 64-slot non-blocking media write queue |
| Large `CustomEvent` | QUIC uni-stream | `[type][payload → FIN]` | `<= 256 KiB + 128 B`; priority `-1` (`quinn`) / `0.5` (`NWConnection`), max 16 concurrent, 10 s timeout |
| Large `CustomEvent` | TCP/WSS `0x30 FrameFragment` | 6-byte header + chunk (`<= 4 KiB`) | Never nested; rejected on QUIC Stream 0; max 65 chunks, 4 concurrent, 512 KiB buffered/link |

Reliable `CustomEvent`s carry a 1 to 64 byte UTF-8 name and up to 256 KiB of data. Payloads up to 4 KiB ride directly on Stream 0; larger payloads use QUIC unidirectional streams or `0x30` fragments on TCP/WSS.

### TLS & Dial Strategy

`dial_quic`, `dial_tcp`, and `dial_ws` enforce TLS 1.3, disable 0-RTT early data, and require explicit trust anchors (`Arc<rustls::RootCertStore>`, `SecCertificate`, `caPem`, or `tls.Config.RootCAs`). There is no insecure skip-verify mode.

`DefaultConnector` tries QUIC, then TLS/TCP, then WSS using budget splitting: `split_budget(deadline, 3, 2s)` for QUIC, `split_budget(deadline, 2, 2s)` for TLS/TCP, and the remaining connect deadline for WSS. On iOS, Apple `Network.framework` exposes RFC 9221 QUIC datagrams starting in iOS 16; on iOS 15, `PiccoloTransport` skips QUIC immediately with zero timeout penalty and connects over TLS/TCP or WSS.

### Audio Before `Attached`

An `Attach` that declares tracks lets RTP follow it at once, so the first mic packet leaves one round trip after the dial starts instead of two. This holds for a cold `Join` and for a reconnect. A handover keeps sending on the old link until the new one is attached.

- Client: only RTP goes early. RTCP, `QST1` and custom events wait for `Attached`. An `Attach` without tracks sends nothing early.
- Server: on QUIC, `quicmedia.Conn` leaves inbound datagrams in the QUIC receive queue (at most 128, bounded to 800 ms) until the first `SetSink`, so audio that beats the join decision is kept without replaying stale audio after a stalled attach. On TCP and WSS, `Attach` and tunneled RTP share one ordered stream (`Attach` is read and `SetSink` runs before subsequent tunneled frames are read); `tunnelConn.ReadFrame` calls `HandleDatagram` synchronously and drops any media frame that arrives before `SetSink`. A server without this hold drops early packets and nothing else changes.
- Grants still decide. The server drops audio from a session that may not publish. iOS opens the mic during the dial only when the record permission is already granted and `autoPublishWhenGranted` is on, and closes it if `Attached` brings no publish grant.
- QUIC 0-RTT stays disabled, because early data can be replayed.

## Media Plane, Redundancy, and `QST1` Stats

Default audio uses Opus `PT 111` at 48 kHz mono and 32 kbps VOIP with `fmtp: minptime=10;useinbandfec=1`. Native clients suppress repeated one-byte DTX markers. Browsers disable DTX by default.

On QUIC, RFC 2198 RED (`PT 63`) targets one prior frame on clean links after startup settlement in Rust and TypeScript. This spare frame starts 1 second after the first RTT sample, and the primary runs at 3/4 rate for the next 4 seconds (and while the spare frame is held back after a queue) so that a thin link shows only a small queue. A queue removes the spare frame for 60 seconds, doubling up to 16 minutes each time a retry fails. The Go SDK has no bitrate controller and starts at zero depth. One NACK or RR loss of 1 to 12 units out of 256 counts as recent loss and protects one prior frame even while the spare frame is held back. Two losses in one NACK, two NACKs in a second, or RR loss of 13 to 25 units protect two. Three losses in one NACK, four NACKs in a second, or RR loss of at least 26 units protect three. Tier 1 lasts 6 seconds and tiers 2 and 3 each last 4 seconds. When the largest per-listener `min_rtt_ms` among active listeners within the 10-second RTT window exceeds 160 ms, a retransmission misses the default 200 ms delay limit, so tier 1 protects two frames instead of one. Native senders reuse the 64-frame RFC 4588 RTX history for RED. RTX uses a separate SSRC and `PT 112`. Listeners accept both repair formats even when publishing is disabled.

The shared Rust engine uses Opus LBRR when RED is inactive. It ignores outage loss spanning the entire repair history for RED adaptation while still feeding RTT to congestion control. RED depth 1 keeps the configured primary bitrate after the startup settle and 4-second probe window (when the link budget allows and spare RED is not held back); depths 2 and 3 limit it to 5/8 and 1/2. Go limits depth 1 to 3/4. The controller smooths end-to-end SR/RR RTT, backs off at 50 ms of queuing or severe loss, and cuts the primary immediately at 100 ms of queuing.

The jitter buffer keeps its delay within `PlayoutDelay`, 40 to 200 ms by default on QUIC (ordered transports raise the minimum to at least 60 ms and the maximum to at least 260 ms), set per engine with `MediaEngine::set_playout_delay` or `HostConfig::playout_delay`. It reserves time for RED once a RED block has recovered a frame, and for a repair round trip only when that fits within the maximum. The repair time is the larger of the transport RTT and the measured time from NACK to retransmission, because the lost packet may have to come from the far side of the SFU. The reserved time then falls by 20 ms per clean second. Time compression requires both the current and filtered audio cushions to exceed `target + 25 ms`. TCP and WSS skip RED. With `tsm` enabled (all shipped consumers), ordered playout holds its position for up to 800 ms during a stall, concealing at most eight frames, with a max adaptive delay of at least 260 ms. The `jitter_alloc` test covers steady playout, loss lookahead and duplicate bursts.

`QST1` (`0x02` `FrameStats`) is a compact binary playout report carrying `seq`, flags (`FINAL = 0x01`, `HAS_EXT = 0x02`), and up to 16 per-track records (`track_id`, `source_epoch`, `played_ms`, `concealed_ms`, `underruns`, `buffer_ms`, `packets_lost`, `packets_recovered`). An optional `EXT_AUDIO_HEALTH` TLV appends `max_glitch_ms` and `uplink_drops`. Wire size is capped at 600 B uniformly across Rust, Go, and TypeScript.

## Single `MediaSink` Ownership & Routing

`Client::set_media_sink(Option<Arc<dyn MediaSink>>)` (and Go's `SetMediaSink(quicmedia.Sink)`) holds one sink at a time; installing a new sink replaces the previous one.

- `on_rtp` and `on_rtcp` pass borrowed slices straight from the receive loop with zero extra copies.
- `Client` consumes `0x03` (`FrameEphemeral`) internally via `Listener::on_custom_event` and forwards flows `0x00..0x02` to the installed `MediaSink`.
- `resolve_ssrc(ssrc)` and `resolve_ssrc_media(ssrc, pt)` return `TrackRoute` or `ResolvedMediaRoute` from a sorted `Vec` kept in sync with `CallStateStore::apply` and `SessionUpdate.inbound_tracks`, avoiding allocations during multi-track demuxing.
- `SessionUpdate.inbound_tracks` (`is_snapshot`, `tracks`, `removed_receiver_ids`) syncs subscriber-scoped receiver slots (`InboundTrack`). Non-zero inbound SSRCs take precedence over `CallState` publisher SSRCs.
- `QuicMediaConn::set_sink(sink, generation)` rejects stale generations so a superseded link cannot clobber a newer sink during handover or reconnect.

## Client Lifecycle & State Invariants

The client runs a 6-state FSM: `Idle` → `Connecting` → `Attached` ↔ `Handover` → `Reconnecting` → `Closed`. `install_link` delivers `on_attached` and initial `on_session_update` before spawning `read_loop`, so listeners never see `CallState` ahead of `on_attached`. Re-entrant `leave()` or replacement cleans up both links without spawning zombie readers. `JoinGuard` transitions `Connecting` → `Closed` if `join()` is cancelled or dropped before committing to `Attached`.

`CallStateStore` commits multi-chunk snapshots atomically: `chunk_index == 0` resets any partial buffer, with caps of `MAX_PENDING_CHUNKS = 256` and `MAX_TRACKED_PARTICIPANTS = 10_000`. It stores participants in a sorted `Vec` (`O(log N)` lookup, `O(1)` ordered append) to avoid `BTreeMap` code bloat in `#![no_std]`. Omitting `tracks`, `metadata`, or `pins` preserves stored values, while empty wrappers clear them. An epoch change wipes stored state and re-sends declarative `Subscribe`.

Reconnect behavior follows `CloseCode`: `Drain` and `Unavailable` retry with equal-jitter exponential backoff (`[0.75 * base, base]` via `jitter_backoff_ms` in Rust, `jitterBackoff` in Go, and `jitterBackoffMs` in TypeScript). `CallFull` is terminal on an initial `Join` (with no established session) and retries with the same jittered backoff after attach. `ResumeExpired` and `Unauthorized` fetch a fresh token and cold `Join`, subject to cross-host policy: at once when they answer a `Resume`, and `Unauthorized` for a fresh token is terminal unless the original entrypoint is still untried. Everything else, including unknown codes, is terminal.

### Network Signals

Hosts forward what the OS tells them and decide nothing. `media-signal`'s `connectivity` module holds the policy for both the sans-IO engine (iOS) and the async client (Android):

| Signal | iOS | Android |
|---|---|---|
| Default network: online or not, its identity, its addresses | `NWPathMonitor` | `NetworkWatcher` (default-network callbacks) |
| A link can or cannot move data | `NWConnection` viability and waiting state | Not reported by the OS |
| Something else may have changed | App foregrounded, better path available | `networkChanged()` |

- The first path is a baseline. After that a change is: back online, a different network, or the same network losing an address.
- On a change, an attached client migrates (make-before-break), an in-flight dial restarts (at most once per 200 ms), and a backoff wait ends at once.
- While offline the client probes every 15 s, spending no `max_retries` and growing no backoff.
- An attached link that the OS reports offline or unviable is dropped after 5 s with nothing received. Traffic proves the report wrong and keeps it.
- A session that ends within 5 s of attaching counts as short. The first one is retried at once, the next ones back off, so a server that accepts and then drops the client is not hammered.
- TCP and WSS links use TCP keepalive to find a peer that vanished, within about 15 s. QUIC does so by itself.

On graceful `leave`, the client optionally sends `QST1` `FINAL`, sends `Close(LEAVE)`, waits up to 200 ms for peer close, shuts down tasks, and invokes `on_closed` once. Steady-state buffers are bounded: `LinkTx::tx_buf` shrinks above 8 KiB, `VarintFrameReader` shrinks above 16 KiB, and `CallStateStore` resets `pend_chunks` above 16 entries.

## Hitless Migration & Cross-Host Security

Planned server-to-server moves (`Migrate`) run make-before-break with a bounded overlap window:

1. Pre-warm target SFU: the coordinator picks target nodes matching the client's transport (`wss://.../signal/v2` for WSS, `host:port` for QUIC/TCP) and `StreamReplicator` pre-warms remote speaker forwarding before emitting `Migrate`. On drain, subscribers move before publishers with a 15 ms head start.
2. Parallel `Attach(Resume, gen + 1)`: the incumbent link stays active while dialing the target. Failure or timeout rolls back cleanly to the live incumbent link.
3. 200 ms overlap and dedup: default overlap is 200 ms (capped at 500 ms; `0` disables). Both SFUs forward downlink RTP while clients keep existing Opus decoders keyed by stable publisher `session_id` and deduplicate overlap packets. On uplink, clients switch primary send to the new link immediately and bicast the first 8 packets (~160 ms) to the draining link; the SFU deduplicates uplink RTP with a 12-byte 64-bit sliding bitmap (`RTPSeqDedup`).
4. Retire and fence: after overlap expires (or earlier on `Close(REPLACED)`), the old link closes and the monotonic `generation` fence drops stale frames. Abrupt crashes fall back to Opus in-band FEC and PLC until `Resume` reattaches.

### Cross-Host Migrate Security

`same_host()` blocks cross-host `Migrate` targets unless explicitly permitted via `allow_cross_host_migrate` / `migrate_policy` in Rust, `allowCrossHostMigrate` in iOS, Android, and TS, `allowMigrate` in TS, or `AllowMigrate` in Go. Migrating from `wss://` or `host:port` to plaintext `ws://` is unconditionally rejected. On `RESUME_EXPIRED` or `UNAUTHORIZED`, clients refuse to mint or send a fresh JWT to an unapproved cross-host migrate target.

## ARM64 iOS Size

Checked-in `ios-arm64` static libraries (enforced by CI via `./.agents/skills/rust/scripts/verify-rust.sh symbols`):

| Artifact | `.a` on disk | gzipped | `__TEXT,__text` | Exported symbols | CI ceiling |
|---|---:|---:|---:|---|---:|
| `QuicAudioSignalCore.xcframework` | 349,904 B (341.7 KiB) | 160,764 B (157.0 KiB) | 190,376 B (185.9 KiB) | 58, all `_qa_signal_*` | 352,256 B |
| `PiccoloOpusCore.xcframework` | 354,016 B (345.7 KiB) | 193,155 B (188.6 KiB) | 198,392 B (193.7 KiB) | 10, all `_qa_opus_*` | 460,800 B |

TypeScript (`ts/src/**/*.ts`) is a thin zero-runtime-dependency shell backed by the unified `#![no_std]` SIMD128 Rust `media_web.wasm` core (`265,076 B` raw, `102,312 B` gzipped, `86,483 B` brotli). No artifact contains test code.

Shared helpers are outlined (`#[inline(never)]`) to reduce code size while keeping stack traces readable; ship stripped binaries with archived dSYMs.

## Verification

See [README.md](../../README.md#build-and-test) for the full CI suite:

- `./.agents/skills/rust/scripts/verify-rust.sh fast` and `miri`
- `./tools/test-sanitizers.sh`
- `./tools/test-android-jni.sh`
- `xcodebuild test -scheme PiccoloRTC ...`
- `cd ts && npm test`
- `cd go && go test -race -count=1 ./...` and `cd examples/showcase/sfu && go test -race -count=1 ./...`
