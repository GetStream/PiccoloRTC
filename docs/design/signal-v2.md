# Signal v2 (`crates/media-signal`)

`media-signal` implements the `stream.video.sfu.signal.v2` client signaling protocol in Rust, matching `GetStream/getstream-go-webrtc/signalv2` and `GetStream/protocol/protobuf/video/sfu/signalv2/signal.proto` byte-for-byte.

## Layout

| Feature / Module | What it contains |
|---|---|
| `--no-default-features` (`#![no_std]` + `alloc`) | `proto.rs` (single-pass hand-coded proto3 codec), `wire.rs` (LEB128 stream framing + QUIC flow 0–3 helpers), `state.rs` (`CallStateStore`), `fsm.rs` (`ClientState`, migrate URL guard, target parser) |
| `transport` (default) | `transport.rs` (`ReliableReader`/`ReliableWriter`, `EphemeralSender`/`EphemeralReceiver`, `QuicMediaConn`, `dial_quic`/`dial_tcp`/`dial_ws`, `DefaultConnector`), `client.rs` (`Client`, `Listener`, `TokenProvider`) |

Zero external crates were added to `Cargo.lock`, and `crates/media-lite*`, `media-protocol`, `media-base`, `media-rtp`, and `ios/QALiteKit` are untouched.

## Wire and channel contract

All signaling messages on every transport are the exact same proto3 `SfuRequest` / `SfuEvent` bytes; only the outer framing differs.

| Channel | Transport | Framing | Delivery | Messages |
|---|---|---|---|---|
| Control stream | QUIC stream 0 (ALPN `stream-sfu-v2`) | `[uvarint len][proto3]` (1..=64 KiB) | Reliable, ordered | `Attach`, `Attached`, `CallState`, `Publish`, `Subscribe`, `SessionUpdate`, `Migrate`, `Close` |
| Control stream | TLS/TCP fallback (ALPN `stream-sfu-v2`) | `[uvarint len][proto3]` (1..=64 KiB) | Reliable, ordered | All signaling, including `LiveState` |
| Control stream | WSS fallback (ALPN `http/1.1`, `/signal/v2`) | 1 binary WS message = raw proto3 (64 KiB cap) | Reliable, ordered | All signaling, including `LiveState` |
| `FLOW_RTP = 0` | QUIC datagram | `[quicvarint 0][RTP / RFC 2198 RED]` | Unreliable | Inbound/outbound media |
| `FLOW_RTCP = 1` | QUIC datagram | `[quicvarint 1][compound RTCP]` | Unreliable | Feedback / control |
| `FLOW_STATS = 2` | QUIC datagram | `[quicvarint 2][QST1]` | Unreliable | Audio playout stats (`FINAL` bypass on leave) |
| `FLOW_EPHEMERAL = 3` | QUIC datagram | `[quicvarint 3][proto3 SfuEvent]` | Unreliable, drop-oldest | `LiveState` ticks (monotonic `seq`) |

`dial_quic`, `dial_tcp`, and `dial_ws` enforce TLS 1.3 (`ring`), disable 0-RTT early data, and require an explicit `Arc<rustls::RootCertStore>` (no insecure verifier). `DefaultConnector` tries QUIC (2 s) → TLS/TCP (2 s) → WSS (5 s).

## Single `MediaSink` ownership

`Client::set_media_sink(Option<Arc<dyn MediaSink>>)` (and Go's `SetMediaSink(quicmedia.Sink)`) stores **one sink at a time** — installing a new sink replaces the previous one.

- `on_rtp` and `on_rtcp` pass borrowed slices straight from the QUIC datagram receive loop with zero extra copies.
- `Client` consumes `FLOW_EPHEMERAL` internally (`Listener::on_live_state` with monotonic `seq` filtering) and forwards Flows 0–2 to the installed `MediaSink`.
- Keeping one sink avoids fan-out locking, slice cloning, and slow-observer stalls on the media hot path. SSRC → track demuxing or optional fan-out belongs in the consumer's `MediaSink` implementation.
- `Client::resolve_ssrc(ssrc)` / `CallStateStore::resolve_ssrc(ssrc)` returns `Option<TrackRoute { participant_id, track_id, receiver_id, layer_index, is_rtx }>` backed by a sorted `Vec` synced atomically with `CallStateStore::apply` and `SessionUpdate.inbound_tracks`, making multi-track demuxing inside the single `MediaSink` zero-alloc.
- `SessionUpdate.inbound_tracks` (`InboundTracks`: `is_snapshot`, `tracks`, `removed_receiver_ids`) syncs subscriber-scoped downlink receiver slots (`InboundTrack`: `receiver_id`, `participant_id`, `track_id`, `paused`, optional `ssrc`/`rtx_ssrc`). Reassigning `receiver_id` remaps a pooled receiver in place, and non-zero inbound SSRCs take precedence over `CallState` publisher SSRCs in `resolve_ssrc`. Use `Client::inbound_track(receiver_id)` / `Client::inbound_tracks()` to inspect active slot bindings.
- `QuicMediaConn::set_sink(sink, generation)` rejects stale generations so a superseded link cannot clobber a newer sink during handover or reconnect.

## Client lifecycle and state invariants

- **6-state FSM (`ClientState`):** `Idle` → `Connecting` → `Attached` ↔ `Handover` → `Reconnecting` → `Closed`.
- **Callback ordering:** `install_link` delivers `on_attached` and initial `on_session_update` before spawning `read_loop`, so listeners never see `CallState` or `LiveState` ahead of `on_attached`. A re-entrant `leave()` or replacement inside those callbacks cleans up both links without spawning a zombie reader.
- **Drop-safe join:** `JoinGuard` transitions `Connecting` → `Closed` if `join()` is cancelled or dropped before committing to `Attached`.
- **`CallStateStore`:** atomic multi-chunk commit (`chunk_index == 0` resets partial buffer; `MAX_PENDING_CHUNKS = 256`; `MAX_TRACKED_PARTICIPANTS = 10_000`). Backed by a sorted `Vec` (O(log N) lookup, O(1) ordered append) to avoid `BTreeMap` code size in `#![no_std]`. Omitting `tracks`/`metadata`/`pins` leaves stored values unchanged; empty wrappers clear them. Epoch change wipes state and re-sends declarative `Subscribe`.
- **Make-before-break `Migrate`:** blocks downgrade from `wss://` or `host:port` to `ws://`; dials target with `generation + 1` within `deadline_ms`; rolls back to live `Attached` link on failure; on success installs new link, re-sends `Subscribe`, sends `Close(LEAVE)`, and drains the retired link within a shared 200 ms budget (cancelled promptly on `leave()`).
- **`CloseCode` policy:** `Drain` / `CallFull` / `Unavailable` retry with exponential backoff; `ResumeExpired` / `Unauthorized` fetch a fresh token and cold `Join`; everything else (including `Unknown(_)`) is terminal.
- **Graceful `leave`:** optionally sends `QST1` `FINAL` on Flow 2, sends `Close(LEAVE)`, waits up to 200 ms for peer close, shuts down tasks, and invokes `on_closed` once.
- **Bounded buffers:** steady-state `send_req` reuses `LinkTx::tx_buf` (shrunk above 8 KiB), `VarintFrameReader` shrinks above 16 KiB, and `CallStateStore` resets `pend_chunks` above 16 entries.

## Measured ARM64 iOS size

**Current `media-lite` iOS SDK bump: `+0 B`** (not yet linked into `media-lite-ffi`).

Standalone linked delta measured on `aarch64-apple-ios` (iOS 26.0, stable Rust 1.92.0, `[profile.size]`: `opt-level = "z"`, `lto = "fat"`, `codegen-units = 1`, `panic = "abort"`, `-Wl,-dead_strip`, `xcrun strip -x`):

| Component | `code_bytes` | `gzip_bytes` | `store_bytes` |
|---|---:|---:|---:|
| Codec + varint framing + FSM + target/migrate validation | 23,229 B | 14,551 B | 23,788 B |
| `CallStateStore` marginal | 3,916 B | 2,676 B | 3,938 B |
| **Total `#![no_std]` core** | **27,145 B** | **17,227 B** | **27,726 B** |

Production crash debuggability is kept intact: no `-Zlocation-detail=none`, `-Zfmt-debug=none`, or `panic=immediate-abort`. Shared helpers are outlined (`#[inline(never)]`) to reduce code duplication and keep stack traces readable; ship stripped binaries with archived dSYMs for full symbolication at 0 shipped bytes.

## Status

- **Implemented & tested:**
  - `cargo test -p media-signal --no-default-features` (19/19): 14 byte-for-byte Go/vtproto golden vectors + framed `LiveState`, large nested length backpatch, unpacked repeated decode, unknown-field skipping, invalid wire types / UTF-8 / truncated varints, 5,000-case deterministic decode fuzz, `VarintFrameReader` reuse & limits, `CallStateStore` atomic chunking & empty-wrapper clear, FSM & migrate downgrade guard.
  - `cargo test -p media-signal` (19 unit + 7 integration): mock lifecycle ordering, `RESUME_EXPIRED` JWT refresh, terminal `KICKED`, `Migrate` downgrade block / rollback / handover, drop-cancelled `join()`, loopback TLS/TCP ALPN `stream-sfu-v2`, and loopback QUIC Flows 0–3 (`RTP`, `RTCP`, `QST1 FINAL`, `FLOW_EPHEMERAL` `LiveState` with monotonic `seq`).
- **Not tested:**
  - Loopback WSS dialer (`dial_ws`) test.
  - Live interop test against `video-sfu` (`configs.SignalV2`).
  - Linking `media-signal` into `media-lite-ffi` (and replacing its JSON control codec).
