# PiccoloRTC

<p align="center">
  <img src="https://img.shields.io/badge/Rust-1.92%2B-orange" alt="Rust 1.92+" />
  <img src="https://img.shields.io/badge/iOS-17%2B-lightblue" alt="iOS 17+" />
  <img src="https://img.shields.io/badge/SPM-compatible-green" alt="SwiftPM compatible" />
  <img src="https://img.shields.io/badge/Android-minSdk%2026-brightgreen" alt="Android minSdk 26" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-blue" alt="Apache 2.0" /></a>
</p>
<p align="center">
  <img src="https://img.shields.io/badge/QuicAudioSignalCore-223.5%20KiB-blue" alt="QuicAudioSignalCore 223.5 KiB" />
  <img src="https://img.shields.io/badge/PiccoloOpusCore-345.2%20KiB-blue" alt="PiccoloOpusCore 345.2 KiB" />
</p>

**Voice calls over QUIC, with an iOS core measured in kilobytes.**

PiccoloRTC is a small real-time audio client for SFU-based calls. It speaks the Piccolo signaling protocol (`stream.video.sfu.piccolo`) over QUIC, with TLS/TCP and WebSocket fallback, and ships as a Rust core with a Swift package for iOS and a Kotlin/JNI library for Android.

It exists because a voice call does not need all of WebRTC. A client that only ever talks to an SFU has no use for ICE, STUN, TURN, or SDP negotiation, yet those come with every WebRTC build. PiccoloRTC keeps what a voice call needs (RTP, RTCP, Opus, a jitter buffer, a signaling state machine) and leaves the rest out.

## Highlights

- **Tiny.** The iOS signaling core is a 223.5 KiB static library and the Opus codec is 345.2 KiB ([measured sizes](#binary-size)). The core is `#![no_std]` + `alloc` with a hand-coded proto3 codec.
- **1-RTT join and resume.** One `Attach` message carries the join (or resume) and the subscription set, so there is no offer/answer exchange.
- **One connection for everything.** Signaling and media share a single QUIC connection: a reliable stream for control, datagrams for media.
- **Fallback that still carries audio.** If UDP is blocked, the client falls back to TLS/TCP, then WSS, and tunnels media over that same connection.
- **Network handover.** A Wi-Fi to cellular switch triggers a make-before-break migration instead of a dropped call.
- **The same Opus on both platforms.** iOS and Android bundle plain `libopus 1.6.1`, so in-band FEC, packet loss concealment, and DTX come from the same codec build instead of each OS's own.
- **WebRTC-aligned RED + separate-SSRC RTX by default.** All SDKs (Rust/Android, iOS Swift, Web/TS, Go) match `video-sfu`'s WebRTC audio settings: Opus `PT 111` (`minptime=10;useinbandfec=1`, `32 kbps` mono VOIP default), RFC 2198 RED `PT 63` (**2 redundant frames `n-2, n-1`**, over QUIC/WebTransport; auto-skipped on TCP/WSS fallback), and separate-SSRC RFC 4588 RTX `PT 112` (`111 + 1`, `rtx_ssrc != ssrc`, 64-slot primary TX history + Generic NACK responder) — both configurable/opt-out. Inbound RTX and multi-block RED (`0..=3` redundant frames) are always handled out of the box even in listener-only mode or when TX redundancy is disabled. Rust/Android and iOS also adapt Opus LBRR in-band FEC from RTCP RR `fraction_lost`, and Rust/Android raises the jitter-buffer floor to cover RTT during active unrecovered loss (decaying back to 0 when clean).
- **Codec-free signaling core.** `media-signal` and `QuicAudioSignalCore` have no Opus or platform audio dependency, so you can use Piccolo with your own media engine.
- **Fail-closed TLS 1.3.** No 0-RTT early data, and no insecure trust mode. The mobile SDKs close the call if the SFU requires E2EE, which is not supported yet.

## How it differs from WebRTC

| | WebRTC | PiccoloRTC |
|---|---|---|
| Topology | Peer-to-peer and SFU | Client to SFU only |
| Connectivity | ICE, STUN, TURN | One QUIC connection, falling back to TLS/TCP, then WSS |
| Session setup | SDP offer/answer | One proto3 `Attach`, 1-RTT |
| Media security | DTLS-SRTP | TLS 1.3 on the transport (QUIC, TLS/TCP, or WSS) |
| Media when UDP is blocked | TURN over TCP/TLS relay | Tunneled over the same TLS/TCP or WSS connection |
| Codecs | Audio and video codec suite | Plain `libopus 1.6.1` |
| Scope | Audio, video, data channels | Audio, call state, custom events |

## Wire format

Control messages are flat proto3 payloads prefixed with a universal 1-byte wire frame type — there is no outer protobuf envelope. Only the length framing differs between byte-stream transports and message-framed transports.

```text
Universal 1-byte wire frame registry
  0x00 FrameRTP             (bidi)  raw RTP / RFC 2198 RED
  0x01 FrameRTCP            (bidi)  raw compound RTCP
  0x02 FrameStats           (bidi)  compact binary QST1 stats
  0x03 FrameEphemeral       (bidi)  [u8 name_len][utf8 name][data <= 1,100 B] (no chunking)
  0x10..0x14 C->S           Attach, Publish, Subscribe, Close, raw ClientEvent
  0x20..0x25 S->C           Attached, CallState, SessionUpdate, Migrate, Close, raw ServerEvent
  0x30 FrameFragment        (TCP/WSS Stream 0 only, never nested)
                            [u32 BE msg_id != 0][u8 chunk_idx 0..64][u8 flags (bit0=more)][<= 4 KiB]

Framing
  QUIC stream 0 / TLS-TCP   [ uvarint length ][ type ][ payload ]  ALPN stream-sfu-v2, 64 KiB max
  WSS /signal/v2            1 binary message = [ type ][ payload ] 64 KiB max
  QUIC datagram             [ type (0x00..0x03) ][ payload ]
  QUIC uni-stream           [ type ][ payload -> FIN ]             <= 256 KiB + 128 B, lower priority
```

Reliable `CustomEvent` messages carry a 1 to 64 byte UTF-8 `name` and up to 256 KiB of `data`: payloads up to 4 KiB ride directly on Stream 0, while larger payloads up to 256 KiB use a dedicated lower-priority FIN-terminated QUIC unidirectional stream (`quinn` priority `-1`, Apple `NWConnection` priority `0.5`, max 16 concurrent, 10 s timeout) or atomic 4 KiB `0x30` `FrameFragment` chunks over TLS/TCP and WSS (max 65 chunks, 4 concurrent, 512 KiB buffered per link).

The client is a 6-state machine: `Idle` → `Connecting` → `Attached` ↔ `Handover` → `Reconnecting` → `Closed`. Reconnect behavior follows the close code alone: `Drain`, `CallFull`, and `Unavailable` retry with backoff, `ResumeExpired` and `Unauthorized` fetch a fresh token and rejoin, and everything else is terminal.

The full protocol contract is in [docs/design/signal-v2.md](docs/design/signal-v2.md).

## How migration works

When a server needs to drain or rebalance, clients move between SFU nodes without dropping audio:

```text
1. Pre-warm new SFU   ──►  remote speakers already replicated before client moves
2. Connect in parallel ──►  client keeps old link live while dialing new SFU (gen + 1)
3. 200 ms overlap     ──►  both links briefly carry audio; duplicates are dropped
4. Close old link     ──►  old SFU shuts down cleanly with Close(REPLACED)
```

- **Listening (downlink):** The SFU replicates remote speakers onto the target node *before* sending `Migrate`. Remote speakers never double-publish.
- **Speaking (uplink):** Listeners move first. When a speaker moves, it switches primary send to the new SFU immediately and sends a short 8-packet (~160 ms) tail to the old SFU so remote listeners stay continuous; the SFU drops overlap duplicates with `RTPSeqDedup`.
- **No glitches:** Clients keep the same Opus decoder and jitter buffer alive across the switch and drop duplicate packets by sequence/timestamp.
- **If a link dies suddenly:** A crashed SFU or hard network drop cannot overlap, so Opus in-band FEC and PLC bridge the gap until `Resume` reattaches.

## Quick start

You need an SFU that speaks Piccolo and a join token (JWT) for the call. The examples use `sfu.example.com:443` and `default:call-1` as placeholders.

### iOS (SwiftPM)

Add the package and link the `PiccoloRTC` product (iOS 17+). There are no tagged releases yet, so depend on `main`:

```swift
.package(url: "https://github.com/GetStream/PiccoloRTC.git", branch: "main")
// ...
.product(name: "PiccoloRTC", package: "PiccoloRTC")
```

```swift
import PiccoloRTC

let audio = AudioEngine()
let client = try PiccoloClient(
    callbacks: ClientCallbacks(onInboundRTP: { audio.enqueueInboundRTP($0) })
)
let watcher = NetworkWatcher(client: client)
watcher.start()

Task {
    for await event in client.events {
        switch event {
        case let .attached(info):
            print("attached over \(info.transport), generation \(info.generation)")
        case let .closed(code, reason):
            print("closed: \(code) \(reason)")
        default:
            break
        }
    }
}

try await client.join(
    url: "sfu.example.com:443",
    callCID: "default:call-1",
    token: Data(jwt.utf8)
)

// The published SSRC must match the one the audio pipeline sends with.
let ssrc = UInt32.random(in: 1...UInt32.max)
try await client.publish(tracks: [TrackSpec(trackID: 1, ssrc: ssrc)])
try audio.start(ssrc: ssrc) { packet in
    _ = client.sendRTP(packet)
}

// Teardown
audio.stop()
watcher.stop()
await client.leave()
```

`AudioEngine` is optional. It captures and plays 48 kHz mono audio in 20 ms frames through the bundled Opus. To use your own media engine, skip it and work with `sendRTP`, `sendRTCP`, and the `onInboundRTP` / `onInboundRTCP` callbacks directly.

### Android (Kotlin)

The AAR is not on Maven Central yet, so build it from source. This needs a Rust toolchain with `cargo-ndk`, plus the Android SDK and NDK. Set `CARGO_HOME`, `RUSTUP_HOME`, and `ANDROID_HOME` explicitly; `ANDROID_NDK_HOME` is optional when the NDK is installed under the SDK.

```sh
cd android
./gradlew :piccolo:assembleRelease                              # arm64-v8a + x86_64
./gradlew :piccolo:assembleRelease -Ppiccolo.abis=arm64-v8a     # one ABI, faster
./gradlew :piccolo:publishReleasePublicationToBuildRepository     # io.getstream.piccolo:piccolo:0.1.0 in piccolo/build/repo
```

Then point your app at that repository:

```kotlin
// settings.gradle.kts
dependencyResolutionManagement {
    repositories {
        maven { url = uri("/path/to/PiccoloRTC/android/piccolo/build/repo") }
    }
}

// app/build.gradle.kts
dependencies {
    implementation("io.getstream.piccolo:piccolo:0.1.0")
}
```

```kotlin
import android.util.Log
import io.getstream.piccolo.CallEvent
import io.getstream.piccolo.DeviceAudio
import io.getstream.piccolo.NetworkWatcher
import io.getstream.piccolo.PiccoloClient
import io.getstream.piccolo.PiccoloConfig

val client = PiccoloClient(
    PiccoloConfig(
        url = "sfu.example.com:443",
        callCid = "default:call-1",
        initialToken = jwt,
    )
)
client.listener = PiccoloClient.Listener { event ->
    when (event) {
        is CallEvent.Attached -> Log.i("call", "attached over ${event.transport}")
        is CallEvent.Closed -> Log.i("call", "closed: ${event.code}")
        else -> Unit
    }
}

val audio = DeviceAudio(context, client)   // microphone + speaker, 48 kHz mono
val watcher = NetworkWatcher(context, client)

watcher.start()
client.join()
audio.start()

// Teardown
audio.stop()
watcher.stop()
client.close()   // leaves if needed, then frees native resources
```

Events arrive on the main thread. The app requests the `RECORD_AUDIO` runtime permission; without it `DeviceAudio` feeds silence and the call runs receive-only. `PiccoloClient` implements `AudioIO`, so apps with their own audio pipeline can skip `DeviceAudio` and call `pushCapture` / `pullRender` themselves.

### Rust

The crates are not published to crates.io, so use a git dependency:

```toml
[dependencies]
media-signal = { git = "https://github.com/GetStream/PiccoloRTC.git" }
rustls = { version = "0.23", default-features = false, features = ["ring", "std"] }
webpki-roots = "1"
```

```rust
use std::sync::Arc;
use media_signal::{
    BoxFuture, Client, ClientConfig, CodecId, DefaultConnector, Encoding, Layer, SignalError,
    TokenProvider, Track, TrackType,
};

struct StaticToken(Vec<u8>);

impl TokenProvider for StaticToken {
    fn token(&self) -> BoxFuture<'_, Result<Vec<u8>, SignalError>> {
        Box::pin(async move { Ok(self.0.clone()) })
    }
}

// Trust anchors are always explicit. This uses the Mozilla set from `webpki-roots`.
let mut roots = rustls::RootCertStore::empty();
roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

let connector = Arc::new(DefaultConnector::new(Arc::new(roots)));
let mut cfg = ClientConfig::new("sfu.example.com:443", "default:call-1", connector);
cfg.tokens = Some(Arc::new(StaticToken(jwt.into_bytes())));

let client = Client::new(cfg);
client.join().await?;

let ssrc: u32 = 0x1234_5678; // the SSRC your RTP packets use
client
    .publish(vec![Track {
        track_id: 1,
        track_type: TrackType::Audio,
        encodings: vec![Encoding {
            codec: CodecId::Opus,
            payload_type: 111,
            clock_rate: 48_000,
            channels: 1,
            ..Default::default()
        }],
        layers: vec![Layer { ssrc, ..Default::default() }],
        ..Default::default()
    }])
    .await?;
client.send_event("chat.ping", b"hi").await?;
client.leave(None).await?;
```

`DefaultConnector` tries QUIC, then TLS/TCP, then WSS. Set `cfg.listener` to an `Arc<dyn Listener>` for call state and connection events. For media, install one `MediaSink` with `set_media_sink`, send with `send_rtp` / `send_rtcp`, and demux inbound packets with `resolve_ssrc`. For the `#![no_std]` core without any transport, build with `default-features = false`.

## Mobile backgrounding

Neither platform lets a library keep sockets alive in the background on its own. The host app owns that part.

**iOS**

- Enable `UIBackgroundModes: audio` (and `voip` if you use CallKit/PushKit).
- Keep a `.playAndRecord` `AVAudioSession` active. `AudioEngine` configures and activates it by default; set `managesAudioSession = false` if your app or CallKit owns the session.
- Start a `NetworkWatcher`. It calls `networkChanged()` on path changes and, by default, when the app returns to the foreground.

**Android**

- Run a foreground service with `foregroundServiceType="microphone|mediaPlayback"` for the duration of the call.
- Start a `NetworkWatcher`. It calls `networkChanged()` when the default network changes or loses an address.
- The library manifest declares `INTERNET`, `ACCESS_NETWORK_STATE`, `MODIFY_AUDIO_SETTINGS`, and `RECORD_AUDIO`. Requesting `RECORD_AUDIO` at runtime is up to the app.

## TypeScript (Node.js and browser)

`ts/` ships `@getstream/piccolo`, a zero-dependency TypeScript client and media peer with strict types and erasable syntax that runs directly on Node 22.6+, Bun, Deno, or any modern bundler.

- **Node.js (`@getstream/piccolo/node`):** `createNodePeer` / `NodeConnector` using `node:tls` (TLS 1.3, strict verification, optional PEM/DER CA pinning) for TLS/TCP (`ALPN: stream-sfu-v2`) with automatic binary WSS (`/signal/v2`) fallback.
- **Browser (`@getstream/piccolo/browser`):** `createBrowserPeer` / `WebSocketConnector` plus `BrowserNetworkWatcher` for debounced reconnects on connectivity changes.

```bash
cd ts && npm test        # unit + Go/Rust golden vector tests
cd ts && npm run test:e2e # live interop test against examples/showcase/sfu
```

## Binary size

Measured on the `ios-arm64` slices checked into this repo, plus full Release builds for iOS, Android, and Web:

| Artifact | `.a` on disk | gzipped | `__TEXT,__text` | Exported symbols |
|---|---:|---:|---:|---|
| `QuicAudioSignalCore.xcframework` | 228,832 B (223.5 KiB) | 102,319 B (99.9 KiB) | 117,600 B (114.8 KiB) | 46, all `_qa_signal_*` |
| `PiccoloOpusCore.xcframework` | 353,480 B (345.2 KiB) | 192,941 B (188.4 KiB) | 198,116 B (193.5 KiB) | 11, all `_qa_opus_*` |

Estimated app binary impact (before linker dead-stripping):

- **iOS (`arm64` Release):** **872.7 KiB (0.85 MiB)** linked (`QuicAudioSignalCore` 120.4 KiB + `PiccoloOpusCore` 243.9 KiB + `PiccoloRTC` Swift 508.4 KiB; `__TEXT=761.3 KiB`, `__DATA=111.4 KiB`) — **~0.8–1.0 MB App Store install/download** (FairPlay encrypts `__TEXT`; unencrypted gzipped delta is ~669 KiB).
- **Android (`--profile android`, `strip="symbols"`, `lto="fat"`, measured via darwin-arm64 dylib):** **3.86 MiB** (`4,052,240 B`) raw, **1.94 MiB** (`2,038,342 B`) gzipped.
- **Web (`ts/src/*.ts`, zero WASM, zero deps):** **217.3 KiB** (`222,514 B`) raw TypeScript, **48.5 KiB** (`49,642 B`) gzipped before minification.

Reproduce the XCFramework numbers with `stat -f %z`, `gzip -c | wc -c`, `xcrun size -m`, and `nm -gU`. CI fails if the signaling core grows past 230,400 bytes or the Opus archive past 460,800 bytes, or if either exports a symbol outside its prefix.

## Repository layout

| Path | What |
|---|---|
| `crates/media-signal` | Piccolo core: proto3 codec, 1-byte wire framing, `CallStateStore`, state machine. The default `transport` feature adds QUIC, TLS/TCP, WSS, and `Client`. |
| `crates/media-signal-ffi` | C ABI (`include/qa_signal.h`) over the sans-IO signaling engine. |
| `crates/media-protocol` | Wire framing and QST1 stats. |
| `crates/media-rtp` | RTP and RTCP parsing. |
| `crates/media-base` | Jitter buffer, mixer, packetizer. |
| `crates/media-codec-opus` | Bindings to plain `libopus 1.6.1`, built from `third_party/opus-1.6.1`. |
| `crates/media-android` | JNI library, built as `libpiccolo.so`. |
| `android/piccolo` | Kotlin library: `PiccoloClient`, `DeviceAudio`, `FileAudio`, `NetworkWatcher`, plus host-JVM JNI tests in `src/jniTest`. |
| `ios/PiccoloRTC` | Swift sources for the `PiccoloRTC` product: `PiccoloClient`, `AudioEngine`, `NetworkWatcher`. |
| `ios/PiccoloTransportBridge` | Objective-C TLS verification bridge and lock-free audio ring. |
| `ios/PiccoloRTCTests` | XCTest suite. |
| `ts/` | Zero-dependency TypeScript client and peer (`@getstream/piccolo`) for Node.js and browsers. |
| `examples/showcase/` | 3-node micro-SFU (Go), iOS SwiftUI Call Room, and zero-build Web Studio (`examples/showcase/web`). |
| `ios/QuicAudioSignalCore.xcframework` | Prebuilt signaling core (device arm64, simulator arm64). |
| `ios/PiccoloOpus`, `ios/PiccoloOpusCore.xcframework` | C wrapper (`qa_opus.h`) over libopus and its prebuilt XCFramework. |
| `tests/c` | Sanitizer harness for the C ABI. |
| `tools/` | XCFramework build scripts and test runners. |
| `docs/design/signal-v2.md` | Protocol contract and lifecycle invariants. |

## Build and test

These match [.github/workflows/ci.yml](.github/workflows/ci.yml).

```sh
# Rust: formatting, lints, tests (no_std core first, then the full workspace)
cargo fmt --all -- --check
cargo clippy -p media-signal --no-default-features --lib -- -D warnings
cargo test -p media-signal --no-default-features --lib
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test -p media-base --features tsm

# Miri (nightly)
cargo +nightly miri test -p media-rtp -p media-base -p media-signal-ffi
MIRIFLAGS=-Zmiri-disable-isolation cargo +nightly miri test -p media-protocol

# C ABI: strict C11 header checks, ASan + UBSan, TSan
./tools/test-sanitizers.sh

# Android: Kotlin SDK against the real native library under java -Xcheck:jni
# (needs a JDK 17 and a standalone kotlinc)
./tools/test-android-jni.sh

# iOS: XCTest suite on a simulator (macOS, Xcode)
# Set SIM_ID to an iPhone simulator UDID from: xcrun simctl list devices available
xcodebuild test -scheme PiccoloRTC \
  -destination "platform=iOS Simulator,id=$SIM_ID" \
  OTHER_SWIFT_FLAGS="-strict-concurrency=complete -warnings-as-errors" \
  OTHER_CFLAGS="-Wall -Wextra -Werror"

# Rebuild the iOS XCFrameworks
./tools/build-signal-ios.sh
./tools/build-opus-ios.sh
```

## Current status and scope

PiccoloRTC is at version 0.1.0. APIs can change, and there are no tagged releases.

- **Audio only.** The bundled media pipeline is Opus, 48 kHz mono. Signaling models video and screen-share tracks and subscriptions, but there is no video capture, encoding, or rendering.
- **Client to SFU only.** No peer-to-peer mode, and no ICE, STUN, TURN, or SDP. You need an SFU that speaks Piccolo.
- **E2EE is not wired yet.** There is no SFrame media encryption. On iOS, `PiccoloClient` throws `PiccoloError.e2eeUnsupported` when created with `e2ee: true`. On both platforms, if the SFU reports E2EE as enabled, the client emits an `e2ee_unsupported` error and closes instead of sending unencrypted media. The Rust `Client` only surfaces `e2ee_enabled` in `AttachedInfo`; acting on it is up to the caller.
- **Android is build-from-source.** The AAR is not published to Maven Central. Default ABIs are `arm64-v8a` and `x86_64`. `libpiccolo.so` links QUIC, TLS, and an async runtime (3.86 MiB raw / 1.94 MiB gzipped measured with `--profile android`).
- **iOS slices are arm64 only**, for devices and Apple-silicon simulators. There is no x86_64 simulator slice.
- **Rust crates are not on crates.io** (`publish = false`).
- **No neural Opus features.** Deep PLC, DRED, and OSCE are behind an opt-in `neural` feature that is off in every shipped build.
- **No UI components.** This is a transport and audio library.

## License

Apache 2.0. See [LICENSE](LICENSE).
