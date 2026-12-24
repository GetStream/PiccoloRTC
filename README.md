# PiccoloRTC

<p align="center">
  <img src="https://img.shields.io/badge/Rust-1.92%2B-orange" alt="Rust 1.92+" />
  <img src="https://img.shields.io/badge/iOS-17%2B%20(SPM)-lightblue" alt="iOS 17+ SPM" />
  <img src="https://img.shields.io/badge/Android-minSdk%2026-brightgreen" alt="Android minSdk 26" />
  <img src="https://img.shields.io/badge/Go-1.27%2B-00ADD8" alt="Go 1.27+" />
  <img src="https://img.shields.io/badge/TypeScript-Node%2022.6%2B%20%7C%20Browser-3178C6" alt="TypeScript Node 22.6+ and Browser" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-blue" alt="Apache 2.0" /></a>
</p>
<p align="center">
  <img src="https://img.shields.io/badge/QuicAudioSignalCore-223.5%20KiB-blue" alt="QuicAudioSignalCore 223.5 KiB" />
  <img src="https://img.shields.io/badge/PiccoloOpusCore-345.2%20KiB-blue" alt="PiccoloOpusCore 345.2 KiB" />
</p>

**QUIC-native real-time voice SDKs for iOS, Android, Web/Node, Go, and Rust — with a 223.5 KiB `#![no_std]` signaling core.**

PiccoloRTC speaks the Piccolo protocol (`stream.video.sfu.piccolo`) to SFU-based calls over a single QUIC connection, with seamless TLS/TCP and WebSocket fallback that keeps carrying audio. Across iOS, Android, TypeScript, and Go, a unified `PiccoloCall` facade abstracts transport dialing and fallback, 1-RTT join/resume, hitless SFU migration, Opus audio with RED/RTX loss recovery, adaptive jitter buffering, echo cancellation, custom DSP hooks, and reactive call state.

It exists because a voice call to an SFU does not need all of WebRTC. With no peer-to-peer path to negotiate, ICE, STUN, TURN, and SDP offer/answer are dead weight. PiccoloRTC keeps what a voice call actually needs — RTP/RTCP, plain `libopus 1.6.1`, adaptive jitter buffering, and a lean signaling FSM — and leaves the rest out.

Try the live 3-node demo (Web Studio + iOS + automated Go peer) with `./examples/showcase/start.sh` — see [examples/showcase/README.md](examples/showcase/README.md).

## Quick Start

All examples connect to an SFU speaking Piccolo using a join token (JWT). Placeholders use `sfu.example.com:443` and `default:call-1`.

### iOS (SwiftPM)

Add the package (no tagged releases yet, track `main`) and link `PiccoloRTC`:

```swift
.package(url: "https://github.com/GetStream/PiccoloRTC.git", branch: "main")
// ...
.product(name: "PiccoloRTC", package: "PiccoloRTC")
```

```swift
import PiccoloRTC

let call = try PiccoloCall(config: .init(
    auth: .token(jwt),
    url: "sfu.example.com:443",
    callCID: "default:call-1"
))

Task {
    for await state in call.states {
        print("\(state.connection) · \(state.transport?.rawValue ?? "-") · \(state.participants.count) online")
    }
}

try await call.join()
await call.audio.setMuted(false)
try await call.send("chat.message", json: ["text": "hello from iOS"])

// Teardown
await call.leave()
```

`PiccoloCall` enables Opus `PT 111`, RED `PT 63`, RTX `PT 112`, RTCP LBRR FEC adaptation, `NetworkWatcher`, and periodic `QST1` stats automatically. Drop down to `PiccoloClient` + `AudioEngine` directly (or implement `PiccoloAudioAdapter`) if you bring your own media engine.

### Android (Kotlin)

The AAR is not on Maven Central yet. Build it locally with a Rust toolchain (`cargo-ndk`), Android SDK, and NDK (set `CARGO_HOME`, `RUSTUP_HOME`, and `ANDROID_HOME`; `ANDROID_NDK_HOME` is optional when the NDK lives under the SDK):

```sh
cd android
./gradlew :piccolo:assembleRelease                              # arm64-v8a + x86_64
./gradlew :piccolo:assembleRelease -Ppiccolo.abis=arm64-v8a     # single ABI, faster
./gradlew :piccolo:publishReleasePublicationToBuildRepository     # piccolo/build/repo
```

```kotlin
// settings.gradle.kts
dependencyResolutionManagement {
    repositories { maven { url = uri("/path/to/PiccoloRTC/android/piccolo/build/repo") } }
}

// app/build.gradle.kts
dependencies { implementation("io.getstream.piccolo:piccolo:0.1.0") }
```

```kotlin
import io.getstream.piccolo.*

val call = PiccoloCall(
    PiccoloCallConfig(
        url = "sfu.example.com:443",
        callCid = "default:call-1",
        auth = PiccoloAuth.token(jwt),
    ),
    context,
)

val unsub = call.onState { state ->
    println("${state.connection} · ${state.transport} · ${state.participants.size} online")
}

call.join()
call.audio.setMuted(false)
call.send("chat.message", mapOf("text" to "hello from Android"))

// Teardown
unsub()
call.close() // leaves gracefully and releases native resources
```

State callbacks run on the main thread. Request `RECORD_AUDIO` at runtime — without it, `DeviceAudio` feeds silence and the call runs receive-only. Apps with a custom audio engine can skip `DeviceAudio` and use `PiccoloClient` (implements `AudioIO`: `pushCapture` / `pullRender`).

### TypeScript (Browser & Node.js)

`@getstream/piccolo` is zero-dependency, erasable-syntax TypeScript that runs directly on Node 22.6+, Bun, Deno, or any modern bundler:

```ts
import { createBrowserCall } from "@getstream/piccolo/browser";

const call = createBrowserCall({
  url: "wss://sfu.example.com/signal/v2",
  callCid: "default:call-1",
  auth: jwt, // string, Uint8Array, JSON object, or async refresh function
});

call.subscribe((state) => {
  console.log(`${state.connection} · rx ${state.audio.levels.rx}% · ${state.participants.length} online`);
});

await call.join();
await call.audio.setMic(true); // or call.audio.setTone(true) without a mic
await call.send("chat.message", { text: "hello from web" });

// Teardown
await call.leave();
call.close();
```

For Node.js agents and services, use `createNodePeer` / `NodeConnector` from `@getstream/piccolo/node` (`node:tls` TLS 1.3 with optional CA pinning, TLS/TCP `ALPN: stream-sfu-v2` with automatic WSS `/signal/v2` fallback).

### Go

The Go SDK (`github.com/GetStream/PiccoloRTC/go/piccolo`) self-hosts `go/piccolopb` with no private module dependency:

```go
package main

import (
	"context"
	"crypto/tls"
	"fmt"

	"github.com/GetStream/PiccoloRTC/go/piccolo"
)

func run(ctx context.Context, jwt string) error {
	call := piccolo.NewCall(piccolo.CallConfig{
		URL:             "sfu.example.com:443",
		CallCID:         "default:call-1",
		Tokens:          piccolo.StaticToken([]byte(jwt)),
		Connector:       piccolo.DefaultConnector{TLS: &tls.Config{MinVersion: tls.VersionTLS13}},
		IncludeMetadata: true,
		Audio:           piccolo.CallAudioConfig{Publish: true},
	})
	call.OnState(func(s piccolo.CallState) {
		fmt.Printf("%s · g%d · %d online\n", s.Connection, s.Generation, len(s.Participants))
	})
	call.Audio.OnAudio(func(pkt piccolo.InboundAudioPacket) {
		// Parsed, routed, deduplicated inbound Opus RTP packet (pkt.Payload)
	})
	if err := call.Join(ctx); err != nil {
		return err
	}
	defer call.Leave(context.Background())

	call.Audio.WriteOpus(opusFrame, 960) // 20 ms @ 48 kHz
	return call.Send(ctx, "chat.message", map[string]string{"text": "hello from Go"})
}
```

`CallAudioConfig` enables RED `PT 63` and separate-SSRC RTX `PT 112` by default (opt out with `DisableRED: true` / `DisableRTX: true`).

### Rust (Core / Custom Media Engine)

Crates are not published on crates.io (`publish = false`); depend on them via git (include `tokio` when using `DefaultConnector` / async):

```toml
[dependencies]
media-signal = { git = "https://github.com/GetStream/PiccoloRTC.git" }
tokio = { version = "1.48", features = ["rt-multi-thread", "macros"] }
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

let mut roots = rustls::RootCertStore::empty();
roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

let connector = Arc::new(DefaultConnector::new(Arc::new(roots)));
let mut cfg = ClientConfig::new("sfu.example.com:443", "default:call-1", connector);
cfg.tokens = Some(Arc::new(StaticToken(jwt.into_bytes())));

let client = Client::new(cfg);
client.join().await?;

let ssrc: u32 = 0x1234_5678;
client
    .publish(vec![Track {
        track_id: 1,
        track_type: TrackType::Audio,
        encodings: vec![Encoding {
            codec: CodecId::Opus,
            payload_type: 111,
            red_payload_type: 63,
            rtx_payload_type: 112,
            clock_rate: 48_000,
            channels: 1,
            fmtp: "minptime=10;useinbandfec=1".into(),
            ..Default::default()
        }],
        layers: vec![Layer { ssrc, ..Default::default() }],
        ..Default::default()
    }])
    .await?;
client.send_event("chat.ping", b"hi").await?;
client.leave(None).await?;
```

For the `#![no_std]` + `alloc` sans-IO core with zero transport dependencies, build with `default-features = false`.

## How it differs from WebRTC

| | WebRTC | PiccoloRTC |
|---|---|---|
| Topology | Peer-to-peer and SFU | Client to SFU only |
| Connectivity | ICE, STUN, TURN | One QUIC connection, falling back to TLS/TCP, then WSS |
| Session setup | SDP offer/answer | One flat proto3 `Attach`, 1-RTT |
| Media security | DTLS-SRTP | Fail-closed TLS 1.3 (no 0-RTT early data) |
| UDP-blocked networks | TURN over TCP/TLS relay | Tunneled over the same TLS/TCP or WSS connection |
| Codecs | Full audio/video suite | Plain `libopus 1.6.1` (`48 kHz` mono) |
| Footprint | Megabytes of C++ + platform stacks | 223.5 KiB iOS signaling core; 345.2 KiB Opus; zero-dep TS |

## Audio Pipeline, AEC & Custom DSP

All SDKs align with `video-sfu`'s WebRTC audio defaults out of the box:

| Layer | Default | Notes |
|---|---|---|
| **Codec** | Opus `PT 111` (`48 kHz` mono, `32 kbps`) | `minptime=10;useinbandfec=1`, DTX enabled; plain `libopus 1.6.1` on iOS & Android |
| **RFC 2198 RED** | `PT 63`, 2 redundant frames (`n-2`, `n-1`) | Sent on datagram transports (QUIC); auto-skipped on TCP/WSS fallback; opt-out configurable |
| **RFC 4588 RTX** | `PT 112`, distinct `rtx_ssrc != ssrc` | 64-slot primary TX history + Generic NACK responder; opt-out configurable |
| **Inbound recovery** | Always on | Listener-only and TX-opt-out sessions still decode inbound RTX and multi-block RED (`0..=3` redundant frames) |
| **Adaptive FEC** | RTCP RR `fraction_lost` → Opus LBRR | Enabled on iOS & Android |
| **Jitter buffer** | Adaptive, zero-alloc steady state (Rust/Android) | NetEQ-style `DelayEstimator`, reorder optimizer, and RTT loss floor decaying back to 0 when clean; bounded reorder buffers on iOS & Web |

### Device Routing, Echo Cancellation & External Noise Cancellation

Every SDK exposes the same minimal surface on `call.audio` for audio devices, built-in AEC, per-participant local mute, and plugging in external DSP (e.g. RNNoise, Krisp, custom AGC):

| Platform | Built-in AEC | Custom DSP / Noise Cancellation | Devices & routing |
|---|---|---|---|
| **iOS** | `call.audio.setEchoCancellation(true)` (`AVAudioEngine` voice processing) | `call.audio.setProcessor { pcm in /* in-place Float32 */ }` | `inputDevices`, `outputDevices`, `setInputDevice`, `setOutputDevice`, `setRoute` |
| **Android** | `call.audio.setEchoCancellation(true)` (hardware `AcousticEchoCanceler`) | `call.audio.setProcessor { pcm, sampleRate -> ... }` or `DeviceAudio.tap: AudioTap?` | `inputDevices`, `outputDevices`, `setInputDevice`, `setOutputDevice`, `setRoute` |
| **Browser (TS)** | `await call.audio.setEchoCancellation(true)` (`applyConstraints`) | `call.audio.setProcessor(fnOrAudioNode)` | `listInputDevices`, `listOutputDevices`, `setInputDevice`, `setOutputDevice` |
| **Rust (`media-base`)** | Host-supplied | `AudioProcessor` trait (`process_capture`, `feed_render`, `reset`) via `set_capture_processor` | Host-owned `AudioIO` |

Use `call.audio.setParticipantMuted(sessionId, muted)` (`SetParticipantMuted` in Go) to locally suppress a remote speaker without changing server moderation state.

## Lifecycle, Migration & Telemetry

- **6-state FSM:** `Idle` → `Connecting` → `Attached` ↔ `Handover` → `Reconnecting` → `Closed`.
- **`CloseCode` recovery policy:**
  - `Drain` and `Unavailable` retry with exponential backoff.
  - `CallFull` is **terminal on initial `Join`** and retries with backoff after a session is established.
  - `ResumeExpired` and `Unauthorized` fetch a fresh token and cold-rejoin (same host, or explicitly approved cross-host target).
  - All other close codes (including `Kicked`, `CallEnded`, `E2eeRequired`, `Forbidden`, and unknown codes) are terminal.
- **Make-before-break migration:** Planned SFU moves replicate remote speakers onto the target node first, dial `Attach(Resume, gen + 1)` while the old link stays live, overlap for `200 ms` (with an 8-packet uplink bicast tail and `RTPSeqDedup`), and retire the old link with `Close(REPLACED)`. Cross-host `Migrate` refuses fresh JWT fallback and blocks `ws://` downgrades by default (`allowCrossHostMigrate` / `AllowMigrate` / `migrate_policy`).
- **Telemetry & CustomEvents:** Read `call.state` / `call.stats` and `call.audio.levels` (plus `peer.mediaCounters` in TypeScript for zero-alloc `rx/tx` packet & byte rates). Periodic and `FINAL` `QST1` reports travel over `FLOW_STATS`. Send reliable `CustomEvent`s up to 256 KiB (inline `<= 4 KiB`, QUIC uni-stream or TCP/WSS `0x30` fragments above 4 KiB) and unreliable events up to 1,100 B over `FLOW_EPHEMERAL`.

See [docs/design/signal-v2.md](docs/design/signal-v2.md) for the complete universal 1-byte wire frame registry, framing rules, QST1 layout, and state invariants.

## Mobile Backgrounding

**iOS**
- Enable `UIBackgroundModes: audio` (plus `voip` for CallKit/PushKit).
- Keep a `.playAndRecord` `AVAudioSession` active. `AudioEngine` configures it by default; set `managesAudioSession = false` if CallKit owns the session.
- `NetworkWatcher` (enabled by default in `PiccoloCall`) triggers `networkChanged()` on path changes and foreground return.

**Android**
- Run a foreground service with `foregroundServiceType="microphone|mediaPlayback"` during active calls.
- `NetworkWatcher` (enabled by default in `PiccoloCall`) triggers `networkChanged()` when the default network changes or loses an address.
- The library manifest declares `INTERNET`, `ACCESS_NETWORK_STATE`, `MODIFY_AUDIO_SETTINGS`, and `RECORD_AUDIO`; requesting `RECORD_AUDIO` at runtime is up to the app.

## Platform SDK Matrix

| Platform | High-level facade | Low-level client | Built-in transports | Audio / Opus stack |
|---|---|---|---|---|
| **iOS (Swift 6 / iOS 17+)** | `PiccoloCall` (`call.audio`, `call.states`) | `PiccoloClient` | QUIC → TLS/TCP → WSS (`Network.framework`) | `AudioEngine` + `PiccoloOpusCore` (`libopus 1.6.1`) |
| **Android (Kotlin / minSdk 26)** | `PiccoloCall` (`call.audio`, `onState`) | `PiccoloClient` | QUIC → TLS/TCP → WSS (Rust `quinn` + `rustls`) | `DeviceAudio` + `media-codec-opus` (`libopus 1.6.1`) |
| **TypeScript (Browser & Node 22.6+)** | `createBrowserCall` / `PiccoloCall` | `PiccoloPeer` / `PiccoloClient` | Browser: WSS · Node: TLS/TCP → WSS (`TransportLink.usesDatagrams` hook for custom QUIC/WebTransport) | WebCodecs Opus + `AudioWorklet` (browser); raw RTP for custom engines (Node) |
| **Go (1.27+)** | `piccolo.NewCall` (`call.Audio`, `OnState`) | `piccolo.NewClient` | QUIC → TLS/TCP → WSS (`quic-go`) | Raw RTP/Opus (`WriteOpus` / `OnAudio`) for Go services & agents |
| **Rust (1.92+)** | — (host crates build on `Client`) | `media_signal::Client` / `#![no_std]` `SignalEngine` | QUIC → TLS/TCP → WSS (`quinn` + `rustls`) | Optional `media-base` + `media-codec-opus` (or bring your own) |

## Binary Size

Verified on the `ios-arm64` static libraries checked into this repository (enforced by CI):

| Artifact | `.a` on disk | gzipped | `__TEXT,__text` | Exported symbols | CI ceiling |
|---|---:|---:|---:|---|---:|
| `QuicAudioSignalCore.xcframework` | 228,832 B (223.5 KiB) | 102,319 B (99.9 KiB) | 117,600 B (114.8 KiB) | 46, all `_qa_signal_*` | 230,400 B |
| `PiccoloOpusCore.xcframework` | 353,480 B (345.2 KiB) | 192,941 B (188.4 KiB) | 198,116 B (193.5 KiB) | 11, all `_qa_opus_*` | 460,800 B |

Web TypeScript SDK (`ts/src/**/*.ts`, zero dependencies, zero WASM): **283.5 KiB** (`290,273 B`) raw / **63.6 KiB** (`65,103 B`) gzipped before minification.

Reproduce the XCFramework metrics with `stat -f %z`, `gzip -c | wc -c`, `xcrun size -m`, and `nm -gU` (or run `./.agents/skills/rust/scripts/verify-rust.sh symbols` on macOS).

## Repository Layout

| Path | What |
|---|---|
| `crates/media-signal` | Piccolo core: flat proto3 codec, 1-byte wire framing, `CallStateStore`, FSM, sans-IO `SignalEngine`. Default `transport` feature adds QUIC, TLS/TCP, WSS, and `Client`. |
| `crates/media-signal-ffi` | `#![no_std]` C ABI v1 (`include/qa_signal.h`) over `SignalEngine`. |
| `crates/media-protocol` | Framing, wire constants, and QST1 stats. |
| `crates/media-rtp` | RTP, RTCP, RED, RTX, and NACK codec. |
| `crates/media-base` | NetEQ-style `delay.rs` / `jitter.rs`, `tsm.rs`, `processor.rs`, mixer, and packetizer. |
| `crates/media-codec-opus` | Bindings to plain `libopus 1.6.1` (`third_party/opus-1.6.1`). |
| `crates/media-android` | Poll-only JNI library (`libpiccolo.so`). |
| `ios/PiccoloRTC` | Swift SDK: `PiccoloCall`, `PiccoloClient`, `AudioEngine`, `NetworkWatcher`. |
| `ios/PiccoloTransportBridge` | Objective-C TLS verification bridge and lock-free audio ring. |
| `ios/PiccoloRTCTests` | Swift XCTest suite. |
| `ios/QuicAudioSignalCore.xcframework` | Prebuilt signaling core (`ios-arm64`, `ios-arm64-simulator`). |
| `ios/PiccoloOpus`, `ios/PiccoloOpusCore.xcframework` | C wrapper (`qa_opus.h`) over `libopus` and prebuilt XCFramework. |
| `android/piccolo` | Kotlin SDK: `PiccoloCall`, `PiccoloClient`, `DeviceAudio`, `FileAudio`, `NetworkWatcher`, `AudioTap`, plus host-JVM JNI tests. |
| `ts/` | Zero-dependency TypeScript SDK (`@getstream/piccolo`) for browsers and Node.js. |
| `go/piccolo`, `go/quicmedia`, `go/piccolopb` | Go SDK, QUIC/tunnel media layer, and self-hosted `piccolo.proto` + vtproto bindings. |
| `examples/showcase/` | 3-node Go micro-SFU, `start.sh`, Web Studio (telemetry HUD + Event Log), and iOS SwiftUI app. |
| `tests/c`, `tools/` | C11 sanitizer harness, XCFramework builders, and JNI/sanitizer test runners. |
| `docs/design/signal-v2.md` | Wire protocol and architecture specification. |
| `.agents/skills/rust/` | Rust security, memory-safety, performance, and zero-cost FFI/JNI shim guidelines + `verify-rust.sh`. |

## Build and Test

Matches all 6 jobs in [.github/workflows/ci.yml](.github/workflows/ci.yml):

```sh
# Rust: formatting, no_std core, workspace lints/tests, TSM, zero-alloc jitter buffer
./.agents/skills/rust/scripts/verify-rust.sh fast

# Miri (nightly)
./.agents/skills/rust/scripts/verify-rust.sh miri

# C ABI: strict C11 header checks, ASan + UBSan, TSan
./tools/test-sanitizers.sh

# Android: Kotlin SDK against libpiccolo under java -Xcheck:jni (JDK 17 + kotlinc)
./tools/test-android-jni.sh

# iOS: XCTest suite on an available iPhone simulator (macOS, Xcode)
SIM_ID=$(xcrun simctl list devices available -j | python3 -c 'import json,sys; d=json.load(sys.stdin)["devices"]; print(next(x["udid"] for k,v in sorted(d.items(), reverse=True) if "iOS" in k for x in v if x["name"].startswith("iPhone")))')
xcodebuild test -scheme PiccoloRTC \
  -destination "platform=iOS Simulator,id=$SIM_ID" \
  OTHER_SWIFT_FLAGS="-strict-concurrency=complete -warnings-as-errors" \
  OTHER_CFLAGS="-Wall -Wextra -Werror"

# TypeScript
cd ts && npm test

# Go SDK + Showcase SFU
(cd go && test -z "$(go run mvdan.cc/gofumpt@latest -l .)" && go vet ./... && go test -race -count=1 ./...)
(cd examples/showcase/sfu && go vet ./... && go test -race -count=1 ./...)

# Rebuild iOS XCFrameworks
./tools/build-signal-ios.sh
./tools/build-opus-ios.sh
```

Try the live 3-node demo with `./examples/showcase/start.sh` — see [examples/showcase/README.md](examples/showcase/README.md).

## Troubleshooting

- **iOS Simulator fails linking `x86_64`:** The checked-in XCFrameworks contain `arm64` slices only. Build simulator targets with `ARCHS=arm64 ONLY_ACTIVE_ARCH=YES` (Apple silicon).
- **Local self-signed SFU rejected:** Never disable TLS verification. Pin the dev CA explicitly via `ClientOptions.pinnedAnchor` (iOS), `PiccoloCallConfig.caPem` (Android), `tls.Config.RootCAs` (Go), or `rustls::RootCertStore` (Rust).
- **`Migrate` ignores a cross-host target:** Cross-host migration is blocked by default to protect resume tokens and JWTs. Opt in via `allowCrossHostMigrate` / `migrate_policy` / `AllowMigrate`.
- **Android sends silence:** Grant `RECORD_AUDIO` at runtime; without it `DeviceAudio` runs receive-only.
- **Browser audio unavailable:** `AudioEncoder`/`AudioDecoder` (WebCodecs) and `getUserMedia` require a secure context (`https://` or `http://localhost` / `http://127.0.0.1`).

## Current Status and Scope

PiccoloRTC is at `0.1.0`. APIs may evolve, and there are no tagged releases yet.

- **Audio only:** Opus `48 kHz` mono. Signaling represents video and screen-share tracks, but there is no video capture, encoding, or rendering.
- **SFU only:** No peer-to-peer mode, ICE, STUN, TURN, or SDP.
- **E2EE not wired yet:** SFrame media encryption is not implemented. iOS throws `PiccoloError.e2eeUnsupported` when `e2ee: true`, and mobile/TS clients fail closed if an SFU requires E2EE. Rust `Client` exposes `e2ee_enabled` in `AttachedInfo`.
- **TypeScript built-in transports:** `websocket.ts` (browser/Node) and `node-tcp.ts` (Node TLS/TCP + WSS). WebTransport is not bundled yet; custom datagram connectors plug into `TransportLink`.
- **Distribution:** Rust crates are `publish = false`, Android AAR builds from source, and iOS XCFrameworks ship `arm64` slices only. Neural Opus features (deep PLC, DRED, OSCE) stay behind an opt-in `neural` feature that is off in shipped builds.
- **No UI components:** Transport, signaling, and audio SDKs only.

## License

Apache 2.0. See [LICENSE](LICENSE).
