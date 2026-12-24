# PiccoloRTC

<p align="center">
  <img src="https://img.shields.io/badge/Rust-1.92%2B-orange" alt="Rust 1.92+" />
  <img src="https://img.shields.io/badge/iOS-15%2B%20(SPM)-lightblue" alt="iOS 15+ SPM" />
  <img src="https://img.shields.io/badge/Android-minSdk%2026-brightgreen" alt="Android minSdk 26" />
  <img src="https://img.shields.io/badge/Go-1.27%2B-00ADD8" alt="Go 1.27+" />
  <img src="https://img.shields.io/badge/TypeScript-Node%2022.6%2B%20%7C%20Browser-3178C6" alt="TypeScript Node 22.6+ and Browser" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-blue" alt="Apache 2.0" /></a>
</p>

PiccoloRTC is a set of QUIC-native voice SDKs for iOS, Android, Web/Node, Go, and Rust, built on a 223.0 KiB `#![no_std]` signaling core.

A voice call to an SFU does not need all of WebRTC. With no peer-to-peer path to negotiate, ICE, STUN, TURN, and SDP offer/answer are dead weight. PiccoloRTC keeps what an SFU voice call actually uses: RTP/RTCP, plain `libopus 1.6.1`, adaptive jitter buffering, and a small signaling state machine over a single QUIC connection. When UDP is blocked, it falls back to TLS/TCP or WebSocket on the same protocol and keeps carrying audio.

Each platform SDK exposes `PiccoloCall` for transport dialing, 1-RTT join and resume, hitless SFU migration, audio capture/playback, and reactive call state. To try the local 3-node demo (Web Studio, iOS app, and an automated Go peer), run `./examples/showcase/start.sh` (see [examples/showcase/README.md](examples/showcase/README.md)).

## Quick Start

All examples connect to an SFU speaking Piccolo (`stream.video.sfu.piccolo`) using a join token (JWT). Placeholders use `sfu.example.com:443` and `default:call-1`.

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

`PiccoloCall` configures `AudioEngine`, `NetworkWatcher`, and periodic `QST1` stats automatically. Use `PiccoloClient` directly (or implement `PiccoloAudioAdapter`) if you bring your own media engine.

### Android (Kotlin)

The AAR is not on Maven Central yet. Build it locally with a Rust toolchain (`cargo-ndk`), Android SDK, and NDK. Set `CARGO_HOME`, `RUSTUP_HOME`, and `ANDROID_HOME`; `ANDROID_NDK_HOME` is optional when the NDK lives under the SDK.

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

State callbacks run on the main thread. Request `RECORD_AUDIO` at runtime; without it, `DeviceAudio` feeds silence and the call runs receive-only. Apps with a custom audio engine can skip `DeviceAudio` and drive `PiccoloClient` directly through `AudioIO` (`pushCapture` and `pullRender`).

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

For Node.js agents and services, use `createNodePeer` or `NodeConnector` from `@getstream/piccolo/node`, which dials TLS/TCP (`ALPN: stream-sfu-v2`, TLS 1.3 with optional CA pinning) and falls back to WSS `/signal/v2`.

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

RED and RTX are on by default; disable them via `DisableRED` and `DisableRTX` on `CallAudioConfig` (DTX is also on by default; disable via `DisableDTX`).

### Rust (Core / Custom Media Engine)

Crates are not published on crates.io (`publish = false`); depend on them via git. Include `tokio` when using `DefaultConnector` or async I/O.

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
| Footprint | Megabytes of C++ + platform stacks | 223.0 KiB signaling core + 345.2 KiB Opus on iOS; zero-dep TS |

## Audio, AEC, and Custom DSP

All SDKs default to `video-sfu`'s audio settings: Opus (`PT 111`, 48 kHz mono, 32 kbps, `minptime=10;useinbandfec=1`, DTX enabled) using plain `libopus 1.6.1` on iOS and Android. Over datagram transports (QUIC), senders attach RFC 2198 RED (`PT 63`, 2 redundant prior frames `n-2` and `n-1`) and serve RFC 4588 RTX (`PT 112`, separate `rtx_ssrc`, 64-slot TX history, Generic NACK). RED is skipped automatically on TCP and WSS fallback; both RED and RTX can be disabled on TX. Receivers always decode inbound RTX and multi-block RED (`0..=3` redundant frames), including in listener-only mode.

On iOS and Android, RTCP RR `fraction_lost` adapts Opus LBRR in-band FEC. Rust and Android share a NetEQ-style adaptive jitter buffer (`DelayEstimator`, reorder optimizer, and an RTT loss floor that decays to 0 on clean networks) with zero steady-state allocations; iOS and Web use bounded reorder buffers.

### Echo Cancellation, Custom DSP, and Device Routing

Each SDK exposes built-in AEC, audio device selection, per-participant local mute (`call.audio.setParticipantMuted(sessionId, muted)`, or `SetParticipantMuted` in Go), and an inline hook for external noise cancellation or DSP such as RNNoise or Krisp:

- **iOS:** `setEchoCancellation(true)` (`AVAudioEngine` voice processing), `setProcessor { pcm in ... }` (in-place Float32), and `inputDevices` / `outputDevices` / `setInputDevice` / `setOutputDevice` / `setRoute`.
- **Android:** `setEchoCancellation(true)` (hardware `AcousticEchoCanceler`), `setProcessor { pcm, sampleRate -> ... }` or `DeviceAudio.tap`, and `inputDevices` / `outputDevices` / `setInputDevice` / `setOutputDevice` / `setRoute`.
- **Browser (TS):** `await setEchoCancellation(true)` (`applyConstraints`), `setProcessor(fnOrAudioNode)`, and `listInputDevices` / `listOutputDevices` / `setInputDevice` / `setOutputDevice`.
- **Rust (`media-base`):** Implement the `AudioProcessor` trait (`process_capture`, `feed_render`, `reset`) via `set_capture_processor`; AEC and device routing are owned by the host's `AudioIO`.

## Lifecycle, Migration, and Telemetry

Connections follow a 6-state machine: `Idle` → `Connecting` → `Attached` ↔ `Handover` → `Reconnecting` → `Closed`. `Drain` and `Unavailable` retry with exponential backoff. `CallFull` is terminal on an initial join and retries once a session is established. `ResumeExpired` and `Unauthorized` fetch a fresh token and cold-rejoin (subject to cross-host policy). All other close codes, including `Kicked`, `CallEnded`, `E2eeRequired`, `Forbidden`, and unknown codes, are terminal.

Planned SFU moves run make-before-break. The SFU replicates remote speakers onto the target node first, then emits `Migrate`. The client dials `Attach(Resume, gen + 1)` while the old link stays live, overlaps for 200 ms with an 8-packet uplink bicast tail deduplicated via `RTPSeqDedup`, and closes the old link with `Close(REPLACED)`. Cross-host `Migrate` refuses fresh JWT fallback and blocks `ws://` downgrades unless explicitly opted in (`allowCrossHostMigrate` on iOS/Android, `allowMigrate` in TS, `AllowMigrate` in Go, `migrate_policy` in Rust).

Call metrics live on `call.state`, `call.stats`, and `call.audio.levels` (plus `peer.mediaCounters` in TypeScript for zero-alloc `rx`/`tx` packet and byte rates). Periodic and `FINAL` `QST1` reports travel over `FLOW_STATS`. Reliable `CustomEvent` payloads up to 256 KiB ride inline up to 4 KiB and spill to QUIC uni-streams or TCP/WSS `0x30` fragments above that. Unreliable events up to 1,100 B travel over `FLOW_EPHEMERAL`.

See [docs/design/signal-v2.md](docs/design/signal-v2.md) for the wire frame registry, framing rules, `QST1` layout, and state invariants.

## Mobile Backgrounding

On iOS, enable `UIBackgroundModes: audio` (plus `voip` for CallKit/PushKit) and keep a `.playAndRecord` `AVAudioSession` active. `AudioEngine` configures the session by default; set `managesAudioSession = false` if CallKit owns it. `NetworkWatcher` (on by default in `PiccoloCall`) triggers `networkChanged()` on path changes and foreground return.

On Android, run a foreground service with `foregroundServiceType="microphone|mediaPlayback"` during active calls. `NetworkWatcher` (on by default in `PiccoloCall`) triggers `networkChanged()` when the default network changes or loses an address. The library manifest declares `INTERNET`, `ACCESS_NETWORK_STATE`, `MODIFY_AUDIO_SETTINGS`, and `RECORD_AUDIO`.

## Platforms

- **iOS (Swift 6, iOS 15+):** `PiccoloCall` / `PiccoloClient`, QUIC → TLS/TCP → WSS (`Network.framework`; QUIC datagrams run on iOS 16+, while iOS 15 falls back immediately to TLS/TCP and WSS media tunneling), `AudioEngine` + `PiccoloOpusCore` (`libopus 1.6.1`).
- **Android (Kotlin, minSdk 26):** `PiccoloCall` / `PiccoloClient`, QUIC → TLS/TCP → WSS (`quinn` + `rustls`), `DeviceAudio` + `media-codec-opus` (`libopus 1.6.1`).
- **TypeScript (Browser & Node 22.6+):** `createBrowserCall` / `PiccoloPeer` / `PiccoloClient`, WSS in browsers and TLS/TCP → WSS in Node (with `TransportLink.usesDatagrams` for custom QUIC/WebTransport), WebCodecs Opus + `AudioWorklet` in browsers or raw RTP in Node.
- **Go (1.27+):** `piccolo.NewCall` / `piccolo.NewClient`, QUIC → TLS/TCP → WSS (`quic-go`), raw RTP/Opus (`WriteOpus` / `OnAudio`).
- **Rust (1.92+):** `media_signal::Client` and `#![no_std]` `SignalEngine`, QUIC → TLS/TCP → WSS (`quinn` + `rustls`), optional `media-base` + `media-codec-opus`.

## Binary Size

Verified on the `ios-arm64` static libraries checked into this repository and enforced by CI:

| Artifact | `.a` on disk | gzipped | `__TEXT,__text` | Exported symbols | CI ceiling |
|---|---:|---:|---:|---|---:|
| `QuicAudioSignalCore.xcframework` | 228,368 B (223.0 KiB) | 102,305 B (99.9 KiB) | 117,996 B (115.2 KiB) | 46, all `_qa_signal_*` | 230,400 B |
| `PiccoloOpusCore.xcframework` | 353,480 B (345.2 KiB) | 192,947 B (188.4 KiB) | 198,116 B (193.5 KiB) | 11, all `_qa_opus_*` | 460,800 B |

The TypeScript SDK (`ts/src/**/*.ts`, zero dependencies, zero WASM) is 286.4 KiB (`293,236 B`) raw and 64.4 KiB (`65,923 B`) gzipped before minification.

Reproduce the XCFramework metrics with `stat -f %z`, `gzip -c | wc -c`, `xcrun size -m`, and `nm -gU`, or run `./.agents/skills/rust/scripts/verify-rust.sh symbols` on macOS.

## Repository Layout

```text
crates/
  media-signal/           Core protocol: proto3 codec, framing, CallStateStore, FSM, SignalEngine (+ default transport)
  media-signal-ffi/       #![no_std] C ABI v1 (include/qa_signal.h) over SignalEngine
  media-protocol/         Framing, wire constants, and QST1 stats
  media-rtp/              RTP, RTCP, RED, RTX, and NACK codec
  media-base/             NetEQ-style delay/jitter buffer, TSM, AudioProcessor, mixer, packetizer
  media-codec-opus/       Bindings to plain libopus 1.6.1 (third_party/opus-1.6.1)
  media-android/          Poll-only JNI library (libpiccolo.so)
ios/
  PiccoloRTC/             Swift SDK (PiccoloCall, PiccoloClient, AudioEngine, NetworkWatcher)
  PiccoloTransportBridge/ Objective-C TLS verification bridge and lock-free audio ring
  PiccoloRTCTests/        Swift XCTest suite
  PiccoloOpus/            C wrapper (qa_opus.h) over libopus
  *.xcframework           Prebuilt QuicAudioSignalCore and PiccoloOpusCore slices
android/piccolo/          Kotlin SDK (PiccoloCall, PiccoloClient, DeviceAudio, FileAudio, NetworkWatcher) and JNI tests
ts/                       Zero-dependency TypeScript SDK (@getstream/piccolo) for browsers and Node.js
go/                       piccolo SDK, quicmedia transport layer, and self-hosted piccolopb (piccolo.proto + vtproto)
examples/showcase/        3-node Go micro-SFU, start.sh, Web Studio, and iOS SwiftUI app
tests/c/, tools/          C11 sanitizer harness, XCFramework builders, and JNI/sanitizer runners
docs/design/signal-v2.md  Wire protocol and architecture specification
.agents/skills/rust/      Rust FFI/JNI/safety guidelines and verify-rust.sh
```

## Build and Test

These commands match all 6 jobs in [.github/workflows/ci.yml](.github/workflows/ci.yml):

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

## Troubleshooting

- iOS Simulator fails linking `x86_64`: pass `ARCHS=arm64 ONLY_ACTIVE_ARCH=YES` on Apple silicon.
- Local self-signed SFU rejected: pin the dev CA explicitly via `ClientOptions.pinnedAnchor` (iOS), `PiccoloCallConfig.caPem` (Android), `tls.Config.RootCAs` (Go), or `rustls::RootCertStore` (Rust). Never disable TLS verification.
- `Migrate` ignores a cross-host target: cross-host migration is blocked by default to protect resume tokens and JWTs. Opt in via `allowCrossHostMigrate`, `allowMigrate`, `AllowMigrate`, or `migrate_policy`.
- Android sends silence: grant `RECORD_AUDIO` at runtime; without it `DeviceAudio` runs receive-only.
- Browser audio unavailable: WebCodecs (`AudioEncoder`/`AudioDecoder`) and `getUserMedia` require a secure context (`https://`, `http://localhost`, or `http://127.0.0.1`).

## Current Status and Scope

PiccoloRTC is at `0.1.0`. APIs may evolve, and there are no tagged releases yet.

It is audio-only (Opus 48 kHz mono) and SFU-only: signaling models video and screen-share tracks, but there is no video capture, encoding, or rendering, and no peer-to-peer mode, ICE, STUN, TURN, or SDP. SFrame E2EE is not wired yet; iOS throws `PiccoloError.e2eeUnsupported` when `e2ee: true`, mobile and TS clients fail closed if an SFU requires E2EE, and Rust `Client` surfaces `e2ee_enabled` in `AttachedInfo`.

Built-in TypeScript transports are `websocket.ts` (browser/Node) and `node-tcp.ts` (Node TLS/TCP and WSS). WebTransport is not bundled yet; custom datagram connectors plug into `TransportLink`. Rust crates are `publish = false`, the Android AAR builds from source, and iOS XCFrameworks ship `arm64` slices only. Neural Opus features (deep PLC, DRED, OSCE) sit behind an opt-in `neural` feature that is off in shipped builds. There are no UI components.

## License

Apache 2.0. See [LICENSE](LICENSE).
