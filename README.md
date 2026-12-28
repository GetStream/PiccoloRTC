# PiccoloRTC

Voice SDKs for iOS, Android, Web, Node.js, Go, and Rust, built on QUIC.

SFU voice calls don't need ICE, STUN, TURN, or SDP. PiccoloRTC strips voice down to Opus over one QUIC connection, with automatic TLS/TCP and WebSocket fallback when UDP is blocked.

Run `./examples/showcase/start.sh` to try the local demo with a 3-node SFU, Web UI, Go peer, and iOS app. See [examples/showcase/README.md](examples/showcase/README.md).

## Why PiccoloRTC

- **Tiny footprint:** ~311 KiB signaling and media core (~141 KiB gzipped) and ~345 KiB Opus on iOS (~188 KiB gzipped); ~65 KiB gzipped TypeScript with zero runtime dependencies.
- **One connection:** Uses QUIC datagrams on iOS 16+, Android, Go, and Rust, falling back to TLS/TCP and WebSocket on iOS 15, browsers, and locked-down networks. Strict TLS 1.3, no 0-RTT.
- **Hitless SFU moves:** Make-before-break migrations with a 200 ms overlap and packet deduplication. Cross-host moves are blocked by default.
- **Voice-ready audio:** 48 kHz mono Opus with DTX (off by default in browsers), RED and RTX loss recovery on QUIC, adaptive bitrate coupled to RED depth, jitter buffering that holds delayed speech through short TCP stalls, built-in echo cancellation, local per-peer mute, and a hook for external noise cancellation like RNNoise or Krisp.

See [docs/design/signal-v2.md](docs/design/signal-v2.md) for wire framing, state machine rules, telemetry, and exact binary metrics.

## Quick Start

Connect to any SFU speaking Piccolo with a join token (JWT).

### iOS (SwiftPM)

Targets iOS 15+. QUIC runs on iOS 16+; iOS 15 falls back immediately to TLS/TCP and WebSocket. Track `main`:

```swift
.package(url: "https://github.com/GetStream/PiccoloRTC.git", branch: "main")
// .product(name: "PiccoloRTC", package: "PiccoloRTC")
```

```swift
import PiccoloRTC

let call = try PiccoloCall(config: .init(
    auth: .token(jwt),
    url: "sfu.example.com:443",
    callCID: "default:call-1"
))

try await call.join()
await call.audio.setMuted(false)
try await call.send("chat.message", json: ["text": "hi"])
await call.leave()
```

Enable `UIBackgroundModes: audio` for background calls. For custom audio pipelines, use `PiccoloClient` directly.

### Android (Kotlin)

Requires Android 8+ (`minSdk 26`). Build the AAR locally with `cargo-ndk`, the Android SDK, and NDK:

```sh
cd android
./gradlew :piccolo:assembleRelease :piccolo:publishReleasePublicationToBuildRepository
```

Add `android/piccolo/build/repo` as a Maven repository and depend on `io.getstream.piccolo:piccolo:0.1.0`:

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

call.join()
call.audio.setMuted(false)
call.send("chat.message", mapOf("text" to "hi"))
call.close()
```

Request `RECORD_AUDIO` at runtime and run a `microphone|mediaPlayback` foreground service during active calls.

### TypeScript

```ts
import { createBrowserCall } from "@getstream/piccolo/browser";

const call = createBrowserCall({
  url: "wss://sfu.example.com/signal/v2",
  callCid: "default:call-1",
  auth: jwt,
});

await call.join();
await call.audio.setMic(true);
await call.send("chat.message", { text: "hi" });
await call.leave();
call.close();
```

In Node.js, import `createNodePeer` or `NodeConnector` from `@getstream/piccolo/node`. Run `npm run build` inside `ts/` to emit `dist/`.

### Go

```go
call := piccolo.NewCall(piccolo.CallConfig{
	URL:       "sfu.example.com:443",
	CallCID:   "default:call-1",
	Tokens:    piccolo.StaticToken([]byte(jwt)),
	Connector: piccolo.DefaultConnector{TLS: &tls.Config{MinVersion: tls.VersionTLS13}},
	Audio:     piccolo.CallAudioConfig{Publish: true},
})

if err := call.Join(ctx); err != nil {
	return err
}
defer call.Leave(context.Background())

call.Audio.WriteOpus(opusFrame, 960)
```

`github.com/GetStream/PiccoloRTC/go/piccolo` includes `go/piccolopb` in the same module. RED, RTX, and DTX are on by default (`DisableRED`, `DisableRTX`, `DisableDTX`).

### Rust

Crates are `publish = false`; depend on them via git:

```toml
[dependencies]
media-signal = { git = "https://github.com/GetStream/PiccoloRTC.git" }
```

Pass `default-features = false` for the `#![no_std]` sans-IO core. See [crates/media-signal](crates/media-signal).

## Repo layout

```text
crates/              Rust core, FFI, RTP/BWE, shared MediaEngine, jitter buffer, Opus, Android JNI
ios/                 Swift SDK, ObjC bridge, tests, XCFrameworks
android/piccolo/     Kotlin SDK, device/file audio, JNI tests
ts/                  Zero-dependency TypeScript SDK
go/                  Go SDK, quicmedia transport, protobuf schema (piccolopb)
examples/showcase/   3-node Go micro-SFU, Web UI, iOS app, and start.sh
tests/c/, tools/     Sanitizer harness, XCFramework builders, test scripts
docs/design/         Wire protocol spec (signal-v2.md)
```

## Build and test

Matches all 6 jobs in [.github/workflows/ci.yml](.github/workflows/ci.yml):

```sh
./.agents/skills/rust/scripts/verify-rust.sh fast
./.agents/skills/rust/scripts/verify-rust.sh miri
./tools/test-sanitizers.sh
./tools/test-android-jni.sh

xcodebuild test -scheme PiccoloRTC -destination "platform=iOS Simulator,name=iPhone 17"

(cd ts && npm ci && npm run typecheck && npm run build && npm test)
(cd go && go vet ./... && go test -race -count=1 ./...)
(cd examples/showcase/sfu && go vet ./... && go test -race -count=1 ./...)
```

On Apple silicon simulators, pass `ARCHS=arm64 ONLY_ACTIVE_ARCH=YES` because the XCFrameworks are `arm64`-only. Rebuild them with `./tools/build-signal-ios.sh` and `./tools/build-opus-ios.sh`.

For self-signed dev SFUs, pin the CA via `pinnedAnchor`, `caPem`, `tls.Config.RootCAs`, or `rustls::RootCertStore`.

## Status

- Pre-1.0 (`0.1.0`), no git tags yet.
- Audio-only and SFU-only: no video capture, P2P, ICE, STUN, TURN, or SDP.
- Echo cancellation uses platform VoiceProcessingIO on iOS, browser AEC on Web, and Android hardware `AcousticEchoCanceler` with an automatic pure-Rust SIMD AEC3 fallback (`crates/media-aec`, powered by `sonora`).
- No SFrame E2EE or bundled browser WebTransport yet. Rust crates are `publish = false`, the Android AAR builds from source, and iOS XCFrameworks ship `arm64` only.

## License

Apache 2.0. See [LICENSE](LICENSE).
