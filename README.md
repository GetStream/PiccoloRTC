# PiccoloRTC

QUIC-native voice SDKs for iOS, Android, Web/Node, Go, and Rust, built around a ~223 KiB `#![no_std]` signaling core.

SFU voice calls don't need ICE, STUN, TURN, or SDP. PiccoloRTC sends RTP/RTCP, plain `libopus`, and a small signaling state machine over one QUIC connection, falling back to TLS/TCP and WebSocket when UDP is blocked.

Run `./examples/showcase/start.sh` to try it locally with a 3-node Go micro-SFU, Web UI, Go peer, and iOS app ([examples/showcase/README.md](examples/showcase/README.md)).

## Essentials

- **Transport:** One connection, QUIC datagrams (iOS 16+, Android, Go, Rust) with automatic TLS/TCP and WSS fallback (iOS 15, browsers, restricted networks). Strict TLS 1.3, no 0-RTT.
- **Migration:** Make-before-break SFU moves with a 200 ms overlap and packet dedup. Cross-host migrations are off by default.
- **Audio & DSP:** 48 kHz mono Opus (`libopus 1.6.1` on mobile, WebCodecs in browsers), DTX, RED and separate-SSRC RTX on QUIC, NetEQ-style adaptive jitter buffer (Rust/Android), built-in AEC (`setEchoCancellation`), `setProcessor` hook for RNNoise/Krisp, and local `setParticipantMuted`.
- **Footprint:** ~223 KiB signaling core (~100 KiB gz) and ~345 KiB Opus (~188 KiB gz) on `ios-arm64`; ~64 KiB gz zero-dep TypeScript.
- **Spec:** Wire format, state machine, `QST1` telemetry, and exact binary numbers live in [docs/design/signal-v2.md](docs/design/signal-v2.md).

## Quick Start

All examples connect to an SFU speaking `stream.video.sfu.piccolo` with a JWT.

### iOS (SwiftPM, iOS 15+)

QUIC datagrams run on iOS 16+; iOS 15 skips QUIC and connects over TLS/TCP or WSS. Track `main` (no tagged releases yet):

```swift
.package(url: "https://github.com/GetStream/PiccoloRTC.git", branch: "main")
// .product(name: "PiccoloRTC", package: "PiccoloRTC")
```

```swift
import PiccoloRTC

let call = try PiccoloCall(config: .init(
    auth: .token(jwt), url: "sfu.example.com:443", callCID: "default:call-1"
))
try await call.join()
await call.audio.setMuted(false)
try await call.send("chat.message", json: ["text": "hi"])
await call.leave()
```

Enable `UIBackgroundModes: audio` for background calls (set `managesAudioSession = false` for CallKit). Use `PiccoloClient` directly for custom audio pipelines.

### Android (Kotlin, minSdk 26)

Build the AAR locally with `cargo-ndk`, the Android SDK, and NDK, then depend on `io.getstream.piccolo:piccolo:0.1.0` from `android/piccolo/build/repo`:

```sh
cd android && ./gradlew :piccolo:assembleRelease :piccolo:publishReleasePublicationToBuildRepository
```

```kotlin
import io.getstream.piccolo.*

val call = PiccoloCall(
    PiccoloCallConfig(url = "sfu.example.com:443", callCid = "default:call-1", auth = PiccoloAuth.token(jwt)),
    context,
)
call.join()
call.audio.setMuted(false)
call.send("chat.message", mapOf("text" to "hi"))
call.close()
```

Request `RECORD_AUDIO` at runtime and run a `microphone|mediaPlayback` foreground service during active calls.

### TypeScript

Zero runtime dependencies. `npm run build` in `ts/` outputs `dist/` JS and `.d.ts` files.

```ts
import { createBrowserCall } from "@getstream/piccolo/browser";

const call = createBrowserCall({ url: "wss://sfu.example.com/signal/v2", callCid: "default:call-1", auth: jwt });
await call.join();
await call.audio.setMic(true);
await call.send("chat.message", { text: "hi" });
await call.leave();
call.close();
```

In Node.js, use `createNodePeer` or `NodeConnector` from `@getstream/piccolo/node` for TLS/TCP with WSS fallback.

### Go

`github.com/GetStream/PiccoloRTC/go/piccolo` self-hosts `go/piccolopb` (no private module dependency). RED, RTX, and DTX are on by default (`DisableRED`, `DisableRTX`, `DisableDTX`).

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

### Rust

Crates are `publish = false`; depend on them via git (`default-features = false` for the `#![no_std]` + `alloc` core). See [crates/media-signal](crates/media-signal).

```toml
[dependencies]
media-signal = { git = "https://github.com/GetStream/PiccoloRTC.git" }
```

## Repo layout

```text
crates/              media-signal, media-signal-ffi, media-protocol, media-rtp,
                     media-base, media-codec-opus, media-android
ios/                 PiccoloRTC Swift SDK, ObjC bridge, tests, XCFrameworks
android/piccolo/     Kotlin SDK, JNI bridge, DeviceAudio/FileAudio, JNI tests
ts/                  Zero-dependency TypeScript SDK (@getstream/piccolo)
go/                  piccolo SDK, quicmedia transport, self-hosted piccolopb
examples/showcase/   3-node Go micro-SFU, Web UI, iOS app, and start.sh
tests/c/, tools/     Sanitizers, XCFramework builders, and test scripts
docs/design/         signal-v2.md wire spec
```

## Build and test

Matches all 6 jobs in [.github/workflows/ci.yml](.github/workflows/ci.yml):

```sh
./.agents/skills/rust/scripts/verify-rust.sh fast
./.agents/skills/rust/scripts/verify-rust.sh miri
./tools/test-sanitizers.sh
./tools/test-android-jni.sh

SIM_ID=$(xcrun simctl list devices available -j | python3 -c 'import json,sys; d=json.load(sys.stdin)["devices"]; print(next(x["udid"] for k,v in sorted(d.items(), reverse=True) if "iOS" in k for x in v if x["name"].startswith("iPhone")))')
xcodebuild test -scheme PiccoloRTC -destination "platform=iOS Simulator,id=$SIM_ID" \
  OTHER_SWIFT_FLAGS="-strict-concurrency=complete -warnings-as-errors" \
  OTHER_CFLAGS="-Wall -Wextra -Werror"

(cd ts && npm ci && npm run typecheck && npm run build && npm test)
(cd go && test -z "$(go run mvdan.cc/gofumpt@latest -l .)" && go vet ./... && go test -race -count=1 ./...)
(cd examples/showcase/sfu && go vet ./... && go test -race -count=1 ./...)

# Rebuild iOS XCFrameworks
./tools/build-signal-ios.sh
./tools/build-opus-ios.sh
```

On Apple silicon simulators, pass `ARCHS=arm64 ONLY_ACTIVE_ARCH=YES` (XCFrameworks are `arm64`-only). For self-signed dev SFUs, pin the CA (`pinnedAnchor`, `caPem`, `tls.Config.RootCAs`, or `rustls::RootCertStore`).

## Status

- `0.1.0`, no git tags yet; APIs are still moving.
- Audio-only and SFU-only (no video capture/rendering, P2P, ICE, STUN, TURN, or SDP).
- No SFrame E2EE or bundled browser WebTransport yet (clients fail closed on E2EE). Rust crates are `publish = false`, the Android AAR builds from source, and iOS XCFrameworks ship `arm64` only.

## License

Apache 2.0. See [LICENSE](LICENSE).
