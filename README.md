# PiccoloRTC

<img width="1200" height="400" alt="image" src="https://github.com/user-attachments/assets/c518315d-5ac3-4b05-975a-7bdaf2bf7827" />

**Voice SDKs for iOS and Android, built on QUIC.**

SFU voice calls don't need ICE, STUN, TURN, or SDP. PiccoloRTC strips voice down to Opus over one QUIC connection, with automatic TLS/TCP and WebSocket fallback when UDP is blocked.

Run `./examples/showcase/start.sh` to try the local demo with a 3-node SFU, Web UI, Go peer, and iOS app. See [examples/showcase/README.md](examples/showcase/README.md).

## Why PiccoloRTC

We built PiccoloRTC as a WebRTC replacement for [Stream Agents](https://getstream.io/agents/). WebRTC adds ~15 MB to iOS and Android apps, PiccoloRTC is more 10x smaller.

- **Tiny footprint:** entire SDK fits in ~300 KiB on iOS with zero runtime dependencies.
- **One connection:** Uses QUIC datagrams on iOS 16+, Android. Falling back to TLS/TCP and WebSocket on iOS 15 and locked-down networks. Post quantum TLS 1.3 with X25519MLKEM768.
- **Voice-ready audio:** 48 kHz mono Opus with DTX, RED and RTX loss recovery on QUIC, adaptive bitrate coupled to RED depth, jitter buffering that holds delayed speech through short TCP stalls, built-in echo cancellation, local per-peer mute, and a hook for external noise cancellation like RNNoise or Krisp.

## Quick Start

Connect to any SFU speaking Piccolo with a join token (JWT).

### iOS (SwiftPM)

Targets iOS 15+. QUIC runs on iOS 16+; iOS 15 falls back immediately to TLS/TCP and WebSocket. Tagged releases, starting with `1.0.0`, ship from [piccolo-rtc-swift](https://github.com/GetStream/piccolo-rtc-swift), a small package with the Swift sources and a prebuilt XCFramework:

```swift
.package(url: "https://github.com/GetStream/piccolo-rtc-swift.git", from: "1.0.0")
// .product(name: "PiccoloRTC", package: "piccolo-rtc-swift")
```

For unreleased changes, track `main` of this repository instead:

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
```

Enable `UIBackgroundModes: audio` for background calls. For custom audio pipelines, use `PiccoloClient` directly.

### Android (Kotlin)

Requires Android 7+ (`minSdk 24`). Releases ship from [piccolo-rtc-android](https://github.com/GetStream/piccolo-rtc-android) to the [Stream Maven repository](https://browse.stream-io-repo.com/releases/). Add the repository to `settings.gradle.kts`:

```kotlin
dependencyResolutionManagement {
    repositories {
        google()
        mavenCentral()
        maven("https://stream-io-repo.com")
    }
}
```

Then add the dependency:

```kotlin
implementation("io.getstream.piccolo:piccolo-rtc-android:2.1.5")
```

For unreleased changes, build the AAR locally with `cargo-ndk`, the Android SDK, and NDK:

```sh
cd android
./gradlew :piccolo:publishReleasePublicationToBuildRepository
```

Then add `android/piccolo/build/repo` as a Maven repository and depend on `io.getstream.piccolo:piccolo:0.1.0`.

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
```

Request `RECORD_AUDIO` at runtime and run a `microphone|mediaPlayback` foreground service during active calls.


## Jitter buffer

The receiver delays audio a little so that late and repaired packets still play. On QUIC, the Rust core keeps that delay between a minimum and a maximum, set with `HostConfig::playout_delay` or `MediaEngine::set_playout_delay` (ordered transports such as TCP/WSS raise the minimum to at least 60 ms and the maximum to at least 260 ms to ride out stalls). The iOS and Android SDKs do not expose it yet.

| Receiver | Minimum | Maximum | Why |
| --- | ---: | ---: | --- |
| User | 40 ms | 200 ms | The default. A person notices added delay more than a rare glitch. |
| Voice agent | 160 ms | 300 ms | Fewer words lost to speech recognition, for about 120 ms more delay on a clean link. |

```rust
use piccolo::host::{HostConfig, PlayoutDelay}; // crate `media-android`

// User: low-latency default (40 to 200 ms)
let user_config = HostConfig {
    playout_delay: PlayoutDelay { min_ms: 40, max_ms: 200 }, // PlayoutDelay::DEFAULT
    ..HostConfig::default()
};

// Voice agent: wait longer so late and repaired frames reach ASR (160 to 300 ms)
let agent_config = HostConfig {
    playout_delay: PlayoutDelay { min_ms: 160, max_ms: 300 },
    ..HostConfig::default()
};
```

When driving `MediaEngine` directly in `media-base`:

```rust
use media_base::jitter::PlayoutDelay;

// User
engine.set_playout_delay(PlayoutDelay { min_ms: 40, max_ms: 200 });

// Voice agent
engine.set_playout_delay(PlayoutDelay { min_ms: 160, max_ms: 300 });
```

Measured with [webrtc-compare](bench/webrtc-compare/README.md) over four lossy scenarios (`burst_5pct`, `burst_15pct_reorder`, `long_haul`, `network_change`), 14 or 15 runs per setting of 37 words each:

| Delay range | Word error rate | Mean WB-PESQ | Median latency, `burst_5pct` |
| --- | ---: | ---: | ---: |
| 40 to 200 ms | 4.0% | 2.64 | 164 ms |
| 100 to 300 ms | 4.1% | 2.85 | 180 ms |
| 160 to 300 ms | 1.5% | 2.89 | 225 ms |
| 200 to 400 ms | 1.6% | 2.96 | 267 ms |

The minimum matters most. In these runs, going above 160 ms added delay without fewer word errors.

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

See the [WebRTC comparison](bench/webrtc-compare/README.md) and [audio integrity checks](bench/audio-integrity/README.md) for audio benchmarks.

Local checks for the six jobs in [.github/workflows/ci.yml](.github/workflows/ci.yml):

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

## Release

Push a version tag without a `v` prefix, such as `1.0.0` or `1.1.0-beta.1`. The tag releases both iOS and Android.

**iOS:** [release-ios.yml](.github/workflows/release-ios.yml) builds the XCFramework and publishes the same version to [piccolo-rtc-swift](https://github.com/GetStream/piccolo-rtc-swift). It pushes there with the `PICCOLO_RTC_SWIFT_DEPLOY_KEY` secret, a deploy key with write access to that repository only.

**Android:** [release-android.yml](.github/workflows/release-android.yml) attaches the AAR to the GitHub release and starts the publish workflow in [piccolo-rtc-android](https://github.com/GetStream/piccolo-rtc-android). After an approval there, the version is published to `https://stream-io-repo.com`. A version with a suffix, such as `1.1.0-beta.1`, is published to `https://snapshots.stream-io-repo.com` as `1.1.0-beta.1-SNAPSHOT`.

## Status

- Tagged releases (`0.1.0`, `1.0.0`, `1.0.1`).
- Audio-only and SFU-only: no video capture, P2P, ICE, STUN, TURN, or SDP.
- Echo cancellation uses platform VoiceProcessingIO on iOS and Android hardware `AcousticEchoCanceler` with an automatic pure-Rust SIMD AEC3 fallback (`crates/media-aec`, powered by `sonora`).
- No SFrame E2EE yet. Rust crates are `publish = false`, and iOS XCFrameworks ship `arm64` only.

## License

Apache 2.0. See [LICENSE](LICENSE).
