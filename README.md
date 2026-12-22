# PiccoloRTC

Lightweight real-time audio calls over QUIC, TLS/TCP, and WebSocket (`stream.video.sfu.signal.v2`), written in Rust with Swift (iOS) and Kotlin/JNI (Android) SDKs.

- **iOS signaling core (`QuicAudioSignalCore.xcframework`):** `223.7 KiB` `.a` on disk (`98.9 KiB` gzipped), `113.1 KiB` ARM64 `__TEXT`, `#![no_std]` + `alloc`, 46 exported `_qa_signal_*` symbols.
- **iOS Opus codec (`PiccoloOpusCore.xcframework`):** `345.2 KiB` `.a` on disk (`188.4 KiB` gzipped), `193.5 KiB` ARM64 `__TEXT`, plain `libopus 1.6.1` (float + NEON, no neural weights), 11 exported `_qa_opus_*` symbols.
- **Android library (`io.quicaudio:quicaudio`):** AAR `minSdk 26`, `libquicaudio.so` (~3.41 MB uncompressed `arm64-v8a` with `quinn` + `rustls`/`ring` + `tokio` + plain `libopus` ~154 KiB gzipped per ABI).
- **Zero OS codec dependency:** both iOS and Android bundle the exact same plain `libopus 1.6.1`, giving native in-band FEC (LBRR), real PLC, and explicit DTX/bitrate control without platform `AudioConverter`/`MediaCodec` quirks.
- **1-RTT attach + subscribe:** signaling and media share one connection across QUIC, TLS/TCP, and WSS fallback.

## Design decisions

- **No ICE, STUN, TURN, or SDP.** Client-server SFU model only. If UDP is blocked, the client falls back to TLS/TCP (ALPN `stream-sfu-v2`) or WSS (`/signal/v2`) and tunnels media over the same connection with strict signaling write priority.
- **Decoupled signaling core.** `media-signal` and `QuicAudioSignalCore` have zero Opus or platform audio dependency. Apps that bring their own media engine can use Signal v2 alone.
- **Plain `libopus` everywhere.** Bundling `libopus 1.6.1` without the neural weights adds ~188 KiB gzipped on iOS and ~154 KiB gzipped on Android, and removes OS codec variability (Android's `MediaCodec` Opus encoder only arrived in API 29 and exposes no LBRR FEC or `decode(NULL)` PLC; iOS `AudioToolbox` exposes no LBRR FEC).
- **Fail-closed TLS and E2EE.** `dial_quic`, `dial_tcp`, and `dial_ws` require TLS 1.3 (`ring`) with no 0-RTT early data and no insecure trust mode. `e2ee: true` is rejected until SFrame key management lands.
- **Single `MediaSink`.** `set_media_sink` owns one sink at a time to avoid fan-out locking and slice copying on the media path. Demux by SSRC with `resolve_ssrc` / `resolve_ssrc_media`.
- **Backgrounding belongs to the host app.** Neither iOS nor Android lets a library keep raw sockets alive in the background on its own:
  - **iOS:** enable `UIBackgroundModes: audio` (and `voip` for CallKit/PushKit). Keep an active `.playAndRecord` `AVAudioSession` (via `QASignalAudio`, or owned by CallKit with `managesAudioSession = false`), and start `QASignalNetworkWatcher` so foreground wakeups and Wi-Fi/cellular switches trigger 1-RTT resume.
  - **Android:** run a foreground service (`foregroundServiceType="microphone|mediaPlayback"`) while a call is active. `NetworkWatcher` calls `networkChanged()` automatically on default-network changes and IP renumbering.

## What is here

| Path | What |
|---|---|
| `crates/media-signal` | `#![no_std]` + `alloc` Signal v2 core: hand-coded proto3 codec, varint framing, `CallStateStore`, 6-state FSM, declarative `Publish`/`Subscribe` tracker, plus default `transport` feature (`quinn` QUIC, `tokio-rustls` TCP, WSS, `TunnelMediaConn`, `Client`). |
| `crates/media-signal-ffi` | C ABI (`qa_signal.h`) over the sans-IO `media-signal` engine for iOS and other native hosts. |
| `crates/media-protocol`, `media-rtp`, `media-base` | QST1 framing, RTP/RTCP/RED/NACK parsers, adaptive jitter buffer, mixer, packetizer. |
| `crates/media-codec-opus` | Plain `libopus 1.6.1` bindings (`default = []`; `neural` feature is opt-in and off everywhere here). |
| `crates/media-android`, `android/quicaudio` | Android JNI library (`libquicaudio.so`), Kotlin `SignalV2Client`, `DeviceAudio`, `FileAudio`, `NetworkWatcher`, and host-JVM `-Xcheck:jni` tests (`src/jniTest`). |
| `ios/PiccoloOpus`, `ios/PiccoloOpusCore.xcframework` | 11-function C11 wrapper (`qa_opus.h`) over plain `libopus 1.6.1` for iOS arm64 + simulator. |
| `ios/QuicAudioSignalCore.xcframework`, `ios/QASignalKitBridge` | Prebuilt `no_std` Rust Signal v2 core and Objective-C TLS/ALPN + lock-free SPSC float ring bridge. |
| `ios/QASignalKit`, `ios/QASignalKitTests`, `Package.swift` | SwiftPM package `PiccoloRTC` (product `QuicAudioSignal`, iOS 17+): `QASignalClient`, `QASignalTransport`, `QASignalAudio`, `QASignalNetworkWatcher`, and XCTest suite. |
| `tests/c`, `tools/` | ASan/UBSan/TSan harness (`test-sanitizers.sh`), Android `-Xcheck:jni` runner (`test-android-jni.sh`), and iOS XCFramework build scripts (`build-signal-ios.sh`, `build-opus-ios.sh`). |
| `docs/design/signal-v2.md` | Protocol contract, lifecycle invariants, and wire details. |

## Wire format

Reliable control messages use the same proto3 `SfuRequest` / `SfuEvent` bytes on every transport:

```text
QUIC stream 0 / TLS-TCP:
  [ varint length ] [ proto3 SfuRequest or SfuEvent ]   (first byte >= 0x08)

WSS (/signal/v2):
  1 binary WebSocket message = raw proto3 (64 KiB cap)

Media & ephemeral frames (QUIC datagram, or tunneled on TCP/WSS with first byte < 0x08):
  [ quicvarint flow_id ] [ payload ]
    flow_id = 0  RTP / RFC 2198 RED   (1,400 B payload cap on tunnels)
    flow_id = 1  Compound RTCP        (1,400 B payload cap on tunnels)
    flow_id = 2  QST1 binary stats    (FINAL flushed before Close(LEAVE))
    flow_id = 3  Proto3 SfuEvent      (LiveState ticks, unreliable CustomEvent <= 1,100 B)
```

Reliable `CustomEvent` messages carry `name` (`1..=64 B` UTF-8) and `data` (`<= 4,096 B`) on the control stream; unreliable `CustomEvent` messages carry `data` (`<= 1,100 B`) on `flow_id = 3`.

## Quick start

### Rust

```rust
use std::sync::Arc;
use media_signal::{Client, ClientConfig, DefaultConnector, Track, TrackType};

let connector = Arc::new(DefaultConnector::new(roots)); // Arc<rustls::RootCertStore>
let mut cfg = ClientConfig::new("sfu.example.com:443", "default:call-1", connector);
cfg.tokens = Some(token_provider);
cfg.listener = Some(listener);

let client = Client::new(cfg);
client.join().await?;
client.publish(vec![Track { track_id: 1, track_type: TrackType::Audio, ..Default::default() }]).await?;
client.send_event("chat.ping", b"hi").await?;
client.leave(None).await?;
```

### iOS (SwiftPM)

Add `https://github.com/GetStream/PiccoloRTC.git` and link product `QuicAudioSignal` (iOS 17+).

```swift
import QuicAudioSignal

let client = try QASignalClient()
let watcher = QASignalNetworkWatcher(client: client)
watcher.start()

try await client.join(url: "sfu.example.com:443", callCID: "default:call-1", token: jwtData)
try await client.publish(tracks: [QASignalTrackSpec(trackID: 1, trackType: .audio)])
try await client.sendEvent(name: "chat.ping", data: Data("hi".utf8))

for await event in client.events {
    if case let .attached(info) = event {
        print("attached transport=\(info.transport) gen=\(info.generation)")
    }
}

watcher.stop()
await client.leave()
```

### Android (Kotlin)

```kotlin
import io.quicaudio.NetworkWatcher
import io.quicaudio.SignalV2Client
import io.quicaudio.SignalV2Config

val client = SignalV2Client(
    SignalV2Config(
        url = "sfu.example.com:443",
        callCid = "default:call-1",
        initialToken = jwt,
    )
)
val watcher = NetworkWatcher(context) { client.networkChanged() }
watcher.start()

client.join()
client.sendEvent("chat.ping", "hi".toByteArray())

// On teardown:
watcher.stop()
client.leave()
client.close()
```

## Build and test

```sh
# Rust (no_std core + full workspace + optional TSM)
cargo fmt --all -- --check
cargo clippy -p media-signal --no-default-features --lib -- -D warnings
cargo test -p media-signal --no-default-features --lib
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test -p media-base --features tsm

# C11 pedantic headers + ASan/UBSan (halt_on_error=1) + TSan (qa_signal, SPSC ring, qa_opus)
./tools/test-sanitizers.sh

# iOS XCTest (real Network.framework loopback, PiccoloOpusCore, jitter buffer, QST1, NetworkWatcher)
xcodebuild test -scheme PiccoloRTC \
  -destination 'platform=iOS Simulator,name=iPhone 17' \
  OTHER_SWIFT_FLAGS="-strict-concurrency=complete -warnings-as-errors" \
  OTHER_CFLAGS="-Wall -Wextra -Werror"

# Android Kotlin + real Rust libquicaudio under java -Xcheck:jni (requires JDK + standalone kotlinc)
./tools/test-android-jni.sh

# Rebuild iOS XCFrameworks (clean git commit recommended so SOURCE has no +dirty suffix)
./tools/build-signal-ios.sh
./tools/build-opus-ios.sh
```

## License

Apache 2.0. See [LICENSE](LICENSE).
