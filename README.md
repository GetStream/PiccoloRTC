# PiccoloRTC

Voice SDKs for iOS, Android, Web/Node, Go, and Rust, built on QUIC and a ~223 KiB `#![no_std]` signaling core.

If you only talk to an SFU, most of WebRTC is dead weight. There is no peer-to-peer path to negotiate, so you don't need ICE, STUN, TURN, or SDP offer/answer. PiccoloRTC keeps what an SFU voice call actually needs: RTP/RTCP, plain `libopus 1.6.1`, adaptive jitter buffering, and a small signaling state machine over one QUIC connection. When UDP is blocked, it falls back to TLS/TCP and WebSocket on the same protocol and keeps carrying audio.

To try it locally against a 3-node Go micro-SFU, a Web Studio, an automated Go peer, and an iOS app, run `./examples/showcase/start.sh` (see [examples/showcase/README.md](examples/showcase/README.md)).

## Quick Start

All examples connect to an SFU speaking `stream.video.sfu.piccolo` with a join token (JWT).

### iOS (SwiftPM)

Targets iOS 15+. QUIC datagrams run on iOS 16+; on iOS 15, the SDK skips QUIC immediately and connects over TLS/TCP or WSS. There are no tagged releases yet, so track `main`:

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
        print("\(state.connection) \(state.transport?.rawValue ?? "-") \(state.participants.count) online")
    }
}

try await call.join()
await call.audio.setMuted(false)
try await call.send("chat.message", json: ["text": "hello from iOS"])

await call.leave()
```

`PiccoloCall` wires up `AudioEngine`, `NetworkWatcher`, and `QST1` stats. Drop down to `PiccoloClient` (or implement `PiccoloAudioAdapter`) if you bring your own audio pipeline.

### Android (Kotlin)

Requires `minSdk 26`. The AAR isn't on Maven Central yet, so build it locally with `cargo-ndk`, the Android SDK, and the NDK (`CARGO_HOME`, `RUSTUP_HOME`, and `ANDROID_HOME` set; `ANDROID_NDK_HOME` is optional if the NDK sits under the SDK):

```sh
cd android
./gradlew :piccolo:assembleRelease -Ppiccolo.abis=arm64-v8a
./gradlew :piccolo:publishReleasePublicationToBuildRepository
```

Point Gradle at `android/piccolo/build/repo` and add `implementation("io.getstream.piccolo:piccolo:0.1.0")`:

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
    println("${state.connection} ${state.transport} ${state.participants.size} online")
}

call.join()
call.audio.setMuted(false)
call.send("chat.message", mapOf("text" to "hello from Android"))

unsub()
call.close()
```

State callbacks run on the main thread. Request `RECORD_AUDIO` at runtime; without it, `DeviceAudio` stays receive-only. Custom audio pipelines can skip `DeviceAudio` and feed `PiccoloClient` directly via `AudioIO` (`pushCapture` and `pullRender`).

### TypeScript

Zero runtime dependencies. Works in browsers, Node 22.6+, Bun, and Deno (`npm run build` in `ts/` emits `dist/` JS and `.d.ts` files for package consumers):

```ts
import { createBrowserCall } from "@getstream/piccolo/browser";

const call = createBrowserCall({
  url: "wss://sfu.example.com/signal/v2",
  callCid: "default:call-1",
  auth: jwt, // string, Uint8Array, JSON object, or async refresh function
});

call.subscribe((state) => {
  console.log(`${state.connection} rx ${state.audio.levels.rx}% ${state.participants.length} online`);
});

await call.join();
await call.audio.setMic(true); // or call.audio.setTone(true) without a mic
await call.send("chat.message", { text: "hello from web" });

await call.leave();
call.close();
```

In Node.js, use `createNodePeer` or `NodeConnector` from `@getstream/piccolo/node` for TLS/TCP (`ALPN: stream-sfu-v2`, TLS 1.3) with WSS fallback.

### Go

`github.com/GetStream/PiccoloRTC/go/piccolo` self-hosts `go/piccolopb`, so it doesn't pull in any private modules:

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
		fmt.Printf("%s g%d %d online\n", s.Connection, s.Generation, len(s.Participants))
	})
	call.Audio.OnAudio(func(pkt piccolo.InboundAudioPacket) {
		// Parsed, routed, deduplicated Opus RTP packet
	})
	if err := call.Join(ctx); err != nil {
		return err
	}
	defer call.Leave(context.Background())

	call.Audio.WriteOpus(opusFrame, 960) // 20 ms at 48 kHz
	return call.Send(ctx, "chat.message", map[string]string{"text": "hello from Go"})
}
```

RED, RTX, and DTX are on by default; opt out with `DisableRED`, `DisableRTX`, and `DisableDTX` on `CallAudioConfig`.

### Rust

Crates are `publish = false` for now, so pull them from git:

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
client.publish(vec![Track {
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
    layers: vec![Layer { ssrc: 0x1234_5678, ..Default::default() }],
    ..Default::default()
}]).await?;
client.send_event("chat.ping", b"hi").await?;
client.leave(None).await?;
```

Pass `default-features = false` if you only want the `#![no_std]` + `alloc` sans-IO core.

## How it works

**Transport and recovery.** Every client connects over a single link and falls back from QUIC to TLS/TCP to WSS with strict TLS 1.3 and no 0-RTT early data. Planned SFU moves run make-before-break: the target node gets remote speakers first, the client opens `Attach(Resume, gen + 1)` while the old link stays live, overlaps for 200 ms with packet deduplication, and closes the old link with `REPLACED`. Cross-host migrations are blocked by default so tokens can't leak to an unexpected host. Opt in with `allowCrossHostMigrate` (iOS, Android, TS), `allowMigrate` (TS), `AllowMigrate` (Go), or `migrate_policy` (Rust).

**Audio and DSP.** All SDKs default to `video-sfu`'s audio setup: Opus 48 kHz mono (`PT 111`, 32 kbps, `minptime=10;useinbandfec=1`, DTX on), plain `libopus 1.6.1` on mobile and WebCodecs in browsers. Over QUIC, senders pack RFC 2198 RED (`PT 63`, 2 prior frames) and answer NACKs with separate-SSRC RFC 4588 RTX (`PT 112`). RED is skipped on TCP and WSS, and receivers always decode inbound RED and RTX even in listen-only mode. Built-in platform AEC is on by default (`setEchoCancellation`), `setProcessor` drops in external noise cancellation (RNNoise, Krisp, etc.), and `setParticipantMuted` mutes peers locally without wire traffic. Rust and Android share a zero-allocation NetEQ-style adaptive jitter buffer; iOS and Web use bounded reorder buffers.

**Mobile backgrounding.** On iOS, enable `UIBackgroundModes: audio` (plus `voip` for CallKit/PushKit); set `managesAudioSession = false` if CallKit owns `AVAudioSession`. On Android, run a foreground service with `microphone|mediaPlayback` and request `RECORD_AUDIO` at runtime. `NetworkWatcher` runs by default on both platforms.

**Footprint.** On `ios-arm64`, `QuicAudioSignalCore.xcframework` is ~223 KiB on disk (~100 KiB gzipped, 46 `_qa_signal_*` exports) and `PiccoloOpusCore.xcframework` is ~345 KiB (~188 KiB gzipped, 11 `_qa_opus_*` exports). The TypeScript SDK is ~64 KiB gzipped before minification with zero runtime dependencies. Exact byte counts, CI ceilings, the wire frame registry, `QST1` layout, and state machine rules live in [docs/design/signal-v2.md](docs/design/signal-v2.md).

## Repo layout

```text
crates/              Rust workspace: media-signal, media-signal-ffi, media-protocol,
                     media-rtp, media-base, media-codec-opus, media-android
ios/                 Swift SDK (PiccoloRTC), ObjC bridge, tests, and prebuilt XCFrameworks
android/piccolo/     Kotlin SDK, JNI bridge, DeviceAudio/FileAudio, and JNI tests
ts/                  Zero-dependency TypeScript SDK (@getstream/piccolo)
go/                  Go SDK (piccolo), quicmedia transport, and self-hosted piccolopb
examples/showcase/   3-node Go micro-SFU, Web Studio, iOS SwiftUI app, and start.sh
tests/c/, tools/     C11 sanitizer harness, XCFramework builders, and test scripts
docs/design/         Wire protocol and architecture spec (signal-v2.md)
.agents/skills/rust/ Rust FFI/safety notes and verify-rust.sh
```

## Build and test

These match the 6 jobs in [.github/workflows/ci.yml](.github/workflows/ci.yml):

```sh
./.agents/skills/rust/scripts/verify-rust.sh fast
./.agents/skills/rust/scripts/verify-rust.sh miri
./tools/test-sanitizers.sh
./tools/test-android-jni.sh

SIM_ID=$(xcrun simctl list devices available -j | python3 -c 'import json,sys; d=json.load(sys.stdin)["devices"]; print(next(x["udid"] for k,v in sorted(d.items(), reverse=True) if "iOS" in k for x in v if x["name"].startswith("iPhone")))')
xcodebuild test -scheme PiccoloRTC \
  -destination "platform=iOS Simulator,id=$SIM_ID" \
  OTHER_SWIFT_FLAGS="-strict-concurrency=complete -warnings-as-errors" \
  OTHER_CFLAGS="-Wall -Wextra -Werror"

(cd ts && npm ci && npm run typecheck && npm run build && npm test)
(cd go && test -z "$(go run mvdan.cc/gofumpt@latest -l .)" && go vet ./... && go test -race -count=1 ./...)
(cd examples/showcase/sfu && go vet ./... && go test -race -count=1 ./...)

# Rebuild iOS XCFrameworks
./tools/build-signal-ios.sh
./tools/build-opus-ios.sh
```

On Apple silicon, the prebuilt iOS XCFrameworks are `arm64`-only, so pass `ARCHS=arm64 ONLY_ACTIVE_ARCH=YES` when building apps for the Simulator. Against a local self-signed SFU, pin the dev CA with `ClientOptions.pinnedAnchor` (iOS), `PiccoloCallConfig.caPem` (Android), `tls.Config.RootCAs` (Go), or `rustls::RootCertStore` (Rust) rather than disabling TLS checks.

## Status

- Early `0.1.0` release: APIs are still moving and there are no git tags yet.
- Audio-only and SFU-only. Signaling models video and screen-share tracks, but there is no video capture or rendering, and no P2P, ICE, STUN, TURN, or SDP.
- No SFrame E2EE yet. Clients fail closed if `e2ee: true` is passed or an SFU requires it.
- Rust crates are `publish = false`, the Android AAR builds from source, iOS XCFrameworks ship `arm64` only, and browser WebTransport isn't bundled yet (plug in a custom `TransportLink` if you need it).

## License

Apache 2.0. See [LICENSE](LICENSE).
