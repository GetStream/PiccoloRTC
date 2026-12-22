# PiccoloRTC Showcase

An end-to-end local call demo pairing a two-node Go micro-SFU (`sfu-a` and `sfu-b`) and an automated Go SDK peer (`aria`) with an iOS SwiftUI app built on `PiccoloRTC`.

## What it demonstrates

- **Strict TLS 1.3 with CA pinning.** The iOS app fetches the micro-SFU's local root CA from `GET /ca.der` and pins it via `ClientOptions.pinnedAnchor` without disabling certificate verification.
- **Multi-transport audio & signaling.** Join over `auto`, `quic`, `tcp`, or `wss` (`TransportMode`), carrying Opus audio and control messages on a single connection.
- **Live make-before-break migration.** Move a session between `sfu-a` and `sfu-b` or switch transports (`quic`, `tcp`, `wss`) mid-call without dropping audio, plus manual `networkChanged()` testing.
- **Call state & live quality.** Materializes `state_snapshot` + `state_delta` updates alongside 5-bit audio levels, dominant speaker detection, speaking indicators, and 2-bit connection quality (unreliable `call.telemetry` custom event over `FLOW_EPHEMERAL`), with simulated quality overrides (`excellent`, `good`, `fair`, `poor`).
- **Moderation & ask-for-permission.** Mute/unmute, pin/unpin, backstage toggle, kick, and an ask-for-permission flow where a participant sends a reliable `permission.request` event and a built-in moderator panel approves or denies it via `POST /permission`.
- **Bundled Opus controls & QST1 playout stats.** Live microphone mute/unmute, Opus bitrate (`16k`/`24k`/`32k`), DTX toggle, and in-band FEC packet-loss hints (`0%`/`10%`/`25%`) via `AudioEngine`, with periodic `1s` QST1 reports and a `FINAL` report on leave compared side-by-side with SFU-reported `last_qst1`.
- **Reliable & unreliable CustomEvents.** Send reliable `chat.message` events (answered by `aria` with `aria.reply`) and unreliable `reaction.burst` events (answered with `aria.reaction`).

## 1. Start the local micro-SFU

From the repository root:

```sh
cd examples/showcase/sfu && GOPRIVATE=github.com/GetStream/* go run .
```

This starts `sfu-a`, `sfu-b`, the automated `aria` peer, and the local control HTTP server on `http://127.0.0.1:14545`.

## 2. Open and run the iOS app

### In Xcode

1. Open `examples/showcase/ios/PiccoloShowcase.xcodeproj` in Xcode (15+ / iOS 17+ SDK).
2. Select the `PiccoloShowcase` scheme and an **iPhone 17** simulator.
3. Press **Run** (`Cmd+R`), then tap **Join Call**.

### From the command line

Build for an iPhone 17 simulator with strict concurrency enabled:

```sh
xcodebuild \
  -project examples/showcase/ios/PiccoloShowcase.xcodeproj \
  -scheme PiccoloShowcase \
  -destination 'platform=iOS Simulator,name=iPhone 17' \
  SWIFT_SUPPRESS_WARNINGS=NO \
  OTHER_SWIFT_FLAGS="-strict-concurrency=complete -warnings-as-errors" \
  build
```

The Xcode project links the local `PiccoloRTC` SwiftPM product at `../../..` and needs no signing team for Simulator builds. Its `Info.plist` limits the ATS HTTP exception strictly to `127.0.0.1` for fetching `/ca.der` and talking to the local control API.

## 3. Open and run the web showcase

Zero dependencies and no build step (Node 22.6+):

```sh
node examples/showcase/web/server.ts --port 14546 --control http://127.0.0.1:14545
```

Open `http://127.0.0.1:14546` and click **Join Call**. The dev server strips TypeScript on the fly via `node:module`'s `stripTypeScriptTypes`, proxies `/api/*` to the Go control server, and bridges `/ws?target=...` to the micro-SFU's pinned-CA WSS endpoint. Pass a direct `wss://` URL in the top bar to connect directly to a public-CA SFU via `@getstream/piccolo/browser`.

## Control HTTP API (`http://127.0.0.1:14545`)

| Method & Path | Request / Response | Purpose |
| --- | --- | --- |
| `GET /ca.der` | Response: raw DER-encoded CA certificate | Pinned via `ClientOptions.pinnedAnchor` |
| `GET /status` | Response: `call_cid`, `nodes[]`, `quality_override`, `sessions[]`, `pending_permissions[]` | Inspect active call state, QST1 reports, and pending permission requests |
| `POST /migrate` | `{"session_id","target":"sfu-a"\|"sfu-b","transport":"quic"\|"tcp"\|"wss"}` | Trigger live SFU/transport migration |
| `POST /moderate` | `{"session_id","action":"mute"\|"unmute"\|"pin"\|"unpin"\|"kick"\|"backstage_on"\|"backstage_off"}` | Run moderation actions on a participant |
| `POST /permission` | `{"session_id","action":"approve"\|"deny"}` | Approve or deny a pending mic permission request |
| `POST /quality` | `{"level":"excellent"\|"good"\|"fair"\|"poor"}` | Override simulated connection quality in `call.telemetry` |

## CustomEvents (UTF-8 JSON `data`)

| Event Name | Delivery | Direction & Behavior |
| --- | --- | --- |
| `permission.request` | Reliable | Client requests microphone permission; SFU broadcasts `permission.requested` |
| `permission.granted` / `permission.denied` | Reliable | SFU notifies the call after moderator calls `POST /permission` |
| `chat.message` | Reliable | Client sends a chat message; `aria` replies with reliable `aria.reply` |
| `reaction.burst` | Unreliable | Client sends a burst reaction; `aria` replies with unreliable `aria.reaction` |
| `call.telemetry` | Unreliable | Live speaker, audio level (0–31), and connection quality (0–3) updates |
