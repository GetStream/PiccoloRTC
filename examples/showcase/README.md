# PiccoloRTC Showcase

Local multi-node call demo pairing a 3-node Go micro-SFU (`sfu-a`, `sfu-b`, `sfu-c`) and an automated Go SDK peer (`aria`, built on `piccolo.NewCall`) with a zero-build Web Studio (`createBrowserCall`) and an iOS SwiftUI app (`PiccoloCall`).

## Quick Start

From the repository root:

```sh
./examples/showcase/start.sh
```

This builds the micro-SFU and starts the 3-node cluster (`sfu-a` on `:14543`, `sfu-b` on `:14544`, `sfu-c` on `:14547`, control HTTP on `:14545`) alongside the Web Studio on `http://127.0.0.1:14546`. It waits for both to become healthy and shuts them down cleanly on `Ctrl+C`.

Open `http://127.0.0.1:14546` and click **Join Call**.

## Manual Setup

### 1. Start the 3-node micro-SFU

```sh
cd examples/showcase/sfu && go run .
```

This starts `sfu-a` (`127.0.0.1:14543`), `sfu-b` (`127.0.0.1:14544`), `sfu-c` (`127.0.0.1:14547`), the automated `aria` peer, and the control API on `http://127.0.0.1:14545`. No `GOPRIVATE` setup is needed because `go/piccolopb` is self-hosted in this repo.

### 2. Start the Web Studio (Node 22.6+, zero build)

```sh
node examples/showcase/web/server.ts --port 14546 --control http://127.0.0.1:14545
```

The server strips TypeScript on the fly via `node:module`'s `stripTypeScriptTypes`, proxies `/api/*` to the Go control server, and bridges `/ws?target=...` to the micro-SFU's pinned-CA WSS endpoint.

### 3. Run the iOS SwiftUI App

Open `examples/showcase/ios/PiccoloShowcase.xcodeproj` in Xcode (iOS 15+ deployment target), pick any iPhone simulator, and press **Run** (`Cmd+R`).

Or build from the CLI. The prebuilt XCFrameworks ship `arm64` slices only, so pass `ARCHS=arm64` on Apple silicon:

```sh
SIM_ID=$(xcrun simctl list devices available -j | python3 -c 'import json,sys; d=json.load(sys.stdin)["devices"]; print(next(x["udid"] for k,v in sorted(d.items(), reverse=True) if "iOS" in k for x in v if x["name"].startswith("iPhone")))')

xcodebuild \
  -project examples/showcase/ios/PiccoloShowcase.xcodeproj \
  -scheme PiccoloShowcase \
  -destination "platform=iOS Simulator,id=$SIM_ID" \
  ARCHS=arm64 ONLY_ACTIVE_ARCH=YES CODE_SIGNING_ALLOWED=NO \
  build
```

The app pins the local SFU's root CA fetched from `GET /ca.der` via `ClientOptions.pinnedAnchor` without disabling TLS verification. `Info.plist` limits the ATS HTTP exception strictly to `127.0.0.1`.

## What You Can Test Live

### Telemetry HUD (Web & iOS)

- Latency (RTT): live round-trip echo (`metrics.ping` → `metrics.pong`) with rolling avg/min/max and SVG sparkline on Web, plus SFU-side `last_qst1` RTT.
- Jitter and buffer: RFC 3550 interarrival jitter (ms), playout buffer depth, underrun count, and sequence gap count.
- Bitrate RX / TX: instantaneous RX and TX kbps (computed from `peer.mediaCounters` on Web and `/status` deltas on iOS), packet totals, and duplicate drops.
- Audio level: live RX/TX VU meters (`%` and `dB` on Web, segmented bars on iOS).

### Event Log

Millisecond-timestamped (`HH:MM:SS.mmm`) stream of lifecycle, state, custom-event, and error entries. Web includes `All` / `Conn` / `State` / `Events` / `Errors` filters and Clear; iOS shows an inline collapsible panel (open by default) and a Cluster sheet log.

### Resilience & Migration

Handover triggers `networkChanged()` make-before-break migration (`gen + 1`). Drop Link (`POST /drop`) abruptly cuts the active transport socket while keeping the session alive so you can watch `attached` → `reconnecting` → `attached` (`g+1`) recovery live with reconnect timing in milliseconds. Migrate moves any participant across `sfu-a`, `sfu-b`, and `sfu-c`, and Drain (`POST /drain`) evacuates a node while updating `prewarms_completed`, `migrations_completed`, and `uplink_dups_deduped`.

### Audio, Permissions, and Moderation

You can publish from a live microphone or use Test Tone (Web synthetic Opus chime via `createToneSource`, no mic required). Join in Listen-only mode to test Raise Hand (`permission.request`) followed by moderator Approve or Deny (`POST /permission`). Per-participant menus support Mute/Unmute, Pin/Unpin, Backstage/Stage, Drop Link, and Kick, and the quality control overrides simulated cluster quality (`Auto`, `Excellent`, `Good`, `Fair`, `Poor`).

See [CustomEvents](#customevents) below for chat, reactions, RTT pings, and the 48 KiB large-event test button.

## Control HTTP API (`http://127.0.0.1:14545`)

| Method & Path | Request / Response | Purpose |
| --- | --- | --- |
| `GET /ca.der` | Response: raw DER-encoded root CA | Pinned via `ClientOptions.pinnedAnchor` |
| `GET /status` | Response: JSON snapshot of `call_cid`, `nodes`, `quality_override`, `sessions` (media counters + `last_qst1`), `pending_permissions`, and `continuity` | Full cluster, media, and QST1 telemetry snapshot |
| `POST /migrate` | `{"session_id","target":"sfu-a"\|"sfu-b"\|"sfu-c","transport":"quic"\|"tcp"\|"wss"}` | Trigger live SFU/transport migration |
| `POST /drain` | `{"node":"sfu-a"\|"sfu-b"\|"sfu-c","transport":"auto"\|"quic"\|"tcp"\|"wss"}` | Pre-warm targets and migrate all sessions off a node |
| `POST /drop` | `{"session_id"}` | Abruptly cut the active transport without closing the session |
| `POST /moderate` | `{"session_id","action":"mute"\|"unmute"\|"pin"\|"unpin"\|"kick"\|"backstage_on"\|"backstage_off"}` | Run moderation actions on a participant |
| `POST /permission` | `{"session_id","action":"approve"\|"deny"}` | Approve or deny a pending mic permission request |
| `POST /quality` | `{"level":""\|"excellent"\|"good"\|"fair"\|"poor"}` | Override simulated connection quality (`""` = Auto) |

## CustomEvents

Payloads are UTF-8 JSON unless noted:

- `permission.request` (reliable): client requests mic access; SFU broadcasts `permission.requested`.
- `permission.granted` / `permission.denied` (reliable): SFU notifies the call after a moderator calls `POST /permission`.
- `chat.message` (reliable): client sends chat text; `aria` replies with reliable `aria.reply`.
- `reaction.burst` (unreliable): client sends an emoji burst; `aria` replies with unreliable `aria.reaction`.
- `large.from-web` / `large.from-ios` (reliable, binary): 48 KiB test payload exercising QUIC uni-streams or `0x30` fragmentation.
- `metrics.ping` / `metrics.pong` (unreliable or reliable): sender-only RTT echo, not broadcast to other peers.
- `call.telemetry` (unreliable): live dominant speaker, 5-bit audio levels (0..31), and 2-bit connection quality (0..3).
