# PiccoloRTC Showcase

An end-to-end local multi-node call demo pairing a **3-node Go micro-SFU** (`sfu-a`, `sfu-b`, `sfu-c`) and an automated Go SDK peer (`aria`, built on `piccolo.NewCall`) with both a **zero-build Web Studio** (`createBrowserCall`) and an **iOS SwiftUI app** (`PiccoloCall`).

## Quick Start (1 Command)

From the repository root:

```sh
./examples/showcase/start.sh
```

This builds the micro-SFU, starts the 3-node cluster (`sfu-a` `:14543`, `sfu-b` `:14544`, `sfu-c` `:14547`, control HTTP `:14545`), launches the Web Studio (`http://127.0.0.1:14546`), waits for both to become healthy, and stops them cleanly on `Ctrl+C`.

Open **http://127.0.0.1:14546** and click **Join Call**.

## Manual Setup

### 1. Start the 3-node micro-SFU

```sh
cd examples/showcase/sfu && go run .
```

Starts `sfu-a` (`127.0.0.1:14543`), `sfu-b` (`127.0.0.1:14544`), `sfu-c` (`127.0.0.1:14547`), the automated `aria` peer, and the control API on `http://127.0.0.1:14545`. No `GOPRIVATE` setup is needed (`go/piccolopb` is self-hosted in this repo).

### 2. Start the Web Studio (Node 22.6+, zero build)

```sh
node examples/showcase/web/server.ts --port 14546 --control http://127.0.0.1:14545
```

The server strips TypeScript on the fly via `node:module`'s `stripTypeScriptTypes`, proxies `/api/*` to the Go control server, and bridges `/ws?target=...` to the micro-SFU's pinned-CA WSS endpoint.

### 3. Run the iOS SwiftUI App

Open `examples/showcase/ios/PiccoloShowcase.xcodeproj` in Xcode (iOS 17+ SDK), pick any iPhone simulator, and press **Run** (`Cmd+R`).

Or build and launch from the CLI (note `ARCHS=arm64` — the prebuilt XCFrameworks ship `arm64` slices only):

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

- **Telemetry HUD (Web & iOS):**
  - **Latency (RTT):** Live round-trip echo (`metrics.ping` → `metrics.pong`) with rolling `avg / min / max` and SVG sparkline on Web, plus SFU-side `last_qst1` RTT.
  - **Jitter / Buffer:** RFC 3550 interarrival jitter (ms), playout buffer depth, underrun count, and sequence gap count.
  - **Bitrate RX / TX:** Instantaneous RX and TX kbps (computed from zero-alloc `peer.mediaCounters` on Web and `/status` deltas on iOS), packet totals, and duplicate drops.
  - **Audio Level:** Live RX/TX VU meters (`%` and `dB` on Web, segmented bars on iOS).
- **Always-open Event Log:** Millisecond-timestamped (`HH:MM:SS.mmm`) lifecycle, state, custom-event, and error stream — with `All` / `Conn` / `State` / `Events` / `Errors` filters and `Clear` on Web, and an inline collapsible panel (open by default) plus Cluster sheet log on iOS.
- **Connection, Handover & Reconnect:**
  - **Handover:** Triggers `networkChanged()` make-before-break migration (`gen + 1`).
  - **Drop Link (`POST /drop`):** Abruptly cuts the active transport socket while keeping the session alive so you can watch `attached → reconnecting → attached (g+1)` recovery live with reconnect timing in milliseconds.
  - **Migrate & Drain:** Move any participant across `sfu-a` / `sfu-b` / `sfu-c`, or drain an entire node while watching `prewarms_completed`, `migrations_completed`, and `uplink_dups_deduped`.
- **Audio, Permissions & Moderation:**
  - Live microphone or **Test Tone** (Web, synthetic Opus chime via `createToneSource` — no mic required).
  - **Listen-only** join + **Raise Hand** (`permission.request`) → moderator **Approve / Deny** (`POST /permission`).
  - Per-participant **Mute / Unmute**, **Pin / Unpin**, **Backstage / Stage**, **Drop Link**, and **Kick**.
  - Simulated cluster quality override (`Auto`, `Excellent`, `Good`, `Fair`, `Poor`).
- **CustomEvents:** Reliable `chat.message` (`aria` replies with `aria.reply`), unreliable `reaction.burst` (`aria` replies with `aria.reaction`), and a **48 KiB** reliable payload button (`large.from-web` / `large.from-ios`) exercising QUIC uni-streams and TCP/WSS `0x30` fragmentation.

## Control HTTP API (`http://127.0.0.1:14545`)

| Method & Path | Request / Response | Purpose |
| --- | --- | --- |
| `GET /ca.der` | Response: raw DER-encoded root CA | Pinned via `ClientOptions.pinnedAnchor` |
| `GET /status` | Response: `call_cid`, `nodes[]`, `quality_override`, `sessions[]` (incl. `rx_bytes`, `tx_bytes`, `rx_packets`, `tx_packets`, `uplink_jitter_ms`, `last_qst1`), `pending_permissions[]`, `continuity` (`prewarms_completed`, `migrations_completed`, `uplink_dups_deduped`) | Full cluster, media counter, and QST1 telemetry snapshot |
| `POST /migrate` | `{"session_id","target":"sfu-a"\|"sfu-b"\|"sfu-c","transport":"quic"\|"tcp"\|"wss"}` | Trigger live SFU/transport migration |
| `POST /drain` | `{"node":"sfu-a"\|"sfu-b"\|"sfu-c","transport":"auto"\|"quic"\|"tcp"\|"wss"}` | Pre-warm targets and migrate all sessions off a node |
| `POST /drop` | `{"session_id"}` | Abruptly cut the active transport without closing the session (tests 1-RTT `Resume`) |
| `POST /moderate` | `{"session_id","action":"mute"\|"unmute"\|"pin"\|"unpin"\|"kick"\|"backstage_on"\|"backstage_off"}` | Run moderation actions on a participant |
| `POST /permission` | `{"session_id","action":"approve"\|"deny"}` | Approve or deny a pending mic permission request |
| `POST /quality` | `{"level":""\|"excellent"\|"good"\|"fair"\|"poor"}` | Override simulated connection quality in `call.telemetry` (`""` = Auto) |

## CustomEvents (UTF-8 JSON or binary)

| Event Name | Delivery | Direction & Behavior |
| --- | --- | --- |
| `permission.request` | Reliable | Client requests mic access; SFU broadcasts `permission.requested` |
| `permission.granted` / `permission.denied` | Reliable | SFU notifies the call after moderator calls `POST /permission` |
| `chat.message` | Reliable | Client sends chat text; `aria` replies with reliable `aria.reply` |
| `reaction.burst` | Unreliable | Client sends emoji burst; `aria` replies with unreliable `aria.reaction` |
| `large.from-web` / `large.from-ios` | Reliable | 48 KiB binary test payload (QUIC uni-stream or `0x30` fragments) |
| `metrics.ping` / `metrics.pong` | Unreliable (or reliable) | Sender-only RTT echo (not broadcast to other peers) |
| `call.telemetry` | Unreliable | Live dominant speaker, 5-bit audio levels (0–31), and 2-bit connection quality (0–3) |
