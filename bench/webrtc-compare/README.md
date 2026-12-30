# PiccoloRTC vs WebRTC Media Quality Benchmark

Self-contained Docker benchmark comparing the real native Piccolo stack against real headless Chromium (`libwebrtc`) over the exact same Linux `tc netem` impaired link, with no custom WebRTC server.

## How it stays fair

- **Real stacks on both sides:** WebRTC uses headless Chromium (`libwebrtc` NetEQ, Opus, `setCodecPreferences` favoring native `audio/red` before `audio/opus`, NACK/RTX capability logging, ICE with trickle candidates, DTLS-SRTP, and stock `coturn` TURN-TCP) peer-to-peer between two containers. Piccolo uses `crates/media-android::host::Host` over the shared Rust `MediaEngine` (`media-signal`, `crates/media-base/src/engine.rs` NetEQ, `libopus 1.6.1`, adaptive RFC 2198 RED, RED-coupled `BitrateController`, separate-SSRC RFC 4588 RTX, NACK, RTCP SR/RR end-to-end RTT, `QST1`) through `examples/showcase/sfu -no-aria`.
- **Same topology and impairments:** Sender-colocated SFU and `coturn` keep both stacks on one impaired egress `tc netem` queue per direction on `eth0`. Every WebRTC run supplies the same TURN-TCP `iceServers` config so transport selection is never scenario-branched.
- **Same audio and active-speech events:** Both senders feed the exact same 48 kHz mono WAV synthesized with varied deterministic `espeak-ng` voice profiles plus 100 ms start and end sync chirps (`generate_ref.py`) and continue paced silence until the shared GO barrier. Both `blackout_2s` and `network_change` trigger at `t = 7.5 s` inside sustained speech.
- **Checked impairments and alternating order:** Odd reps run WebRTC then Piccolo; even reps run Piccolo then WebRTC. Blackout installs, sleeps, counts, and removes `eth0` DROP rules in one receiver exec. Network change replaces the receiver IP and verifies cellular `tc qdisc` updates.
- **Honest metrics:** Headline quality and continuity metrics (continuous-time WB-PESQ, global and utterance-aligned ESTOI, continuous-time waveform Dropout % and Max Gap ms) run on the exact same reference and recording clocks. Stack-native Buffer ms and PLC/Conceal % remain explicitly labeled as diagnostics.

## Scenarios

- `clean`: 20 ms RTT, 2 ms jitter, 0% loss
- `rare_loss`: 80 ms RTT, 5 ms jitter, 0.5% random loss, where single packets are lost after long clean stretches
- `burst_5pct`: 40 ms RTT, 8 ms jitter, Gilbert-Elliott ~5% stationary burst loss
- `burst_15pct_reorder`: 60 ms RTT, 15 ms jitter, 5% reorder, ~15% stationary burst loss
- `blackout_2s`: 40 ms RTT, 5 ms jitter, 2 s full `eth0` outage at `t = 7.5 s`
- `network_change`: Wi-Fi (20 ms RTT) to Cellular (70 ms RTT, 12 ms jitter, ~2% stationary burst loss) at `t = 7.5 s` with receiver IP replacement and simultaneous `network_changed()` / trickle `restartIce()`
- `udp_blocked`: all UDP dropped on `eth0` (WebRTC TURN-TCP vs Piccolo TLS/TCP), 40 ms RTT, 5 ms jitter
- `congested_64k`: 40 ms RTT, 5 ms jitter, 64 kbps egress bottleneck (`limit 30`)
- `udp_blocked_loss`: all UDP blocked on `eth0` (WebRTC TURN-TCP vs Piccolo TLS/TCP), 40 ms RTT, 5 ms jitter, Gilbert-Elliott ~5.1% burst loss
- `long_haul`: 250 ms RTT, 8 ms jitter, Gilbert-Elliott ~5.1% burst loss, where a retransmission arrives too late to play

Recovery requires two consecutive 20 ms windows at or above -35 dBFS and a combined normalized cross-correlation of at least 0.25 with reference speech within 400 ms of global alignment. The scorer checks every 5 ms for up to 5 seconds.

TURN uses TCP without an outer TLS layer. WebRTC encrypts media with DTLS-SRTP. Piccolo uses TLS over TCP when UDP is blocked. Wire measurements include these different protocol costs.

## Run

Requires Docker (`--cap-add=NET_ADMIN` available) and Python 3.

```sh
# Full run (3 reps per scenario)
./bench/webrtc-compare/run.sh

# Fast smoke test (1 rep)
./bench/webrtc-compare/run.sh --quick

# Subset of scenarios or custom speech WAV
./bench/webrtc-compare/run.sh --scenarios clean,burst_15pct_reorder --reps 3
./bench/webrtc-compare/run.sh --input /path/to/speech.wav

# Piccolo only, with a longer receiver delay (min:max ms), as a voice agent would use
./bench/webrtc-compare/run.sh --stacks piccolo --piccolo-playout-ms 160:300

# Word error rate of finished runs, scored with Whisper
uv run --no-project --with numpy --with scipy --with faster-whisper \
  python3 bench/webrtc-compare/wer.py bench/webrtc-compare/out/<timestamp>
```

`wer.py` transcribes the clean reference and each impaired recording with the same Whisper model and counts word errors against the reference transcript, so it measures disagreement with Whisper's clean-audio output rather than ground-truth accuracy.

Raw WAVs, JSON results, and `report.md` are written to `bench/webrtc-compare/out/<timestamp>/` (gitignored).
