# PiccoloRTC vs WebRTC Media Quality Benchmark

Self-contained Docker benchmark comparing the real native Piccolo stack against real headless Chromium (`libwebrtc`) over the exact same Linux `tc netem` impaired link, with no custom WebRTC server.

## How it stays fair

- **Real stacks on both sides:** WebRTC uses headless Chromium (`libwebrtc` NetEQ, Opus, native `audio/red`, NACK/RTX, ICE, DTLS-SRTP) peer-to-peer between two containers, with stock `coturn` for TURN-TCP when UDP is blocked. Piccolo uses `crates/media-android::host::Host` (`media-signal`, `media-base` NetEQ jitter buffer, `libopus 1.6.1`, RED, separate-SSRC RTX, NACK, `QST1`) through `examples/showcase/sfu` (`-no-aria`).
- **Matched codec settings:** Both sides run 48 kHz mono Opus at 32 kbps with in-band FEC, DTX, RED, and NACK/RTX enabled.
- **Same impaired link:** `tc netem` (normal jitter and kernel Gilbert-Elliott `loss gemodel`) and `iptables` run on `eth0` of both containers, verified via `tc qdisc show dev eth0`, so handshakes, control frames, and media hit the same packet queue.
- **Same audio and clock:** Both senders feed the exact same 48 kHz mono WAV with 100 ms start and end sync chirps (`generate_ref.py`) and record raw decoded PCM. Both containers share the host Linux kernel clock for true mouth-to-ear latency.
- **Alternating order and true wire bytes:** Odd reps run WebRTC then Piccolo; even reps run Piccolo then WebRTC. Wire kbps comes from `/sys/class/net/eth0/statistics/{rx,tx}_bytes`.
- **Reproducibility manifest:** Every `results.json` and `report.md` records git SHA, dirty status, Docker image ID, Linux kernel, Chromium version, `tc -V`, reference WAV SHA-256, and verified `tc netem` rules.

## Scenarios

- `clean`: 20 ms RTT, 2 ms jitter, 0% loss
- `burst_5pct`: 40 ms RTT, 8 ms jitter, Gilbert-Elliott ~5% burst loss
- `burst_15pct_reorder`: 60 ms RTT, 15 ms jitter, 5% reorder, ~15% burst loss
- `blackout_2s`: 40 ms RTT, 5 ms jitter, 2 s mid-speech media blackout
- `network_change`: Wi-Fi (20 ms RTT) to Cellular (70 ms RTT, 12 ms jitter, ~2% burst loss) plus live receiver IP switch and simultaneous `network_changed()` / `restartIce()`
- `udp_blocked`: all UDP dropped (WebRTC TURN-TCP vs Piccolo TLS/TCP), 40 ms RTT, 5 ms jitter

## Metrics

- **MOS (WB-PESQ, ITU-T P.862.2):** perceptual speech quality (`1.04` to `4.64`) on utterance-aligned speech
- **MOS (E-Model, ITU-T G.107):** simplified conversational MOS (`1.0` to `4.5`) combining one-way latency and concealment %
- **ESTOI:** extended short-time objective intelligibility (`0.0` to `1.0`), computed on utterance-aligned speech so mid-call adaptive jitter buffer steps do not corrupt intelligibility (raw `estoi_global` is also saved in JSON)
- **PSNR dB / SegSNR dB / LSD dB:** full-scale waveform PSNR (`20*log10(1/RMSE)`), segmental SNR, and log-spectral distance on utterance-aligned speech
- **Latency ms / Jitter Step ms:** mouth-to-ear delay from normalized cross-correlation chirps and per-utterance speech alignment (decoupled from burst chirp drops), plus largest adjacent utterance latency step
- **Conceal % / Buffer ms:** active-call deltas and mean buffer delay from `QST1` (Piccolo, polled every 1 s during active speech) and `getStats()` (WebRTC)
- **Max Gap ms / Recovery ms:** longest active-speech silence dropout, and time from event trigger or blackout removal to `-35 dBFS` audio recovery on `blackout_2s` and `network_change` (with `iptables` drop counts recorded)
- **Disc / Reconn:** active-call disconnect and reconnect counts (plus handover / ICE restart counts in JSON)
- **Wire RX kbps:** total bytes on `eth0` including IP, transport, crypto, RED, and RTX framing

Each run automatically writes a simpler 4-section `report.md`: Executive Summary, Audio Quality & Intelligibility, Timing/Recovery & Network, and Methodology & Environment.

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
```

Raw WAVs, JSON results, and `report.md` are written to `bench/webrtc-compare/out/<timestamp>/` (gitignored).
