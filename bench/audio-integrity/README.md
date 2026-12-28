# Full-Duplex Audio Integrity Suite

Self-contained end-to-end suite exercising two real `crates/media-android::host::Host` peers against an ephemeral `examples/showcase/sfu -no-aria` instance on localhost at 10 ms audio callback cadence. It verifies transport negotiation, mute/unmute transitions, sender and receiver mid-word handovers, acoustic echo cancellation, howling suppression, and simultaneous double-talk barge-in with objective DSP gates.

## Scenarios

- `transport_quic`: QUIC media with mute/unmute from 4.0 to 5.5 s
- `transport_quic_handover`: QUIC sender `network_changed()` at 7.5 s and receiver `network_changed()` at 12.5 s (each expects generation >= 2, `<= 40 ms` ref-gated gap, `<= 40 ms` lag shift)
- `transport_tcp`: forced TLS/TCP tunnel via local TCP-only proxy
- `transport_wss`: forced binary WSS tunnel by dropping TLS ClientHello records whose ALPN list contains length-prefixed `stream-sfu-v2`
- `feedback_aec_off_g70` / `feedback_aec_on_g70`: 1-way echo path (40 ms base delay, 3-tap reverb tail, soft speaker saturation, `aec_delay_ms=60`) at gain 0.70
- `feedback_aec_off_g88` / `feedback_aec_on_g88`: same 1-way echo path at gain 0.88
- `howling_loop_aec_off` / `howling_loop_aec_on`: 2-way above-unity loop (Peer A 0.95 without AEC, Peer B 1.05 OFF vs ON)
- `double_talk_barge_in` / `peer_b_clean_ref`: simultaneous far-end and quiet-rotated near-end barge-in at 2.5 s with AEC ON (gain 0.65) compared against clean near-end speech

## Gates (`--check`)

- Zero host errors, zero `capture_drops`, zero `render_short_reads`, and `final_snapshot_participants == 2` across every scenario
- Negotiated transports match targets (`quic`, `tcp`, `ws`)
- Clean transport runs: zero clipping, zero amplitude-invariant AR(6) `lpc_clicks`, zero `d2_clicks`, zero active-speech `zero_run_count`, and ref-relative `max_abs_diff_rel` within limit
- Mute window silence (`<= -90 dBFS`) and pop-free edges (`<= 0.10`)
- Sender and receiver mid-word handovers reach generation >= 2 with ref-gated gap `<= 40 ms` and confidence-gated signed lag shift `<= 40 ms`
- ITU-T G.168 active-gated echo metrics at gains 0.70 and 0.88: `2-16 s`, `12-18 s`, and active median ERLE `>= 30 dB`, `residual_p95_dbfs <= -50 dBFS`, `convergence_ms <= 2500 ms`
- Howling loop OFF peaks `>= 40 dB`; ON achieves `>= 45 dB` late attenuation and `<= -55 dBFS` late RMS
- Double-talk: single-talk RMS `<= -55 dBFS`, simultaneous `dt_near_level_diff_db` within `[-6, +2] dB`, `dt_envelope_xcorr_10ms >= 0.70`, and `far_only_residual_rms_dbfs <= -48 dBFS`

## Run

```sh
# Full suite with pass/fail gates (writes report.json and report.md under out/<timestamp>/)
uv run --no-project --with numpy --with scipy ./bench/audio-integrity/run.sh --check

# Run a subset of scenarios
uv run --no-project --with numpy --with scipy ./bench/audio-integrity/run.sh --only wss

# Run DSP analyzer unit tests
uv run --no-project --with numpy --with scipy python3 -m unittest discover -s bench/audio-integrity -p 'test_*.py' -v
```
