# Jitter buffer sweep

Compares playout delay limits quickly before confirming them in the [Docker benchmark](../webrtc-compare/README.md). It runs two real `MediaEngine`s with real Opus on a virtual clock, with an SFU between a user on an impaired link and an agent on a short clean one.

```sh
cd bench/jitter-sweep
cargo run --release -- SPEECH.wav OUT_DIR SEEDS MIN:MAX...
cargo run --release -- speech.wav /tmp/sweep 8 40:200 160:300
```

It prints one CSV row per direction, network, delay range and seed, and writes the received audio to `OUT_DIR`. `user` rows are user to agent; `agent` rows are agent to user.
