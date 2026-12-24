# Performance & Zero-Cost Shims (Rust)

PiccoloRTC targets mobile/edge real-time audio with strict binary size ceilings and zero steady-state allocations on media hot paths.

## Zero-Cost C ABI Shims (`media-signal-ffi`)

- **Caller-owned output buffers:** Take `(out_ptr, out_cap, out_len)` and write directly into caller memory rather than allocating and returning Rust-owned buffers.
- **Non-destructive probe semantics:** When `out_cap` is too small for the next queued frame/event, write the required byte length to `*out_len` and return the buffer-too-small status **without** consuming or dropping the queued item.
- **Zero-copy borrow & in-place packing:** Borrow `&[u8]` directly from validated caller pointers and pack RTP/RED headers straight into the caller's output slab (`qa_signal_pack_rtp`, `qa_signal_pack_red`).
- **Keep JSON off hot paths:** Reserve `json.rs` serialization for cold control/snapshot boundaries; never call `serde_json` or `format!` per RTP packet or audio frame.
- **Protect `#![no_std]` binary size (`[profile.size]`):** Avoid pulling in `std`, regex engines, heavy `core::fmt` machinery, or generic monomorphization bloat under `--features bare`. CI budgets:
  - `libquicaudio_signal_core.a` `<= 230,400` bytes (46 `_qa_signal_*` exports)
  - `libpiccolo_opus_core.a` `<= 460,800` bytes (11 `_qa_opus_*` exports)
  - Check via `./.agents/skills/rust/scripts/verify-rust.sh symbols` (macOS).

## Zero-Cost JNI Shims (`media-android`)

- **Poll-only boundary:** Zero Rust→Java callbacks and zero JVM thread attachment on audio/network threads.
- **Zero-copy PCM via `DirectByteBuffer`:** Process capture and render audio at native frame granularity (`AUDIO_CHUNK = 960` samples = 20 ms @ 48 kHz). Slice `&[f32]` for read-only capture (`nativePushCaptureDirect`) and `&mut [f32]` for render (`nativePullRenderDirect`) — no intermediate `Vec<f32>` copy.
- **Stack scratch buffers on hot paths:** Match `with_byte_array_bytes` and `new_jstring` in `crates/media-android/src/jni_bridge.rs`:
  - Packets `<= STACK_PACKET_CAP` (`2048` B): read into stack `[0i8; STACK_PACKET_CAP]` via `get_byte_array_region`, heap-allocating via `convert_byte_array` only for oversized payloads.
  - Strings `<= STACK_UTF16_CAP` (`512` B): encode UTF-16 onto a stack `[0u16; STACK_UTF16_CAP]` before calling `NewString`.
- **Low-contention registries & inline queues:**
  - Use `RwLock` (not `Mutex`) for the read-heavy `HashMap<i64, Arc<Host>>` handle registry.
  - Use fixed-capacity inline queues (`InboundRtpQueue`) so steady-state packet handoff never allocates per packet.

## Core Rust Hot Paths (`media-rtp`, `media-base`, `media-protocol`, `media-signal`)

- **Prefer `*_into(&mut [u8])` APIs.** Reuse pre-allocated scratch buffers/slabs instead of returning a fresh `Vec<u8>` per packet.
- **Enforce 0-alloc steady state in `media-base`:** `crates/media-base/tests/jitter_alloc.rs` installs a thread-scoped `CountingAlloc` global allocator and asserts `allocs == 0` across steady-state jitter buffer `push`/`pop` (including reordering). Run it via:
  ```bash
  cargo test -p media-base --test jitter_alloc
  ```
- **Follow the same `CountingAlloc` pattern** when adding or optimizing any other steady-state DSP/packet loop.
- **Avoid per-packet contention & quadratic scans:** Never clone `Arc`, take global locks, or linearly scan participant/SSRC lists inside per-packet loops.
- **Verify real wins:** Measure before optimizing; confirm improvements with `jitter_alloc`, release benchmarks, and static-lib `stat` / `nm` checks.
