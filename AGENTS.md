# AGENTS.md

## Rust

For any change to Rust code, `unsafe` blocks, C ABI (`crates/media-signal-ffi`), JNI (`crates/media-android`), wire/media parsers, or audio/jitter DSP, read the `rust` skill first:

- Core rules, workspace map, and CI verification gates: `.agents/skills/rust/SKILL.md`
- Security, untrusted inputs, auth/migration, DoS caps, symbol hygiene: `.agents/skills/rust/references/security.md`
- Memory safety, `unsafe`, Miri/Stacked Borrows, `#[repr(C)]`, handle lifetimes: `.agents/skills/rust/references/memory-safety.md`
- Performance, zero-alloc audio/RTP, zero-cost C ABI & JNI shims, size budgets: `.agents/skills/rust/references/performance-and-shims.md`

## Engineering Standards

### Single Implementation Rule
- All core protocol, signaling (`media-signal::engine::SignalEngine`), audio media (`media-base::engine::MediaEngine`), RTP/RTCP/RED/RTX/BWE, jitter buffer, TSM, mixing, QST1 accounting, and call-orchestration logic belongs once in `#![no_std]` + `alloc` Rust (`crates/`). Never re-implement or extend duplicated core logic in Swift or Kotlin.
- Platform SDKs (`ios/`, `android/`) are thin OS and hardware bindings only: audio I/O, session/permissions, platform sockets/watchers, and language ergonomics. On iOS that means `AVAudioEngine`/`AVAudioSession`/`AVAudioConverter`/`Network.framework`/lock-free rings; on Android that means `AudioRecord`/`AudioTrack`/`AudioManager`/`ConnectivityManager`/JNI/Oboe. Move any remaining call-lifecycle or media-orchestration logic out of Swift and Kotlin into Rust rather than patching it separately per platform.
- TypeScript (`ts/`) stays a zero-dependency browser SDK using WebCodecs/WebAudio/WebTransport, aligned with the Rust core (independent per-tier RED holds, NACK deduplication, RED-coupled bitrate, no local-drop RED escalation). Go (`go/`) keeps server and client parity in idiomatic Go.

### Zero-Allocation Hot Paths & Real-Time Audio Safety
- Preallocate scratch buffers and reuse them in place on every per-frame encode, decode, packetize, RED/RTX, RTCP, and render path.
- Never allocate, lock, block, or do I/O on CoreAudio/Oboe real-time audio callbacks. Cross the RT boundary only through preallocated lock-free SPSC rings (`PiccoloFloatRing`, `rtrb`).
- Bound every queue, ring buffer, receiver map, NACK window, RTX history, and stats frame with explicit caps and eviction.

### Safety, Security & FFI Discipline
- Validate every untrusted packet, header, extension, padding length, and JSON payload before mutating state.
- C ABI (`qa_signal.h`, `qa_opus.h`) must stay strict C11 (`-Wall -Wextra -Werror -Wpedantic`), NULL-safe, bounds-checked, `#[repr(C)]` aligned, and free of panics across the ABI boundary.
- Verify memory safety and strict provenance under Miri (`media-rtp`, `media-base`, `media-protocol`, `media-signal-ffi`) and ASan+UBSan+TSan (`./tools/test-sanitizers.sh`).
- Enforce symbol isolation in XCFrameworks (`_qa_signal_*` only in `QuicAudioSignalCore`, `_qa_opus_*` only in `PiccoloOpusCore`) and keep arm64 byte counts within the CI ceilings in `.github/workflows/ci.yml`.
- Keep TLS verification strict, fail closed on unsupported `e2ee: true`, block cross-host migration by default, and never log JWTs, resume tokens, secrets, or PCM audio.

### Modularity & Minimal Diffs
- Split large files into cohesive, focused modules with clear ownership boundaries. Avoid monoliths.
- Make the smallest possible diff. Prefer deleting duplicate code over adding wrappers or abstractions.
- Fix root causes instead of symptoms. Do not leave dead code, debug output, silent fallbacks, or unrequested future-proofing.

### Testing & Benchmark Fairness
- Test observable behavior and state, never internal call paths. Every new test must catch a concrete defect.
- Regression tests must fail before the fix and pass after. Wait for async state with deadlines, never sleeps.
- Keep benchmarks (`bench/webrtc-compare/`) strictly fair: identical code, prompts, and config in and out of benchmarks; symmetric impairments; no scenario branching; never weaken WebRTC; run final measurements on a clean commit (`git_dirty=False`).
- Do not weaken or delete meaningful tests to turn CI green.

### Documentation & Prose
- Keep `README.md`, `docs/design/signal-v2.md`, and `.github/workflows/ci.yml` size/export budgets in sync with code changes.
- Write concise, plain human prose without em-dashes, en-dashes, or prose `--`. Never leave internal reviewer or model names in code, tests, comments, commits, PRs, or docs.

## Repository Layout

| Path | What it is |
| --- | --- |
| `crates/` | Rust core workspace: all shared protocol, signaling, media plane (`MediaEngine`), RTP/RTCP/RED/RTX/BWE, Opus, FFI, and Android JNI |
| `ios/` | Thin Swift `PiccoloRTC` OS/hardware bindings + prebuilt `QuicAudioSignalCore.xcframework` / `PiccoloOpusCore.xcframework` |
| `android/` | Thin Kotlin/Gradle OS/hardware bindings wrapping `media-android` via poll-only JNI |
| `ts/` | Zero-dependency TypeScript/browser SDK |
| `go/` | Go SDK (`piccolo`, `quicmedia`, `piccolopb`) |
| `bench/webrtc-compare/` | Fair Docker-based WebRTC vs PiccoloRTC audio quality benchmark |
| `examples/showcase/` | Multi-node micro-SFU showcase, Web Studio, and iOS Showcase |
| `tools/` | Build and sanitizer/JNI test scripts |
