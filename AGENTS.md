# AGENTS.md

## Rust

For any change to Rust code, `unsafe` blocks, C ABI (`crates/media-signal-ffi`), JNI (`crates/media-android`), wire/media parsers, or audio/jitter DSP, read the `rust` skill first:

- Core rules, workspace map, and CI verification gates: `.agents/skills/rust/SKILL.md`
- Security, untrusted inputs, auth/migration, DoS caps, symbol hygiene: `.agents/skills/rust/references/security.md`
- Memory safety, `unsafe`, Miri/Stacked Borrows, `#[repr(C)]`, handle lifetimes: `.agents/skills/rust/references/memory-safety.md`
- Performance, zero-alloc audio/RTP, zero-cost C ABI & JNI shims, size budgets: `.agents/skills/rust/references/performance-and-shims.md`

## Repository Layout

| Path | What it is |
| --- | --- |
| `crates/` | Rust workspace (`media-protocol`, `media-rtp`, `media-base`, `media-codec-opus`, `media-signal`, `media-signal-ffi`, `media-android`) |
| `ios/` | Swift `PiccoloRTC` SDK + prebuilt `QuicAudioSignalCore.xcframework` / `PiccoloOpusCore.xcframework` |
| `android/` | Kotlin/Gradle Android SDK wrapping `media-android` via poll-only JNI |
| `ts/` | Zero-dependency TypeScript/browser SDK |
| `go/` | Go SDK (`piccolo`, `quicmedia`, `piccolopb`) |
| `examples/showcase/` | Multi-node micro-SFU showcase, Web Studio, and iOS Showcase |
| `tools/` | Build and sanitizer/JNI test scripts |
