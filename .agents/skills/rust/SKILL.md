---
name: rust
description: >-
  Guidelines for writing, reviewing, and optimizing Rust code in PiccoloRTC:
  security, memory safety, Miri/Stacked Borrows compliance, hot-path performance,
  and zero-cost C ABI (`media-signal-ffi`) and JNI (`media-android`) shims. Use
  whenever changing any crate under `crates/`, any `unsafe` block, wire/media
  parsers, audio/jitter DSP, or FFI/JNI boundaries.
---

# Rust in PiccoloRTC

Repo-specific rules for PiccoloRTC's Rust workspace (edition `2021`, MSRV `1.92`). General Rust idioms are omitted.

## Task → Read First → Verification Gate

| Change surface | Read first | Gate (`scripts/verify-rust.sh`) |
| --- | --- | --- |
| Wire/media parser, protobuf, varints, QST1, `0x30` fragments | [references/security.md](./references/security.md) | `fast` + `miri` |
| Auth, tokens, `Migrate` URLs, NACK/RTCP rate limits | [references/security.md](./references/security.md) | `fast` |
| `unsafe`, raw pointers, `#[repr(C)]`, C ABI (`media-signal-ffi`) | [references/memory-safety.md](./references/memory-safety.md) | `fast` + `miri` + `sanitizers` + `symbols` |
| JNI bridge (`media-android`), `DirectByteBuffer`, handle registry | [references/memory-safety.md](./references/memory-safety.md) + [references/performance-and-shims.md](./references/performance-and-shims.md) | `fast` + `jni` |
| Jitter buffer, Opus pipeline, RTP/RED/RTX hot paths | [references/performance-and-shims.md](./references/performance-and-shims.md) | `fast` (includes `jitter_alloc`) |
| `#![no_std]` (`media-signal`, `media-signal-ffi --features bare`), binary size | [references/performance-and-shims.md](./references/performance-and-shims.md) | `fast` + `symbols` |

## Workspace Map & Build Profiles

| Crate | Purpose | Constraints |
| --- | --- | --- |
| `crates/media-protocol` | Framing, QST1 stats, wire constants | Strict bounds; Miri-tested (`-Zmiri-disable-isolation`) |
| `crates/media-rtp` | RTP/RTCP/RED/RTX pack/unpack, NACK | Zero-alloc hot path; Miri-tested |
| `crates/media-base` | Jitter buffer & audio pipeline | Zero-alloc steady state (`jitter_alloc`); `tsm` feature; Miri-tested |
| `crates/media-codec-opus` | Opus C ABI wrapper (`_qa_opus_*`) | `<= 460,800` B static lib; 10 exports |
| `crates/media-signal` | Sans-IO Signalling v2 FSM | Must pass `--no-default-features` (`no_std` + `alloc`) |
| `crates/media-signal-ffi` | `#![no_std]` C ABI v2 shim (`qa_signal.h`) | `[profile.size]`: `opt-level = "z"`, fat LTO, `panic = "abort"`; `<= 335,872` B; 56 `_qa_signal_*` exports; Miri + ASan/UBSan/TSan tested |
| `crates/media-android` | Poll-only JNI bridge & host runtime | `[profile.android]`: fat LTO, stripped, unwind ON for `catch_unwind`; `-Xcheck:jni` tested |

## Non-Negotiable Rules

- **Zero panics on untrusted inputs.** Never `unwrap()`, `expect()`, or unchecked-index on wire bytes, C ABI args, or JNI inputs. In `bare` iOS builds (`panic = "abort"`), any panic kills the host app.
- **Justify every `unsafe` block.** Place a `// SAFETY:` comment immediately above it naming the exact invariant upheld by the checks or caller contract.
- **Check raw pointers *before* slicing.** Validate null, alignment, `isize::MAX` byte size, and **range overlap** *before* calling `slice::from_raw_parts` / `from_raw_parts_mut`.
- **Zero-alloc steady state on media hot paths.** Use caller-owned buffers, stack scratch (`STACK_PACKET_CAP`, `STACK_UTF16_CAP`), `DirectByteBuffer`, or fixed-capacity inline rings.
- **Preserve ABI & `no_std` boundaries.** Keep `media-signal` clean under `--no-default-features`. Never drift from `_qa_signal_*` = 56, `_qa_opus_*` = 10, or XCFramework size budgets without updating headers, bindings, and CI together.

> [!CAUTION]
> **Pitfalls already caught in this repo:**
> - Checking `ranges_overlap` *after* calling `opt_slice` triggers immediate Miri Stacked Borrows UB because `&[u8]` and `&mut [u8]` already aliased.
> - Casting `jint` directly to `usize` wraps negative lengths to huge allocations, so reject `raw_len < 0` first.
> - Passing an unrounded size to C `aligned_alloc` in `bare`'s `#[global_allocator]` is UB, so always use `l.size().next_multiple_of(l.align())`.
> - Reading Java strings via JNI modified UTF-8 mishandles embedded NULs and surrogate pairs, so decode UTF-16 with `GetStringRegion`.
> - Using `unwrap()` inside `media-signal-ffi` aborts the entire iOS host process in `[profile.size]`.

## Verification

Prefer the helper script [scripts/verify-rust.sh](./scripts/verify-rust.sh) (modes: `fast`, `miri`, `sanitizers`, `jni`, `symbols`, `all`):

```bash
./.agents/skills/rust/scripts/verify-rust.sh fast
./.agents/skills/rust/scripts/verify-rust.sh miri
./.agents/skills/rust/scripts/verify-rust.sh sanitizers
./.agents/skills/rust/scripts/verify-rust.sh jni
./.agents/skills/rust/scripts/verify-rust.sh symbols   # macOS XCFramework check
```

Equivalent direct commands (matching `.github/workflows/ci.yml`):

```bash
cargo fmt --all -- --check
cargo clippy -p media-signal --no-default-features --lib -- -D warnings
cargo test -p media-signal --no-default-features --lib
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace && cargo test -p media-base --features tsm
cargo test -p media-base --test jitter_alloc
cargo +nightly miri test -p media-rtp -p media-base -p media-signal-ffi
MIRIFLAGS=-Zmiri-disable-isolation cargo +nightly miri test -p media-protocol
./tools/test-sanitizers.sh
./tools/test-android-jni.sh
```
