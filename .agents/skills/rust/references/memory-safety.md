# Memory Safety & `unsafe` Guidelines (Rust)

Every `unsafe` block in PiccoloRTC must be sound under **Miri** (Stacked Borrows) and **ASan/UBSan/TSan**.

## `unsafe` Discipline

- Isolate `unsafe` inside audited shim/ring modules rather than scattering it across protocol logic.
- Place a `// SAFETY:` comment immediately above every `unsafe` block stating the exact invariant upheld by the checks immediately above it or the caller contract.

## Raw Pointers & Slices (Miri / Stacked Borrows)

Reuse the exact `opt_slice` pattern from `crates/media-signal-ffi/src/lib.rs`:

```rust
unsafe fn opt_slice<'a, T>(p: *const T, len: usize) -> Option<&'a [T]> {
    if len == 0 {
        return Some(&[]);
    }
    if p.is_null() || !p.is_aligned() {
        return None;
    }
    if len
        .checked_mul(core::mem::size_of::<T>())
        .is_none_or(|b| b > isize::MAX as usize)
    {
        return None;
    }
    Some(unsafe { core::slice::from_raw_parts(p, len) })
}
```

- **Check range overlap *before* creating slices.** Use strict provenance `.addr()` + `checked_add` (`ranges_overlap` in `crates/media-signal-ffi/src/lib.rs`) on raw pointers **before** constructing `&[u8]` or `&mut [u8]`. Creating aliasing shared and mutable slices is immediate UB even before reading or writing:

```rust
fn ranges_overlap(a: *const u8, a_len: usize, b: *const u8, b_len: usize) -> bool {
    if a_len == 0 || b_len == 0 {
        return false;
    }
    let (a_start, b_start) = (a.addr(), b.addr());
    let Some(a_end) = a_start.checked_add(a_len) else { return true; };
    let Some(b_end) = b_start.checked_add(b_len) else { return true; };
    a_start < b_end && b_start < a_end
}

// DO: reject overlap BEFORE calling opt_slice / from_raw_parts_mut
if ranges_overlap(in_ptr, in_len, out_ptr, out_cap) {
    return QA_SIGNAL_ERR_INVALID_ARG;
}
let Some(input) = (unsafe { opt_slice(in_ptr, in_len) }) else {
    return QA_SIGNAL_ERR_INVALID_ARG;
};
```

- **Single-allocation provenance in Miri tests:** When testing overlap rejection, derive both pointers from one allocation so Miri accepts the provenance:

```rust
let mut buf = [0u8; 64];
let base = buf.as_mut_ptr();
let rc = unsafe { qa_signal_pack_rtp(111, false, 1, 960, 0x1234, base.add(8), 8, base, buf.len()) };
assert_ne!(rc, QA_SIGNAL_OK);
```

- **Never pass null to `from_raw_parts`**, even when `len == 0` — return `&[]` / `&mut []`.
- **NUL-terminated output strings:** Always check `bytes.len() < cap` (strict `<`, leaving room for the trailing `\0`) before copying and writing `*buf.add(bytes.len()) = 0`, matching `write_str_out`.

## `#[repr(C)]` ABI & `bare` Allocator Safety

- Declare explicit padding fields (`_pad: [u8; N]`) so struct layouts stay deterministic and match `qa_signal.h` across architectures.
- Validate `struct_size` on inbound C config structs before reading fields beyond the base version.
- Never leak uninitialized padding/stack bytes across FFI; initialize output structs completely.
- Never `transmute` untrusted integers into Rust `enum`s or `bool`s. Validate discriminants explicitly.
- In `media-signal-ffi`'s `bare` `#[global_allocator]`, always round `aligned_alloc` size up to a multiple of alignment (`l.size().next_multiple_of(l.align())`) as required by C11.

## Handle Lifecycle & Concurrency

- **C ABI (`media-signal-ffi`):**
  - Handles are single-owner and **not** thread-safe (call from one serial queue per handle).
  - Allocate with `Box::into_raw`, null-check every entry point, and free once in `destroy` via `Box::from_raw` after null-checking.
  - Caller-borrowed pointers live only for the duration of the FFI call; never store raw caller pointers in handle state.
- **JNI (`media-android`):**
  - Store hosts in `RwLock<HashMap<i64, Arc<Host>>>` keyed by monotonic `jlong` handles so calls racing `nativeDestroy` safely become no-ops (no raw-pointer UAF).
  - Keep JNI poll-only: no Rust→Java upcalls and no thread attaching on background Rust threads.
  - Decode Java strings via `GetStringLength` + `GetStringRegion` (UTF-16 → `String::from_utf16`) rather than modified UTF-8, checking `env.exception_check()` before and after raw JNI calls.
  - Validate `DirectByteBuffer` via `direct_buffer_f32_ptr`: non-null, 4-byte aligned, capacity `>= count * 4`. Use `&[f32]` for read-only capture (`nativePushCaptureDirect`) and `&mut [f32]` for render (`nativePullRenderDirect`, zero-filling `samples` when handle lookup fails so callers never read stale audio).
  - Never hold a `Mutex` or `RwLock` across blocking I/O or JNI calls, and never leak JNI local references in loops.

## Atomics & Ring Buffers

- Pair producer/consumer indices with `Acquire` / `Release` ordering (`SeqCst` only when a cross-variable total order is explicitly required).
- Validate `avail <= capacity` before indexing into ring buffers so corrupted or racing indices never underflow or read out of bounds.

## Required Verification for New `unsafe` / FFI Code

1. Add a focused test covering null, zero-length, unaligned, oversized-capacity, and overlapping-pointer inputs where applicable.
2. Run `./.agents/skills/rust/scripts/verify-rust.sh miri` and `./.agents/skills/rust/scripts/verify-rust.sh sanitizers` (C11 pedantic + ASan/UBSan + TSan).
3. For JNI changes, run `./.agents/skills/rust/scripts/verify-rust.sh jni` (`-Xcheck:jni`).
