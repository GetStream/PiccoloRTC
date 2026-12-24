# Security Guidelines (Rust)

Apply these rules whenever parsing untrusted network bytes, crossing C ABI / JNI boundaries, handling tokens or migrate URLs, or managing bounded resources.

## Threat Model & Enforcement Matrix

| Threat | Boundary | Required defense |
| --- | --- | --- |
| Crafted frame / OOM / parser crash | `media-protocol`, `media-rtp`, `media-signal` | Bounds-before-alloc, hard `MAX_*` caps, canonical varints/framing, no panics |
| Invalid pointers, negative lengths, bad structs | `media-signal-ffi`, `media-android` | `opt_slice`, `ranges_overlap` before slicing, `struct_size` check, `raw_len < 0` guard |
| Credential leak / downgrade on migrate | `media-signal`, `media-android` | Reject `ws://` downgrade, no fresh JWT to unapproved cross-host targets, redact tokens |
| RTCP / NACK / fragment flood (DoS) | `media-rtp`, `media-signal`, `media-android` | Bounded queues/maps, pre-charged byte budgets, dedup/rate limits, eviction |
| Panic unwinding across ABI | `media-android` / `media-signal-ffi` | `catch_unwind` + `throw_if_clear` (JNI); error return codes only (`bare` iOS aborts) |
| Leaked/colliding static symbols | `ios/*.xcframework` | Export strictly `_qa_signal_*` (46) and `_qa_opus_*` (11), verify via `nm -gU` |

## Untrusted Wire & Parser Discipline

- **Validate bounds before allocating.** Never pre-allocate `Vec::with_capacity(len)` or `vec![0; len]` from an untrusted header field before checking both the protocol cap and remaining input length.

```rust
// DON'T: trusts wire length before checking cap or remaining slice
let mut out = Vec::with_capacity(header_len);

// DO: bound against both protocol cap and remaining bytes
if header_len > MAX_MESSAGE_BYTES || header_len > rest.len() {
    return Err(ProtocolError::Truncated);
}
let payload = &rest[..header_len]; // borrow zero-copy when possible
```

- **Enforce canonical encodings & hard caps.** Bound recursion depth, item counts, and byte lengths on protobuf, LEB128 varints, RTP/RTCP/RED/RTX headers, QST1 TLVs, and `0x30` fragment reassembly. Reject trailing garbage and non-canonical encodings.
- **Validate lengths, padding, and discriminants.** Strip and validate RFC 3550 RTCP padding; check minimum header lengths before slicing; map wire integers via explicit `match` / `TryFrom`, never `transmute`.

## Arithmetic & Signedness Safety

- Use `checked_add`, `checked_mul`, `checked_sub`, or `saturating_*` on untrusted lengths, offsets, timestamps, and sequence deltas.
- Never cast signed C/JNI lengths (`jint`, `i32`, `isize`) directly to `usize`:

```rust
// DON'T: negative jint wraps to ~4 GiB
let len = raw_len as usize;

// DO: reject negative values before widening
if raw_len < 0 {
    return None;
}
let len = raw_len as usize;
```

- Handle RTP `u16` sequence and `u32` timestamp wraparound explicitly with signed modular differences; avoid overflowing shifts on malformed deltas.

## DoS & Amplification Prevention

- **Bound every queue, map, and inflight table.** Cap pending events, fragment assemblers (count and total bytes), NACK/RTX histories, jitter buffer slots, and SSRC/participant maps with explicit eviction or non-blocking backpressure.
- **Pre-charge budgets.** Account for bytes/items before inserting or spawning work so concurrent callers cannot overshoot limits.
- **Cap amplification.** Rate-limit and deduplicate inbound NACK/RTCP/control requests; cap per-compound inspection budgets and RTX responses.

## Auth, Tokens & Cross-Host Isolation

- **Fail closed on migrate URLs and schemes.** Reject userinfo, whitespace, control characters, and unknown schemes. Never downgrade a TLS/QUIC session to plaintext `ws://`.
- **Protect fresh credentials.** Never mint or send a fresh JWT to a cross-host migrate target unless explicit caller policy allows it (`allow_cross_host_migrate` / matching host).
- **Redact secrets.** Never include JWTs, resume tokens, or raw auth payloads in logs, error strings, or JSON diagnostic snapshots.

## Panic & Boundary Isolation

- **JNI (`media-android`, unwinding enabled):** Wrap every `extern "system"` entry point in `catch_unwind(AssertUnwindSafe(...))`, calling `throw_if_clear` with a safe fallback value:

```rust
r.unwrap_or_else(|_| {
    throw_if_clear(&mut env, "java/lang/IllegalStateException", "piccolo: panic");
    0
})
```

- **C ABI (`media-signal-ffi`, `bare` uses `panic = "abort"`):** Never rely on catching panics. Return explicit error status codes on invalid `struct_size`, unsupported flags (e.g. unsupported E2EE), or out-of-range discriminants.

## Binary Symbol Hygiene

Audit iOS static libraries with `nm -gU` (enforced by CI and `scripts/verify-rust.sh symbols`):

```bash
nm -gU ios/QuicAudioSignalCore.xcframework/*/libquicaudio_signal_core.a \
  | awk 'NF==3 && $3 !~ /^_qa_signal_/ {print $3}'   # must be empty
nm -gU ios/PiccoloOpusCore.xcframework/*/libpiccolo_opus_core.a \
  | awk 'NF==3 && $3 !~ /^_qa_opus_/ {print $3}'     # must be empty
```
