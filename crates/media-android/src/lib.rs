//! PiccoloRTC Android library (`libpiccolo.so` in the `io.getstream.piccolo` AAR).
//!
//! Wraps `media_signal::Client` (QUIC, TLS/TCP, and binary WSS signaling + Flows 0..3
//! media + `QST1` stats + `CustomEvent`), plain `libopus`, and lock-free `rtrb` PCM rings
//! behind a poll-only JNI boundary (`io.getstream.piccolo.NativeBridge`).
pub mod codec;
pub mod host;
mod jni_bridge;
