//! PiccoloRTC Android library (`libquicaudio.so` in the `io.quicaudio` AAR).
//!
//! Wraps `media_signal::Client` (QUIC, TLS/TCP, and binary WSS signaling + Flows 0–3
//! media + `QST1` stats + `CustomEvent`), plain `libopus`, and lock-free `rtrb` PCM rings
//! behind a poll-only JNI boundary (`io.quicaudio.SignalV2Bridge`).
pub mod codec;
mod jni_signal_v2;
pub mod signal_v2;
