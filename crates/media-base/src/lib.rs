//! Media building blocks shared by the full engine (`media-core`) and the
//! size-constrained iOS core (`media-lite`): per-source adaptive jitter buffer,
//! mixer, and RTP packetizer. `no_std` + `alloc`, no I/O, no clocks (time is passed in).
#![no_std]
extern crate alloc;
#[cfg(test)]
extern crate std;

pub mod jitter;
pub mod mixer;
pub mod packetizer;
#[cfg(feature = "tsm")]
pub mod tsm;

/// 20 ms at 48 kHz.
pub const FRAME_SAMPLES: usize = 960;
pub const FRAME_TS: u64 = 960;
pub const SAMPLE_RATE: u32 = 48_000;
