//! Narrow, hand-written FFI to the vendored libopus 1.6.1.
//!
//! Only the symbols this crate uses are declared. Every signature and constant
//! was checked against `third_party/opus-1.6.1/include/opus.h` and
//! `include/opus_defines.h`. `opus_int32` is `int` on every supported target
//! (see `opus_types.h`), so it maps to `c_int` / `i32`.
//!
//! The `*_ctl` functions are C variadics and MUST stay declared variadic: on
//! Apple arm64 variadic arguments are passed on the stack, unlike fixed
//! arguments, so a fixed-arity declaration would silently pass garbage.
//! Each request's argument type is fixed by upstream: `SET_*` take one
//! `opus_int32`, `GET_*` take one `opus_int32 *`, `OPUS_RESET_STATE` takes none.

#![allow(non_camel_case_types)]

use std::ffi::{c_char, c_int, c_uchar};

/// Opaque `OpusEncoder`.
#[repr(C)]
pub struct OpusEncoder {
    _private: [u8; 0],
}
/// Opaque `OpusDecoder`.
#[repr(C)]
pub struct OpusDecoder {
    _private: [u8; 0],
}
/// Opaque `OpusDREDDecoder` (holds the DRED RDOVAE decoder model).
#[repr(C)]
pub struct OpusDREDDecoder {
    _private: [u8; 0],
}
/// Opaque `OpusDRED` (parsed/decoded DRED features of one packet).
#[repr(C)]
pub struct OpusDRED {
    _private: [u8; 0],
}

// Error codes (opus_defines.h).
pub const OPUS_OK: c_int = 0;
pub const OPUS_BAD_ARG: c_int = -1;
pub const OPUS_BUFFER_TOO_SMALL: c_int = -2;
pub const OPUS_INTERNAL_ERROR: c_int = -3;
pub const OPUS_INVALID_PACKET: c_int = -4;
pub const OPUS_UNIMPLEMENTED: c_int = -5;
pub const OPUS_INVALID_STATE: c_int = -6;
pub const OPUS_ALLOC_FAIL: c_int = -7;

// Applications.
pub const OPUS_APPLICATION_VOIP: c_int = 2048;

// Generic / encoder / decoder CTL request numbers (opus_defines.h).
pub const OPUS_SET_BITRATE_REQUEST: c_int = 4002;
pub const OPUS_GET_BITRATE_REQUEST: c_int = 4003;
pub const OPUS_SET_VBR_REQUEST: c_int = 4006;
pub const OPUS_SET_COMPLEXITY_REQUEST: c_int = 4010;
pub const OPUS_GET_COMPLEXITY_REQUEST: c_int = 4011;
pub const OPUS_SET_INBAND_FEC_REQUEST: c_int = 4012;
pub const OPUS_SET_PACKET_LOSS_PERC_REQUEST: c_int = 4014;
pub const OPUS_GET_PACKET_LOSS_PERC_REQUEST: c_int = 4015;
pub const OPUS_SET_DTX_REQUEST: c_int = 4016;
pub const OPUS_GET_DTX_REQUEST: c_int = 4017;
pub const OPUS_SET_SIGNAL_REQUEST: c_int = 4024;
pub const OPUS_GET_LOOKAHEAD_REQUEST: c_int = 4027;
pub const OPUS_RESET_STATE: c_int = 4028;
pub const OPUS_SET_EXPERT_FRAME_DURATION_REQUEST: c_int = 4040;
pub const OPUS_GET_LAST_PACKET_DURATION_REQUEST: c_int = 4039;
pub const OPUS_GET_IN_DTX_REQUEST: c_int = 4049;
pub const OPUS_SET_DRED_DURATION_REQUEST: c_int = 4050;
pub const OPUS_GET_DRED_DURATION_REQUEST: c_int = 4051;
pub const OPUS_SET_OSCE_BWE_REQUEST: c_int = 4054;
pub const OPUS_GET_OSCE_BWE_REQUEST: c_int = 4055;

// Values.
pub const OPUS_SIGNAL_VOICE: c_int = 3001;
pub const OPUS_FRAMESIZE_20_MS: c_int = 5004;

extern "C" {
    pub fn opus_get_version_string() -> *const c_char;
    pub fn opus_strerror(error: c_int) -> *const c_char;

    pub fn opus_encoder_create(
        fs: i32,
        channels: c_int,
        application: c_int,
        error: *mut c_int,
    ) -> *mut OpusEncoder;
    pub fn opus_encoder_destroy(st: *mut OpusEncoder);
    pub fn opus_encode_float(
        st: *mut OpusEncoder,
        pcm: *const f32,
        frame_size: c_int,
        data: *mut c_uchar,
        max_data_bytes: i32,
    ) -> i32;
    pub fn opus_encoder_ctl(st: *mut OpusEncoder, request: c_int, ...) -> c_int;

    pub fn opus_decoder_create(fs: i32, channels: c_int, error: *mut c_int) -> *mut OpusDecoder;
    pub fn opus_decoder_destroy(st: *mut OpusDecoder);
    pub fn opus_decode_float(
        st: *mut OpusDecoder,
        data: *const c_uchar,
        len: i32,
        pcm: *mut f32,
        frame_size: c_int,
        decode_fec: c_int,
    ) -> c_int;
    pub fn opus_decoder_ctl(st: *mut OpusDecoder, request: c_int, ...) -> c_int;
    pub fn opus_packet_has_lbrr(packet: *const c_uchar, len: i32) -> c_int;

    pub fn opus_dred_decoder_create(error: *mut c_int) -> *mut OpusDREDDecoder;
    pub fn opus_dred_decoder_destroy(dec: *mut OpusDREDDecoder);
    pub fn opus_dred_get_size() -> c_int;
    pub fn opus_dred_alloc(error: *mut c_int) -> *mut OpusDRED;
    pub fn opus_dred_free(dec: *mut OpusDRED);
    pub fn opus_dred_parse(
        dred_dec: *mut OpusDREDDecoder,
        dred: *mut OpusDRED,
        data: *const c_uchar,
        len: i32,
        max_dred_samples: i32,
        sampling_rate: i32,
        dred_end: *mut c_int,
        defer_processing: c_int,
    ) -> c_int;
    pub fn opus_decoder_dred_decode_float(
        st: *mut OpusDecoder,
        dred: *const OpusDRED,
        dred_offset: i32,
        pcm: *mut f32,
        frame_size: i32,
    ) -> c_int;
}
