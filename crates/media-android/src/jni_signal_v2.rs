//! Poll-only JNI entry points for `io.quicaudio.SignalV2Bridge` (Kotlin, in the AAR).
//! Poll-only: no callbacks into Java and no thread attaching.
//! Handles live in a registry so calls racing `nativeDestroy` safely become no-ops; panics
//! are caught at the boundary and turned into Java exceptions or safe fallbacks.
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use jni::objects::{JByteArray, JClass, JFloatArray, JString};
use jni::sys::{jboolean, jint, jlong, jstring, JNI_FALSE, JNI_TRUE};
use jni::JNIEnv;

use crate::signal_v2::{SignalV2Config, SignalV2Error, SignalV2Host};

const AUDIO_CHUNK: usize = 4096;

fn registry() -> &'static Mutex<HashMap<i64, Arc<SignalV2Host>>> {
    static R: OnceLock<Mutex<HashMap<i64, Arc<SignalV2Host>>>> = OnceLock::new();
    R.get_or_init(Default::default)
}
static NEXT: AtomicI64 = AtomicI64::new(1);

fn get(h: jlong) -> Option<Arc<SignalV2Host>> {
    registry().lock().ok()?.get(&h).cloned()
}

fn guard<T>(dflt: T, f: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or(dflt)
}

fn decode_utf16_string(units: &[u16], field: &str) -> anyhow::Result<String> {
    String::from_utf16(units).map_err(|e| anyhow::anyhow!("invalid UTF-16 in '{field}': {e}"))
}

fn string_checked(env: &mut JNIEnv, s: &JString, field: &str) -> anyhow::Result<Option<String>> {
    if env.exception_check().unwrap_or(false) {
        anyhow::bail!("pending Java exception before reading '{field}'");
    }
    if s.is_null() {
        return Ok(None);
    }
    let raw_env = env.get_raw();
    let jstr = s.as_raw();
    // SAFETY: `raw_env` is a valid JNIEnv pointer for the current call and `jstr` is non-null.
    let len = unsafe {
        let Some(f) = (**raw_env).GetStringLength else {
            anyhow::bail!("JNI GetStringLength unavailable for '{field}'");
        };
        f(raw_env, jstr)
    };
    if env.exception_check().unwrap_or(false) || len < 0 {
        anyhow::bail!("failed reading string length for '{field}'");
    }
    if len == 0 {
        return Ok(Some(String::new()));
    }
    let mut buf = vec![0u16; len as usize];
    // SAFETY: `raw_env` and `jstr` are valid; `buf` holds exactly `len` UTF-16 code units.
    unsafe {
        let Some(f) = (**raw_env).GetStringRegion else {
            anyhow::bail!("JNI GetStringRegion unavailable for '{field}'");
        };
        f(raw_env, jstr, 0, len, buf.as_mut_ptr());
    }
    if env.exception_check().unwrap_or(false) {
        anyhow::bail!("failed reading string '{field}'");
    }
    Ok(Some(decode_utf16_string(&buf, field)?))
}

fn new_jstring(env: &mut JNIEnv, s: &str) -> jstring {
    if env.exception_check().unwrap_or(false) {
        return std::ptr::null_mut();
    }
    let units: Vec<u16> = s.encode_utf16().collect();
    let Ok(len) = jni::sys::jsize::try_from(units.len()) else {
        return std::ptr::null_mut();
    };
    let raw_env = env.get_raw();
    // SAFETY: `raw_env` is valid for this call and `units` holds `len` UTF-16 code units.
    unsafe {
        let Some(f) = (**raw_env).NewString else {
            return std::ptr::null_mut();
        };
        f(raw_env, units.as_ptr(), len)
    }
}

fn throw_if_clear(env: &mut JNIEnv, class: &str, msg: &str) {
    if !env.exception_check().unwrap_or(true) {
        let _ = env.throw_new(class, msg);
    }
}

fn throw_for_ctl_error(env: &mut JNIEnv, err: &anyhow::Error) {
    let class = match err.downcast_ref::<SignalV2Error>() {
        Some(SignalV2Error::InvalidArgument(_)) => "java/lang/IllegalArgumentException",
        Some(SignalV2Error::State(_)) | None => "java/lang/IllegalStateException",
    };
    throw_if_clear(env, class, &format!("{err:#}"));
}

#[allow(clippy::too_many_arguments)]
#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeCreate<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    url: JString<'l>,
    call_cid: JString<'l>,
    unified_session_id: JString<'l>,
    initial_token: JString<'l>,
    ca_pem: JByteArray<'l>,
    include_metadata: jboolean,
    publish_audio: jboolean,
    bitrate: jint,
) -> jlong {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<jlong> {
        let url = string_checked(&mut env, &url, "url")?
            .ok_or_else(|| anyhow::anyhow!("url is required"))?;
        let call_cid = string_checked(&mut env, &call_cid, "callCid")?
            .ok_or_else(|| anyhow::anyhow!("callCid is required"))?;
        let unified_session_id =
            string_checked(&mut env, &unified_session_id, "unifiedSessionId")?.unwrap_or_default();
        let initial_token = string_checked(&mut env, &initial_token, "initialToken")?;
        if env.exception_check().unwrap_or(false) {
            anyhow::bail!("pending Java exception before reading 'caPem'");
        }
        let ca_pem = if ca_pem.is_null() {
            Vec::new()
        } else {
            env.convert_byte_array(&ca_pem)?
        };
        let host = SignalV2Host::new(SignalV2Config {
            url,
            call_cid,
            unified_session_id,
            initial_token,
            ca_pem,
            include_metadata: include_metadata == JNI_TRUE,
            e2ee: false,
            publish_audio: publish_audio == JNI_TRUE,
            bitrate,
        })?;
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        registry()
            .lock()
            .map_err(|_| anyhow::anyhow!("registry"))?
            .insert(id, Arc::new(host));
        Ok(id)
    }));
    match r {
        Ok(Ok(id)) => id,
        Ok(Err(e)) => {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalArgumentException",
                &format!("{e:#}"),
            );
            0
        }
        Err(_) => {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalStateException",
                "signal-v2: panic",
            );
            0
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeJoin(_: JNIEnv, _: JClass, h: jlong) {
    guard((), || {
        if let Some(c) = get(h) {
            c.join();
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeSupplyToken<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    request_id: jlong,
    jwt: JString<'l>,
) {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        if request_id < 0 {
            anyhow::bail!("requestId must be >= 0");
        }
        let Some(c) = get(h) else {
            return Ok(());
        };
        let tok = string_checked(&mut env, &jwt, "jwt")?.unwrap_or_default();
        c.supply_token(request_id as u64, tok);
        Ok(())
    }));
    match r {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalArgumentException",
                &format!("{e:#}"),
            );
        }
        Err(_) => {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalStateException",
                "signal-v2: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativePublishJson<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    tracks_json: JString<'l>,
) {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        let Some(c) = get(h) else {
            return Err(SignalV2Error::State("signal v2 client closed".into()).into());
        };
        let tracks_json = string_checked(&mut env, &tracks_json, "tracksJson")
            .map_err(|e| SignalV2Error::InvalidArgument(format!("{e:#}")))?
            .ok_or_else(|| SignalV2Error::InvalidArgument("tracksJson is required".into()))?;
        c.publish_json(&tracks_json)
    }));
    match r {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            throw_for_ctl_error(&mut env, &e);
        }
        Err(_) => {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalStateException",
                "signal-v2: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeSubscribeJson<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    subs_json: JString<'l>,
) {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        let Some(c) = get(h) else {
            return Err(SignalV2Error::State("signal v2 client closed".into()).into());
        };
        let subs_json = string_checked(&mut env, &subs_json, "subsJson")
            .map_err(|e| SignalV2Error::InvalidArgument(format!("{e:#}")))?
            .ok_or_else(|| SignalV2Error::InvalidArgument("subsJson is required".into()))?;
        c.subscribe_json(&subs_json)
    }));
    match r {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            throw_for_ctl_error(&mut env, &e);
        }
        Err(_) => {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalStateException",
                "signal-v2: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeSendEvent<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    name: JString<'l>,
    data: JByteArray<'l>,
) {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        let Some(c) = get(h) else {
            return Err(SignalV2Error::State("signal v2 client closed".into()).into());
        };
        let name = string_checked(&mut env, &name, "name")
            .map_err(|e| SignalV2Error::InvalidArgument(format!("{e:#}")))?
            .ok_or_else(|| SignalV2Error::InvalidArgument("name is required".into()))?;
        if env.exception_check().unwrap_or(false) || data.is_null() {
            return Err(SignalV2Error::InvalidArgument("data is required".into()).into());
        }
        let data_len = env
            .get_array_length(&data)
            .map_err(|e| SignalV2Error::InvalidArgument(format!("invalid data: {e}")))?;
        if data_len < 0 || data_len as usize > media_signal::MAX_CUSTOM_EVENT_DATA {
            return Err(SignalV2Error::InvalidArgument("invalid custom event".into()).into());
        }
        let bytes = env
            .convert_byte_array(&data)
            .map_err(|e| SignalV2Error::InvalidArgument(format!("invalid data: {e}")))?;
        c.send_event(&name, &bytes).map_err(Into::into)
    }));
    match r {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            throw_for_ctl_error(&mut env, &e);
        }
        Err(_) => {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalStateException",
                "signal-v2: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeSendUnreliableEvent<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    name: JString<'l>,
    data: JByteArray<'l>,
) -> jboolean {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<jboolean> {
        let Some(c) = get(h) else {
            return Err(SignalV2Error::State("signal v2 client closed".into()).into());
        };
        let name = string_checked(&mut env, &name, "name")
            .map_err(|e| SignalV2Error::InvalidArgument(format!("{e:#}")))?
            .ok_or_else(|| SignalV2Error::InvalidArgument("name is required".into()))?;
        if env.exception_check().unwrap_or(false) || data.is_null() {
            return Err(SignalV2Error::InvalidArgument("data is required".into()).into());
        }
        let data_len = env
            .get_array_length(&data)
            .map_err(|e| SignalV2Error::InvalidArgument(format!("invalid data: {e}")))?;
        if data_len < 0 || data_len as usize > media_signal::MAX_UNRELIABLE_CUSTOM_EVENT_DATA {
            return Err(SignalV2Error::InvalidArgument("invalid custom event".into()).into());
        }
        let bytes = env
            .convert_byte_array(&data)
            .map_err(|e| SignalV2Error::InvalidArgument(format!("invalid data: {e}")))?;
        Ok(if c.send_unreliable_event(&name, &bytes)? {
            JNI_TRUE
        } else {
            JNI_FALSE
        })
    }));
    match r {
        Ok(Ok(ok)) => ok,
        Ok(Err(e)) => {
            throw_for_ctl_error(&mut env, &e);
            JNI_FALSE
        }
        Err(_) => {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalStateException",
                "signal-v2: panic",
            );
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeNetworkChanged(
    _: JNIEnv,
    _: JClass,
    h: jlong,
) {
    guard((), || {
        if let Some(c) = get(h) {
            c.network_changed();
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeSetMuted(
    _: JNIEnv,
    _: JClass,
    h: jlong,
    muted: jboolean,
) {
    guard((), || {
        if let Some(c) = get(h) {
            c.set_muted(muted == JNI_TRUE);
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeMediaCapable(
    _: JNIEnv,
    _: JClass,
    h: jlong,
) -> jboolean {
    guard(JNI_FALSE, || {
        if get(h).is_some_and(|c| c.media_capable()) {
            JNI_TRUE
        } else {
            JNI_FALSE
        }
    })
}

/// Copies `n` samples of `pcm[0, n)` into the capture ring; enforces `0 <= n <= pcm.size`.
/// Processes arbitrarily large arrays in `AUDIO_CHUNK` blocks without silent truncation.
#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativePushCapture<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    pcm: JFloatArray<'l>,
    n: jint,
) -> jint {
    let r = catch_unwind(AssertUnwindSafe(|| -> jint {
        if env.exception_check().unwrap_or(false) {
            return 0;
        }
        if pcm.is_null() {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalArgumentException",
                "pcm array is null",
            );
            return 0;
        }
        let Ok(arr_len) = env.get_array_length(&pcm) else {
            return 0;
        };
        if n < 0 || n > arr_len {
            throw_if_clear(
                &mut env,
                "java/lang/IndexOutOfBoundsException",
                &format!("n={n} out of bounds for pcm.size={arr_len}"),
            );
            return 0;
        }
        let Some(c) = get(h) else { return 0 };
        let total = n as usize;
        let mut buf = [0f32; AUDIO_CHUNK];
        let mut offset = 0usize;
        let mut pushed_total = 0usize;
        while offset < total {
            let chunk = (total - offset).min(AUDIO_CHUNK);
            if env
                .get_float_array_region(&pcm, offset as jint, &mut buf[..chunk])
                .is_err()
            {
                break;
            }
            let taken = c.push_capture(&buf[..chunk]);
            pushed_total += taken;
            offset += chunk;
            if taken < chunk {
                let skipped = total.saturating_sub(offset);
                if skipped > 0 {
                    c.note_capture_dropped_samples(skipped as u64);
                }
                break;
            }
        }
        pushed_total as jint
    }));
    r.unwrap_or_else(|_| {
        throw_if_clear(
            &mut env,
            "java/lang/IllegalStateException",
            "signal-v2: panic",
        );
        0
    })
}

/// Fills `n` samples of `out[0, n)` from the render ring (zero when empty); enforces
/// `0 <= n <= out.size` and processes large buffers in `AUDIO_CHUNK` blocks.
#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativePullRender<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    out: JFloatArray<'l>,
    n: jint,
) -> jint {
    let r = catch_unwind(AssertUnwindSafe(|| -> jint {
        if env.exception_check().unwrap_or(false) {
            return 0;
        }
        if out.is_null() {
            throw_if_clear(
                &mut env,
                "java/lang/IllegalArgumentException",
                "out array is null",
            );
            return 0;
        }
        let Ok(arr_len) = env.get_array_length(&out) else {
            return 0;
        };
        if n < 0 || n > arr_len {
            throw_if_clear(
                &mut env,
                "java/lang/IndexOutOfBoundsException",
                &format!("n={n} out of bounds for out.size={arr_len}"),
            );
            return 0;
        }
        let client = get(h);
        let total = n as usize;
        let mut buf = [0f32; AUDIO_CHUNK];
        let mut offset = 0usize;
        let mut got_total = 0usize;
        while offset < total {
            let chunk = (total - offset).min(AUDIO_CHUNK);
            let got = match &client {
                Some(c) => c.pull_render(&mut buf[..chunk]),
                None => {
                    buf[..chunk].fill(0.0);
                    0
                }
            };
            if env
                .set_float_array_region(&out, offset as jint, &buf[..chunk])
                .is_err()
            {
                break;
            }
            got_total += got;
            offset += chunk;
        }
        got_total as jint
    }));
    r.unwrap_or_else(|_| {
        throw_if_clear(
            &mut env,
            "java/lang/IllegalStateException",
            "signal-v2: panic",
        );
        0
    })
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeSendRtp<'l>(
    env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    pkt: JByteArray<'l>,
) -> jboolean {
    guard(JNI_FALSE, || {
        if env.exception_check().unwrap_or(false) || pkt.is_null() {
            return JNI_FALSE;
        }
        let Some(c) = get(h) else {
            return JNI_FALSE;
        };
        let Ok(bytes) = env.convert_byte_array(&pkt) else {
            return JNI_FALSE;
        };
        if c.send_rtp(&bytes) {
            JNI_TRUE
        } else {
            JNI_FALSE
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeSendRtcp<'l>(
    env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    pkt: JByteArray<'l>,
) -> jboolean {
    guard(JNI_FALSE, || {
        if env.exception_check().unwrap_or(false) || pkt.is_null() {
            return JNI_FALSE;
        }
        let Some(c) = get(h) else {
            return JNI_FALSE;
        };
        let Ok(bytes) = env.convert_byte_array(&pkt) else {
            return JNI_FALSE;
        };
        if c.send_rtcp(&bytes) {
            JNI_TRUE
        } else {
            JNI_FALSE
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeResolveSsrcJson<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    ssrc: jint,
) -> jstring {
    guard(std::ptr::null_mut(), || {
        let s = get(h)
            .map(|c| c.resolve_ssrc_json(ssrc as u32))
            .unwrap_or_else(|| "null".into());
        new_jstring(&mut env, &s)
    })
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeResolveSsrcMediaJson<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    ssrc: jint,
    payload_type: jint,
) -> jstring {
    guard(std::ptr::null_mut(), || {
        if !(0..=127).contains(&payload_type) {
            return new_jstring(&mut env, "null");
        }
        let pt = payload_type as u8;
        let s = get(h)
            .map(|c| c.resolve_ssrc_media_json(ssrc as u32, pt))
            .unwrap_or_else(|| "null".into());
        new_jstring(&mut env, &s)
    })
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeSnapshotJson<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
) -> jstring {
    guard(std::ptr::null_mut(), || {
        let s = get(h)
            .map(|c| c.snapshot_json())
            .unwrap_or_else(|| "{}".into());
        new_jstring(&mut env, &s)
    })
}

#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativePollEvent<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    timeout_ms: jint,
) -> jstring {
    guard(std::ptr::null_mut(), || {
        let Some(c) = get(h) else {
            return std::ptr::null_mut();
        };
        match c.poll_event(Duration::from_millis(timeout_ms.max(0) as u64)) {
            Some(s) => new_jstring(&mut env, &s),
            None => std::ptr::null_mut(),
        }
    })
}

/// Sends final QST1 stats + CLOSE(LEAVE) and ends the call (synchronous, idempotent).
#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeLeave(
    _: JNIEnv,
    _: JClass,
    h: jlong,
) {
    guard((), || {
        if let Some(c) = get(h) {
            c.leave();
        }
    })
}

/// Leaves if needed and frees the handle; later calls with it do nothing.
#[no_mangle]
pub extern "system" fn Java_io_quicaudio_SignalV2Bridge_nativeDestroy(
    _: JNIEnv,
    _: JClass,
    h: jlong,
) {
    guard((), || {
        let c = registry().lock().ok().and_then(|mut r| r.remove(&h));
        if let Some(c) = c {
            c.close();
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_utf16_preserves_nul_and_supplementary_emoji_and_rejects_lone_surrogates() {
        assert_eq!(decode_utf16_string(&[], "empty").unwrap(), "");
        let input = "A\u{0000}😀";
        let units: Vec<u16> = input.encode_utf16().collect();
        assert_eq!(units, vec![0x0041, 0x0000, 0xD83D, 0xDE00]);
        let decoded = decode_utf16_string(&units, "test").unwrap();
        assert_eq!(decoded, input);
        assert_eq!(decoded.chars().collect::<Vec<_>>(), vec!['A', '\0', '😀']);

        let mixed = "\0hello-世界-🎵-\0-end";
        let mixed_units: Vec<u16> = mixed.encode_utf16().collect();
        assert_eq!(decode_utf16_string(&mixed_units, "mixed").unwrap(), mixed);

        // Lone high surrogate must fail cleanly instead of panicking or corrupting.
        assert!(decode_utf16_string(&[0x0041, 0xD83D], "bad_high").is_err());
        // Lone low surrogate must fail cleanly.
        assert!(decode_utf16_string(&[0xDE00, 0x0041], "bad_low").is_err());
    }
}
