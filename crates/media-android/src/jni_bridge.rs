//! Poll-only JNI entry points for `io.getstream.piccolo.NativeBridge` (Kotlin, in the AAR).
//! Poll-only: no callbacks into Java and no thread attaching.
//! Handles live in a registry so calls racing `nativeDestroy` safely become no-ops; panics
//! are caught at the boundary and turned into Java exceptions or safe fallbacks.
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use jni::objects::{JByteArray, JByteBuffer, JClass, JFloatArray, JString};
use jni::sys::{jboolean, jint, jlong, jstring, JNI_FALSE, JNI_TRUE};
use jni::JNIEnv;

use crate::host::{Host, HostConfig, HostError};

const AUDIO_CHUNK: usize = 960;
const STACK_PACKET_CAP: usize = 2048;

/// Reads a Java `byte[]` into a stack buffer for packets `<= STACK_PACKET_CAP` bytes
/// (zero heap allocations on the RTP/RTCP/ephemeral hot path), falling back to a heap
/// `Vec<u8>` only for larger arrays.
fn with_byte_array_bytes<R>(
    env: &JNIEnv,
    arr: &JByteArray,
    f: impl FnOnce(&[u8]) -> R,
) -> Option<R> {
    let raw_len = env.get_array_length(arr).ok()?;
    if raw_len < 0 {
        return None;
    }
    let len = raw_len as usize;
    if len == 0 {
        return Some(f(&[]));
    }
    if len <= STACK_PACKET_CAP {
        let mut stack = [0i8; STACK_PACKET_CAP];
        env.get_byte_array_region(arr, 0, &mut stack[..len]).ok()?;
        // SAFETY: `i8` and `u8` have identical size and alignment (1), and `stack[..len]` is initialized.
        let bytes = unsafe { std::slice::from_raw_parts(stack.as_ptr().cast::<u8>(), len) };
        return Some(f(bytes));
    }
    let bytes = env.convert_byte_array(arr).ok()?;
    Some(f(&bytes))
}

fn registry() -> &'static RwLock<HashMap<i64, Arc<Host>>> {
    static R: OnceLock<RwLock<HashMap<i64, Arc<Host>>>> = OnceLock::new();
    R.get_or_init(Default::default)
}
static NEXT: AtomicI64 = AtomicI64::new(1);

fn get(h: jlong) -> Option<Arc<Host>> {
    registry().read().ok()?.get(&h).cloned()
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
    let raw_env = env.get_raw();
    // SAFETY: `raw_env` is valid for this call.
    let Some(new_str) = (unsafe { (**raw_env).NewString }) else {
        return std::ptr::null_mut();
    };
    const STACK_UTF16_CAP: usize = 512;
    if s.len() <= STACK_UTF16_CAP {
        let mut stack = [0u16; STACK_UTF16_CAP];
        let mut len = 0usize;
        for u in s.encode_utf16() {
            stack[len] = u;
            len += 1;
        }
        let Ok(jlen) = jni::sys::jsize::try_from(len) else {
            return std::ptr::null_mut();
        };
        // SAFETY: `raw_env` is valid and `stack[..len]` holds `len` UTF-16 code units.
        return unsafe { new_str(raw_env, stack.as_ptr(), jlen) };
    }
    let units: Vec<u16> = s.encode_utf16().collect();
    let Ok(len) = jni::sys::jsize::try_from(units.len()) else {
        return std::ptr::null_mut();
    };
    // SAFETY: `raw_env` is valid for this call and `units` holds `len` UTF-16 code units.
    unsafe { new_str(raw_env, units.as_ptr(), len) }
}

fn throw_if_clear(env: &mut JNIEnv, class: &str, msg: &str) {
    if !env.exception_check().unwrap_or(true) {
        let _ = env.throw_new(class, msg);
    }
}

fn throw_for_ctl_error(env: &mut JNIEnv, err: &anyhow::Error) {
    let class = match err.downcast_ref::<HostError>() {
        Some(HostError::InvalidArgument(_)) => "java/lang/IllegalArgumentException",
        Some(HostError::State(_)) | None => "java/lang/IllegalStateException",
    };
    throw_if_clear(env, class, &format!("{err:#}"));
}

#[allow(clippy::too_many_arguments)]
#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeCreate<'l>(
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
    red: jboolean,
    rtx: jboolean,
    allow_cross_host_migrate: jboolean,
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
        let host = Host::new(HostConfig {
            url,
            call_cid,
            unified_session_id,
            initial_token,
            ca_pem,
            include_metadata: include_metadata == JNI_TRUE,
            e2ee: false,
            publish_audio: publish_audio == JNI_TRUE,
            bitrate,
            red: red == JNI_TRUE,
            rtx: rtx == JNI_TRUE,
            allow_cross_host_migrate: allow_cross_host_migrate == JNI_TRUE,
        })?;
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        registry()
            .write()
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
                "piccolo: panic",
            );
            0
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeJoin(
    _: JNIEnv,
    _: JClass,
    h: jlong,
) {
    guard((), || {
        if let Some(c) = get(h) {
            c.join();
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeSupplyToken<'l>(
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
                "piccolo: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativePublishJson<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    tracks_json: JString<'l>,
) {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        let Some(c) = get(h) else {
            return Err(HostError::State("client closed".into()).into());
        };
        let tracks_json = string_checked(&mut env, &tracks_json, "tracksJson")
            .map_err(|e| HostError::InvalidArgument(format!("{e:#}")))?
            .ok_or_else(|| HostError::InvalidArgument("tracksJson is required".into()))?;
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
                "piccolo: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeSubscribeJson<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    subs_json: JString<'l>,
) {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        let Some(c) = get(h) else {
            return Err(HostError::State("client closed".into()).into());
        };
        let subs_json = string_checked(&mut env, &subs_json, "subsJson")
            .map_err(|e| HostError::InvalidArgument(format!("{e:#}")))?
            .ok_or_else(|| HostError::InvalidArgument("subsJson is required".into()))?;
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
                "piccolo: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeSendEvent<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    name: JString<'l>,
    data: JByteArray<'l>,
) {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        let Some(c) = get(h) else {
            return Err(HostError::State("client closed".into()).into());
        };
        let name = string_checked(&mut env, &name, "name")
            .map_err(|e| HostError::InvalidArgument(format!("{e:#}")))?
            .ok_or_else(|| HostError::InvalidArgument("name is required".into()))?;
        if env.exception_check().unwrap_or(false) || data.is_null() {
            return Err(HostError::InvalidArgument("data is required".into()).into());
        }
        let data_len = env
            .get_array_length(&data)
            .map_err(|e| HostError::InvalidArgument(format!("invalid data: {e}")))?;
        if data_len < 0 || data_len as usize > media_signal::MAX_CUSTOM_EVENT_DATA {
            return Err(HostError::InvalidArgument("invalid custom event".into()).into());
        }
        let bytes = env
            .convert_byte_array(&data)
            .map_err(|e| HostError::InvalidArgument(format!("invalid data: {e}")))?;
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
                "piccolo: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeSendUnreliableEvent<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    name: JString<'l>,
    data: JByteArray<'l>,
) -> jboolean {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<jboolean> {
        let Some(c) = get(h) else {
            return Err(HostError::State("client closed".into()).into());
        };
        let name = string_checked(&mut env, &name, "name")
            .map_err(|e| HostError::InvalidArgument(format!("{e:#}")))?
            .ok_or_else(|| HostError::InvalidArgument("name is required".into()))?;
        if env.exception_check().unwrap_or(false) || data.is_null() {
            return Err(HostError::InvalidArgument("data is required".into()).into());
        }
        let data_len = env
            .get_array_length(&data)
            .map_err(|e| HostError::InvalidArgument(format!("invalid data: {e}")))?;
        if data_len < 0 || data_len as usize > media_signal::MAX_UNRELIABLE_CUSTOM_EVENT_DATA {
            return Err(HostError::InvalidArgument("invalid custom event".into()).into());
        }
        let sent =
            with_byte_array_bytes(&env, &data, |bytes| c.send_unreliable_event(&name, bytes))
                .ok_or_else(|| HostError::InvalidArgument("invalid data".into()))??;
        Ok(if sent { JNI_TRUE } else { JNI_FALSE })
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
                "piccolo: panic",
            );
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeNetworkChanged(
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
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeNetworkPath<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    online: jboolean,
    network: JString<'l>,
    addresses: JString<'l>,
) {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        let Some(c) = get(h) else {
            return Ok(());
        };
        let network = string_checked(&mut env, &network, "network")?.unwrap_or_default();
        let addresses = string_checked(&mut env, &addresses, "addresses")?;
        c.network_path(online == JNI_TRUE, &network, addresses.as_deref());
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
                "piccolo: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeSetMuted(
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
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeSetParticipantMuted<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    session_id: JString<'l>,
    muted: jboolean,
) {
    let r = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        let Some(c) = get(h) else {
            return Ok(());
        };
        let sid = string_checked(&mut env, &session_id, "sessionId")?.unwrap_or_default();
        c.set_participant_muted(&sid, muted == JNI_TRUE);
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
                "piccolo: panic",
            );
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeMediaCapable(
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
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativePushCapture<'l>(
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
            "piccolo: panic",
        );
        0
    })
}

/// Fills `n` samples of `out[0, n)` from the render ring (zero when empty); enforces
/// `0 <= n <= out.size` and processes large buffers in `AUDIO_CHUNK` blocks.
#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativePullRender<'l>(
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
            "piccolo: panic",
        );
        0
    })
}

fn direct_buffer_f32_ptr(
    env: &mut JNIEnv,
    buf: &JByteBuffer,
    n: jint,
) -> Option<(*mut f32, usize)> {
    if env.exception_check().unwrap_or(false) {
        return None;
    }
    if buf.is_null() {
        throw_if_clear(
            env,
            "java/lang/IllegalArgumentException",
            "direct ByteBuffer is null",
        );
        return None;
    }
    if n < 0 {
        throw_if_clear(
            env,
            "java/lang/IndexOutOfBoundsException",
            &format!("n={n} must be >= 0"),
        );
        return None;
    }
    let raw_env = env.get_raw();
    let jbuf = buf.as_raw();
    // SAFETY: `raw_env` is valid for this call and `jbuf` is non-null.
    let (ptr, cap) = unsafe {
        let Some(addr_fn) = (**raw_env).GetDirectBufferAddress else {
            throw_if_clear(
                env,
                "java/lang/IllegalStateException",
                "JNI GetDirectBufferAddress unavailable",
            );
            return None;
        };
        let Some(cap_fn) = (**raw_env).GetDirectBufferCapacity else {
            throw_if_clear(
                env,
                "java/lang/IllegalStateException",
                "JNI GetDirectBufferCapacity unavailable",
            );
            return None;
        };
        (addr_fn(raw_env, jbuf), cap_fn(raw_env, jbuf))
    };
    if ptr.is_null() || cap < 0 {
        throw_if_clear(
            env,
            "java/lang/IllegalArgumentException",
            "ByteBuffer must be direct",
        );
        return None;
    }
    if (ptr as usize) % std::mem::align_of::<f32>() != 0 {
        throw_if_clear(
            env,
            "java/lang/IllegalArgumentException",
            "direct ByteBuffer must be 4-byte aligned",
        );
        return None;
    }
    let count = n as usize;
    let needed = count.checked_mul(std::mem::size_of::<f32>());
    if needed.is_none_or(|b| b > cap as usize) {
        throw_if_clear(
            env,
            "java/lang/IndexOutOfBoundsException",
            &format!(
                "n={n} ({} bytes) out of bounds for direct ByteBuffer capacity={cap}",
                count.saturating_mul(std::mem::size_of::<f32>())
            ),
        );
        return None;
    }
    Some((ptr.cast::<f32>(), count))
}

/// Zero-copy capture push from a 4-byte-aligned direct `ByteBuffer` holding `n` native-endian f32 samples.
#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativePushCaptureDirect<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    buf: JByteBuffer<'l>,
    n: jint,
) -> jint {
    let r = catch_unwind(AssertUnwindSafe(|| -> jint {
        let Some((ptr, count)) = direct_buffer_f32_ptr(&mut env, &buf, n) else {
            return 0;
        };
        let Some(c) = get(h) else { return 0 };
        let samples: &[f32] = if count == 0 {
            &[]
        } else {
            // SAFETY: `direct_buffer_f32_ptr` validated `ptr` is non-null, 4-byte aligned,
            // and covers at least `count * 4` bytes of readable direct ByteBuffer memory.
            unsafe { std::slice::from_raw_parts(ptr.cast_const(), count) }
        };
        c.push_capture(samples) as jint
    }));
    r.unwrap_or_else(|_| {
        throw_if_clear(
            &mut env,
            "java/lang/IllegalStateException",
            "piccolo: panic",
        );
        0
    })
}

/// Zero-copy render pull into a 4-byte-aligned direct `ByteBuffer` holding `n` native-endian f32 samples.
#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativePullRenderDirect<'l>(
    mut env: JNIEnv<'l>,
    _: JClass<'l>,
    h: jlong,
    buf: JByteBuffer<'l>,
    n: jint,
) -> jint {
    let r = catch_unwind(AssertUnwindSafe(|| -> jint {
        let Some((ptr, count)) = direct_buffer_f32_ptr(&mut env, &buf, n) else {
            return 0;
        };
        let samples: &mut [f32] = if count == 0 {
            &mut []
        } else {
            // SAFETY: `direct_buffer_f32_ptr` validated `ptr` is non-null, 4-byte aligned,
            // and covers at least `count * 4` bytes; caller provides exclusive write access.
            unsafe { std::slice::from_raw_parts_mut(ptr, count) }
        };
        let Some(c) = get(h) else {
            samples.fill(0.0);
            return 0;
        };
        c.pull_render(samples) as jint
    }));
    r.unwrap_or_else(|_| {
        throw_if_clear(
            &mut env,
            "java/lang/IllegalStateException",
            "piccolo: panic",
        );
        0
    })
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeSendRtp<'l>(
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
        if with_byte_array_bytes(&env, &pkt, |bytes| c.send_rtp(bytes)).unwrap_or(false) {
            JNI_TRUE
        } else {
            JNI_FALSE
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeSendRtcp<'l>(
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
        if with_byte_array_bytes(&env, &pkt, |bytes| c.send_rtcp(bytes)).unwrap_or(false) {
            JNI_TRUE
        } else {
            JNI_FALSE
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeResolveSsrcMediaJson<'l>(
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
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeCaptureDroppedSamples(
    _: JNIEnv,
    _: JClass,
    h: jlong,
) -> jlong {
    guard(0, || {
        get(h)
            .map(|c| c.capture_dropped_samples() as jlong)
            .unwrap_or(0)
    })
}

#[no_mangle]
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeSnapshotJson<'l>(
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
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativePollEvent<'l>(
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
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeLeave(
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
pub extern "system" fn Java_io_getstream_piccolo_NativeBridge_nativeDestroy(
    _: JNIEnv,
    _: JClass,
    h: jlong,
) {
    guard((), || {
        let c = registry().write().ok().and_then(|mut r| r.remove(&h));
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
