use anyhow::{bail, Context, Result};
use piccolo::host::{Host, HostConfig};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const SAMPLE_RATE: usize = 48_000;
const FRAME_SAMPLES: usize = 480; // 10 ms hardware callback cadence at 48 kHz
const FRAME_MS: u64 = 10;

/// Abortable barrier so a peer failure unblocks its sibling instead of deadlocking.
struct SyncBarrier {
    state: Mutex<(usize, bool)>,
    cv: Condvar,
    parties: usize,
}

impl SyncBarrier {
    fn new(parties: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((0, false)),
            cv: Condvar::new(),
            parties,
        })
    }

    fn wait(&self) -> Result<()> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.1 {
            bail!("barrier aborted by sibling peer");
        }
        st.0 += 1;
        if st.0 >= self.parties {
            self.cv.notify_all();
            return Ok(());
        }
        while st.0 < self.parties && !st.1 {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        if st.1 {
            bail!("barrier aborted by sibling peer");
        }
        Ok(())
    }

    fn abort(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.1 = true;
        self.cv.notify_all();
    }
}

struct BarrierGuard {
    barriers: Vec<Arc<SyncBarrier>>,
    armed: bool,
}

impl BarrierGuard {
    fn new(barriers: Vec<Arc<SyncBarrier>>) -> Self {
        Self {
            barriers,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for BarrierGuard {
    fn drop(&mut self) {
        if self.armed {
            for b in &self.barriers {
                b.abort();
            }
        }
    }
}

fn parse_args() -> Result<HashMap<String, String>> {
    let mut map = HashMap::new();
    let mut args = std::env::args().skip(1);
    while let Some(k) = args.next() {
        let key = k
            .strip_prefix("--")
            .with_context(|| format!("expected --flag, got {k}"))?;
        let val = args
            .next()
            .with_context(|| format!("missing value for --{key}"))?;
        map.insert(key.to_owned(), val);
    }
    Ok(map)
}

fn req<'a>(args: &'a HashMap<String, String>, key: &str) -> Result<&'a str> {
    args.get(key)
        .map(String::as_str)
        .with_context(|| format!("missing --{key}"))
}

fn read_wav_mono_f32(path: &str) -> Result<(u32, Vec<f32>)> {
    let mut bytes = Vec::new();
    File::open(path)
        .with_context(|| format!("open {path}"))?
        .read_to_end(&mut bytes)?;
    if bytes.len() < 44 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        bail!("invalid WAV header: {path}");
    }
    let mut off = 12usize;
    let mut sample_rate = 0u32;
    let mut channels = 0u16;
    let mut bits = 0u16;
    let mut audio_fmt = 0u16;
    let mut data: Option<&[u8]> = None;
    while off + 8 <= bytes.len() {
        let id = &bytes[off..off + 4];
        let sz = u32::from_le_bytes(bytes[off + 4..off + 8].try_into().unwrap()) as usize;
        off += 8;
        if off + sz > bytes.len() {
            bail!("truncated WAV chunk");
        }
        let body = &bytes[off..off + sz];
        if id == b"fmt " && sz >= 16 {
            audio_fmt = u16::from_le_bytes([body[0], body[1]]);
            channels = u16::from_le_bytes([body[2], body[3]]);
            sample_rate = u32::from_le_bytes([body[4], body[5], body[6], body[7]]);
            bits = u16::from_le_bytes([body[14], body[15]]);
        } else if id == b"data" {
            data = Some(body);
        }
        off += sz + (sz & 1);
    }
    let pcm = data.context("WAV missing data chunk")?;
    if channels != 1 {
        bail!("expected mono WAV, got ch={channels}");
    }
    let mut out = Vec::new();
    match (audio_fmt, bits) {
        (1, 16) => {
            out.reserve(pcm.len() / 2);
            for c in pcm.chunks_exact(2) {
                let s = i16::from_le_bytes([c[0], c[1]]);
                out.push(s as f32 / 32768.0);
            }
        }
        (3, 32) => {
            out.reserve(pcm.len() / 4);
            for c in pcm.chunks_exact(4) {
                out.push(f32::from_le_bytes([c[0], c[1], c[2], c[3]]));
            }
        }
        _ => bail!("unsupported WAV format fmt={audio_fmt} bits={bits}"),
    }
    Ok((sample_rate, out))
}

fn write_wav_mono_i16(path: &str, sample_rate: u32, samples: &[f32]) -> Result<()> {
    let data_bytes = (samples.len() * 2) as u32;
    let mut f = File::create(path).with_context(|| format!("create {path}"))?;
    f.write_all(b"RIFF")?;
    f.write_all(&(36 + data_bytes).to_le_bytes())?;
    f.write_all(b"WAVE")?;
    f.write_all(b"fmt ")?;
    f.write_all(&16u32.to_le_bytes())?;
    f.write_all(&1u16.to_le_bytes())?;
    f.write_all(&1u16.to_le_bytes())?;
    f.write_all(&sample_rate.to_le_bytes())?;
    f.write_all(&(sample_rate * 2).to_le_bytes())?;
    f.write_all(&2u16.to_le_bytes())?;
    f.write_all(&16u16.to_le_bytes())?;
    f.write_all(b"data")?;
    f.write_all(&data_bytes.to_le_bytes())?;
    let mut buf = Vec::with_capacity(samples.len() * 2);
    for &s in samples {
        let clamped = if s.is_finite() {
            s.clamp(-1.0, 1.0)
        } else {
            0.0
        };
        let v = (clamped * 32767.0).round() as i16;
        buf.extend_from_slice(&v.to_le_bytes());
    }
    f.write_all(&buf)?;
    Ok(())
}

/// Room echo model: 40 ms base delay, 3-tap reverb tail (40, 48, 58 ms), and soft
/// speaker saturation.
struct RoomEchoSim {
    buf: Vec<f32>,
    pos: usize,
    gain: f32,
}

impl RoomEchoSim {
    fn new(gain: f32) -> Self {
        Self {
            buf: vec![0.0; 4096],
            pos: 0,
            gain,
        }
    }

    fn process_sample(&mut self, render_sample: f32) -> f32 {
        let spk = (1.5 * render_sample).tanh() / 1.5;
        self.buf[self.pos] = if spk.is_finite() { spk } else { 0.0 };
        let len = self.buf.len();
        let tap = |delay_ms: usize| -> f32 {
            let d = delay_ms * (SAMPLE_RATE / 1000);
            self.buf[(self.pos + len - d) % len]
        };
        let echo = self.gain * (0.72 * tap(40) + 0.20 * tap(48) + 0.08 * tap(58));
        self.pos = (self.pos + 1) % len;
        echo
    }
}

/// Local TCP proxy that forces TLS/TCP (no UDP listener) or WSS (drops TLS ClientHello
/// advertising ALPN "stream-sfu-v2" so the client falls back to HTTP/1.1 WSS).
struct TransportProxy {
    addr: String,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl TransportProxy {
    fn start(target_addr: String, drop_alpn_sfu: bool) -> Result<Self> {
        let ln = TcpListener::bind("127.0.0.1:0").context("bind proxy")?;
        let addr = ln.local_addr()?.to_string();
        ln.set_nonblocking(true)?;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match ln.accept() {
                    Ok((client, _)) => {
                        let target = target_addr.clone();
                        thread::spawn(move || {
                            let _ = handle_proxy_conn(client, &target, drop_alpn_sfu);
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Self {
            addr,
            stop,
            handle: Some(handle),
        })
    }
}

impl Drop for TransportProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn handle_proxy_conn(mut client: TcpStream, target: &str, drop_alpn_sfu: bool) -> Result<()> {
    client.set_nonblocking(false)?;
    let _ = client.set_nodelay(true);
    let mut initial = Vec::new();
    if drop_alpn_sfu {
        client.set_read_timeout(Some(Duration::from_millis(1000)))?;
        let mut buf = vec![0u8; 16 * 1024];
        let mut got = 0usize;
        loop {
            let n = client.read(&mut buf[got..])?;
            if n == 0 {
                return Ok(());
            }
            got += n;
            if got >= 5 {
                if buf[0] != 0x16 {
                    // Not a TLS handshake record; forward unmodified.
                    break;
                }
                let rec_len = u16::from_be_bytes([buf[3], buf[4]]) as usize;
                if got >= 5 + rec_len || got == buf.len() {
                    break;
                }
            }
        }
        client.set_read_timeout(None)?;
        // Match length-prefixed ALPN entry for "stream-sfu-v2" (0x0d + 13 bytes).
        let needle = b"\x0dstream-sfu-v2";
        if buf[0] == 0x16 && buf[..got].windows(needle.len()).any(|w| w == needle) {
            let _ = client.shutdown(Shutdown::Both);
            return Ok(());
        }
        initial.extend_from_slice(&buf[..got]);
    }
    let mut upstream = TcpStream::connect(target)?;
    let _ = upstream.set_nodelay(true);
    if !initial.is_empty() {
        upstream.write_all(&initial)?;
    }
    let mut c_rd = client.try_clone()?;
    let mut u_wr = upstream.try_clone()?;
    let t = thread::spawn(move || {
        let _ = std::io::copy(&mut c_rd, &mut u_wr);
        let _ = u_wr.shutdown(Shutdown::Write);
    });
    let _ = std::io::copy(&mut upstream, &mut client);
    let _ = client.shutdown(Shutdown::Write);
    let _ = t.join();
    Ok(())
}

#[derive(Clone)]
struct PeerSpec {
    user_id: String,
    name: String,
    url: String,
    call_cid: String,
    ca_pem: Vec<u8>,
    publish_audio: bool,
    speech: Vec<f32>,
    speech_start_ms: u64,
    echo_gain: f32,
    aec_enabled: bool,
    aec_delay_ms: i32,
    total_ms: u64,
    mute_window_ms: Option<(u64, u64)>,
    netchange_ms: Option<u64>,
    record_wav: Option<String>,
}

fn drain_events(
    host: &Host,
    auth_json: &str,
    t0: Option<Instant>,
    events_count: &mut u64,
    errors: &mut Vec<String>,
    transitions: &mut Vec<Value>,
    final_transport: &mut String,
) {
    while let Some(raw) = host.poll_event(Duration::ZERO) {
        *events_count += 1;
        let Ok(ev) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let t_ms = t0
            .map(|s| s.elapsed().as_secs_f64() * 1000.0)
            .unwrap_or(0.0);
        match ev.get("type").and_then(Value::as_str) {
            Some("token_required") => {
                if let Some(req_id) = ev.get("request_id").and_then(Value::as_u64) {
                    host.supply_token(req_id, auth_json.to_owned());
                }
            }
            Some("error") => errors.push(raw),
            Some("state_changed") => {
                transitions.push(json!({
                    "t_ms": t_ms,
                    "from": ev.get("from").and_then(Value::as_str).unwrap_or(""),
                    "to": ev.get("to").and_then(Value::as_str).unwrap_or(""),
                }));
            }
            Some("attached") => {
                if let Some(tr) = ev.get("transport").and_then(Value::as_str) {
                    if !tr.is_empty() {
                        *final_transport = tr.to_owned();
                    }
                }
                transitions.push(json!({
                    "t_ms": t_ms,
                    "event": "attached",
                    "transport": final_transport.as_str(),
                    "generation": ev.get("generation"),
                }));
            }
            _ => {}
        }
    }
}

fn run_peer(
    spec: PeerSpec,
    attach_barrier: Arc<SyncBarrier>,
    go_barrier: Arc<SyncBarrier>,
    done_barrier: Arc<SyncBarrier>,
) -> Result<Value> {
    let mut guard = BarrierGuard::new(vec![
        Arc::clone(&attach_barrier),
        Arc::clone(&go_barrier),
        Arc::clone(&done_barrier),
    ]);
    let auth_json = json!({
        "user_id": spec.user_id,
        "name": spec.name,
    })
    .to_string();

    let cfg = HostConfig {
        url: spec.url.clone(),
        call_cid: spec.call_cid.clone(),
        initial_token: Some(auth_json.clone()),
        ca_pem: spec.ca_pem.clone(),
        include_metadata: true,
        publish_audio: spec.publish_audio,
        bitrate: 32_000,
        red: true,
        rtx: true,
        ..Default::default()
    };

    let host = Host::new(cfg).context("Host::new failed")?;
    let join_start = Instant::now();
    host.join();

    let mut attached_info: Option<Value> = None;
    let mut events_count = 0u64;
    let mut errors = Vec::new();
    let mut transitions = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && attached_info.is_none() {
        let Some(raw) = host.poll_event(Duration::from_millis(25)) else {
            continue;
        };
        events_count += 1;
        let Ok(ev) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        match ev.get("type").and_then(Value::as_str) {
            Some("token_required") => {
                if let Some(req_id) = ev.get("request_id").and_then(Value::as_u64) {
                    host.supply_token(req_id, auth_json.clone());
                }
            }
            Some("attached") => attached_info = Some(ev),
            Some("error") => errors.push(raw),
            Some("closed") => {
                bail!(
                    "{} closed before attach: {raw} (errors={errors:?})",
                    spec.user_id
                )
            }
            _ => {}
        }
    }
    let att = attached_info.with_context(|| format!("{} attach timeout", spec.user_id))?;
    let join_ms = join_start.elapsed().as_secs_f64() * 1000.0;
    let session_id = att
        .get("session_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let initial_transport = att
        .get("transport")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let mut final_transport = initial_transport.clone();

    host.set_software_aec(spec.aec_enabled, spec.aec_delay_ms);
    if spec.publish_audio {
        host.set_muted(false);
    }

    attach_barrier.wait()?;

    // Prime 600 ms of silence so SFU track subscriptions settle before speech.
    let silence = [0.0f32; FRAME_SAMPLES];
    let mut render_buf = [0.0f32; FRAME_SAMPLES];
    let mut next_prime = Instant::now();
    for _tick in 0..60u64 {
        let now = Instant::now();
        if next_prime > now {
            thread::sleep(next_prime - now);
        } else {
            next_prime = now;
        }
        next_prime += Duration::from_millis(FRAME_MS);
        host.pull_render(&mut render_buf);
        if spec.publish_audio {
            host.push_capture(&silence);
        }
        drain_events(
            &host,
            &auth_json,
            None,
            &mut events_count,
            &mut errors,
            &mut transitions,
            &mut final_transport,
        );
    }

    go_barrier.wait()?;

    let total_ticks = spec.total_ms.div_ceil(FRAME_MS);
    let speech_start_tick = spec.speech_start_ms / FRAME_MS;
    let mut recorded = if spec.record_wav.is_some() {
        Vec::with_capacity((total_ticks as usize) * FRAME_SAMPLES)
    } else {
        Vec::new()
    };
    let mut echo_sim = RoomEchoSim::new(spec.echo_gain);
    let mut capture_buf = [0.0f32; FRAME_SAMPLES];
    let mut render_short_reads = 0u64;
    let mut render_short_samples = 0u64;
    let mut mute_active = false;
    let mut mute_started_ms: Option<f64> = None;
    let mut mute_ended_ms: Option<f64> = None;
    let mut netchange_done = false;
    let mut netchange_actual_ms: Option<f64> = None;
    let mut netchange_wav_ms: Option<f64> = None;
    let mut speech_off = 0usize;
    let mut max_capture_abs = 0.0f32;
    let mut max_render_abs = 0.0f32;

    let t0 = Instant::now();
    // Wait one clean 10 ms period after prime tick 59 so tick 0 does not pull back-to-back.
    let mut next_tick = t0 + Duration::from_millis(FRAME_MS);
    let mut os_stall_resets = 0u64;
    for tick in 0..total_ticks {
        let now = Instant::now();
        if next_tick > now {
            thread::sleep(next_tick - now);
        } else {
            if now.duration_since(next_tick) > Duration::from_millis(FRAME_MS) {
                os_stall_resets += 1;
            }
            next_tick = now;
        }
        next_tick += Duration::from_millis(FRAME_MS);
        let elapsed_ms = tick * FRAME_MS;

        if let Some((m0, m1)) = spec.mute_window_ms {
            let should_mute = elapsed_ms >= m0 && elapsed_ms < m1;
            if should_mute && !mute_active {
                mute_active = true;
                mute_started_ms = Some(elapsed_ms as f64);
                host.set_muted(true);
            } else if !should_mute && mute_active {
                mute_active = false;
                mute_ended_ms = Some(elapsed_ms as f64);
                host.set_muted(false);
            }
        }
        if !netchange_done {
            if let Some(nc_ms) = spec.netchange_ms {
                if elapsed_ms >= nc_ms {
                    netchange_done = true;
                    netchange_actual_ms = Some(t0.elapsed().as_secs_f64() * 1000.0);
                    netchange_wav_ms = Some(elapsed_ms as f64);
                    host.network_changed();
                }
            }
        }

        let got = host.pull_render(&mut render_buf);
        if got < FRAME_SAMPLES {
            render_short_reads += 1;
            render_short_samples += (FRAME_SAMPLES - got) as u64;
        }
        for &s in &render_buf {
            let a = s.abs();
            if a > max_render_abs {
                max_render_abs = a;
            }
        }
        if spec.record_wav.is_some() {
            recorded.extend_from_slice(&render_buf);
        }

        if spec.publish_audio {
            for (i, sample) in capture_buf.iter_mut().enumerate() {
                let near = if tick >= speech_start_tick && speech_off < spec.speech.len() {
                    let v = spec.speech[speech_off];
                    speech_off += 1;
                    v
                } else {
                    0.0
                };
                let echo = if spec.echo_gain > 0.0 {
                    echo_sim.process_sample(render_buf[i])
                } else {
                    0.0
                };
                let mixed = (near + echo).clamp(-1.0, 1.0);
                *sample = mixed;
                let a = mixed.abs();
                if a > max_capture_abs {
                    max_capture_abs = a;
                }
            }
            host.push_capture(&capture_buf);
        }

        drain_events(
            &host,
            &auth_json,
            Some(t0),
            &mut events_count,
            &mut errors,
            &mut transitions,
            &mut final_transport,
        );
    }

    // Snapshot before writing WAV or leaving so both peers still see each other attached.
    let snapshot = serde_json::from_str::<Value>(&host.snapshot_json()).unwrap_or(Value::Null);
    let capture_drops = host.capture_dropped_samples();
    let local_ssrc = host.local_ssrc();

    done_barrier.wait()?;
    guard.disarm();

    if let Some(ref path) = spec.record_wav {
        write_wav_mono_i16(path, SAMPLE_RATE as u32, &recorded)?;
    }

    host.leave();

    Ok(json!({
        "user_id": spec.user_id,
        "session_id": session_id,
        "initial_transport": initial_transport,
        "final_transport": final_transport,
        "join_ms": join_ms,
        "local_ssrc": local_ssrc,
        "publish_audio": spec.publish_audio,
        "echo_gain": spec.echo_gain,
        "aec_enabled": spec.aec_enabled,
        "aec_delay_ms": spec.aec_delay_ms,
        "samples_recorded": recorded.len(),
        "capture_drops": capture_drops,
        "render_short_reads": render_short_reads,
        "render_short_samples": render_short_samples,
        "os_stall_resets": os_stall_resets,
        "max_capture_abs": max_capture_abs,
        "max_render_abs": max_render_abs,
        "mute_started_ms": mute_started_ms,
        "mute_ended_ms": mute_ended_ms,
        "netchange_actual_ms": netchange_actual_ms,
        "netchange_wav_ms": netchange_wav_ms,
        "events_count": events_count,
        "errors": errors,
        "transitions": transitions,
        "final_snapshot_participants": snapshot.get("participants").and_then(Value::as_array).map(|a| a.len()).unwrap_or(0),
    }))
}

/// Rotate speech around a quiet point near `target_offset` with a 10 ms crossfade.
fn rotate_speech(speech: &[f32], target_offset: usize) -> (usize, Vec<f32>) {
    if speech.is_empty() {
        return (0, Vec::new());
    }
    let center = target_offset % speech.len();
    let search_half = (SAMPLE_RATE / 2).min(speech.len() / 4);
    let win = 960.min(speech.len()); // 20 ms energy window
    let step = 240;
    let mut best_off = center;
    let mut best_energy = f64::INFINITY;
    let start = center.saturating_sub(search_half);
    let end = (center + search_half).min(speech.len().saturating_sub(win));
    let mut pos = start;
    while pos <= end {
        let e: f64 = speech[pos..pos + win]
            .iter()
            .map(|&s| (s as f64) * (s as f64))
            .sum();
        if e < best_energy {
            best_energy = e;
            best_off = pos + win / 2;
        }
        pos += step;
    }
    best_off %= speech.len();

    let mut out = Vec::with_capacity(speech.len());
    out.extend_from_slice(&speech[best_off..]);
    out.extend_from_slice(&speech[..best_off]);
    // 10 ms linear fade at wrap seam and boundaries.
    let fade = 480.min(out.len() / 4);
    for i in 0..fade {
        let g = i as f32 / fade as f32;
        out[i] *= g;
        let tail = out.len() - 1 - i;
        out[tail] *= g;
    }
    (best_off, out)
}

fn wait_sfu_empty(ctrl_addr: &str, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(mut stream) = TcpStream::connect(ctrl_addr) {
            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
            let req = format!("GET /status HTTP/1.0\r\nHost: {ctrl_addr}\r\n\r\n");
            if stream.write_all(req.as_bytes()).is_ok() {
                let mut resp = Vec::new();
                if stream.read_to_end(&mut resp).is_ok() {
                    if let Some(body_pos) = resp.windows(4).position(|w| w == b"\r\n\r\n") {
                        if let Ok(v) = serde_json::from_slice::<Value>(&resp[body_pos + 4..]) {
                            let count = v
                                .get("sessions")
                                .and_then(Value::as_array)
                                .map(|a| a.len())
                                .unwrap_or(0);
                            if count == 0 {
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    bail!("SFU at {ctrl_addr} still had active sessions after {timeout:?}")
}

struct Scenario {
    name: &'static str,
    transport: &'static str,
    peer_a: PeerSpec,
    peer_b: PeerSpec,
}

fn main() -> Result<()> {
    let args = parse_args()?;
    let sfu_addr = req(&args, "sfu-addr")?;
    let ctrl_addr = req(&args, "ctrl-addr")?;
    let call_cid = req(&args, "call-cid")?;
    let ca_pem_path = req(&args, "ca-pem")?;
    let speech_wav = req(&args, "speech-wav")?;
    let speech_source = args
        .get("speech-source")
        .map(String::as_str)
        .unwrap_or("unknown");
    let wav_dir = req(&args, "wav-dir")?;
    let out_json = req(&args, "out-json")?;
    let filter = args.get("only").map(String::as_str);

    fs::create_dir_all(wav_dir)?;
    let ca_pem = fs::read(ca_pem_path).with_context(|| format!("read ca {ca_pem_path}"))?;
    let (sr, speech) = read_wav_mono_f32(speech_wav)?;
    if sr as usize != SAMPLE_RATE {
        bail!("expected {SAMPLE_RATE} Hz speech WAV, got {sr}");
    }
    let (barge_offset, barge_speech) = rotate_speech(&speech, speech.len() / 3);

    let tcp_proxy = TransportProxy::start(sfu_addr.to_owned(), false)?;
    let wss_proxy = TransportProxy::start(sfu_addr.to_owned(), true)?;
    let quic_url = format!("wss://{sfu_addr}/signal/v2");
    let tcp_url = format!("wss://{}/signal/v2", tcp_proxy.addr);
    let wss_url = format!("wss://{}/signal/v2", wss_proxy.addr);

    let mk_wav = |name: &str| format!("{wav_dir}/{name}.wav");
    let total_ms = 18_000u64;

    let base_peer = |uid: &str, url: &str| PeerSpec {
        user_id: uid.to_owned(),
        name: uid.to_owned(),
        url: url.to_owned(),
        call_cid: call_cid.to_owned(),
        ca_pem: ca_pem.clone(),
        publish_audio: true,
        speech: Vec::new(),
        speech_start_ms: 0,
        echo_gain: 0.0,
        aec_enabled: false,
        aec_delay_ms: 0,
        total_ms,
        mute_window_ms: None,
        netchange_ms: None,
        record_wav: None,
    };

    let scenarios = vec![
        Scenario {
            name: "transport_quic",
            transport: "quic",
            peer_a: PeerSpec {
                publish_audio: false,
                record_wav: Some(mk_wav("transport_quic")),
                ..base_peer("a-tr-quic", &quic_url)
            },
            peer_b: PeerSpec {
                speech: speech.clone(),
                mute_window_ms: Some((4_000, 5_500)),
                ..base_peer("b-tr-quic", &quic_url)
            },
        },
        Scenario {
            name: "transport_quic_handover",
            transport: "quic",
            peer_a: PeerSpec {
                publish_audio: false,
                netchange_ms: Some(12_500),
                record_wav: Some(mk_wav("transport_quic_handover")),
                ..base_peer("a-tr-quic-ho", &quic_url)
            },
            peer_b: PeerSpec {
                speech: speech.clone(),
                netchange_ms: Some(7_500),
                ..base_peer("b-tr-quic-ho", &quic_url)
            },
        },
        Scenario {
            name: "transport_tcp",
            transport: "tcp",
            peer_a: PeerSpec {
                publish_audio: false,
                record_wav: Some(mk_wav("transport_tcp")),
                ..base_peer("a-tr-tcp", &tcp_url)
            },
            peer_b: PeerSpec {
                speech: speech.clone(),
                ..base_peer("b-tr-tcp", &tcp_url)
            },
        },
        Scenario {
            name: "transport_wss",
            transport: "ws",
            peer_a: PeerSpec {
                publish_audio: false,
                record_wav: Some(mk_wav("transport_wss")),
                ..base_peer("a-tr-wss", &wss_url)
            },
            peer_b: PeerSpec {
                speech: speech.clone(),
                ..base_peer("b-tr-wss", &wss_url)
            },
        },
        Scenario {
            name: "feedback_aec_off_g70",
            transport: "quic",
            peer_a: PeerSpec {
                speech: speech.clone(),
                record_wav: Some(mk_wav("feedback_aec_off_g70")),
                ..base_peer("a-fb-off-g70", &quic_url)
            },
            peer_b: PeerSpec {
                echo_gain: 0.70,
                aec_enabled: false,
                ..base_peer("b-fb-off-g70", &quic_url)
            },
        },
        Scenario {
            name: "feedback_aec_on_g70",
            transport: "quic",
            peer_a: PeerSpec {
                speech: speech.clone(),
                record_wav: Some(mk_wav("feedback_aec_on_g70")),
                ..base_peer("a-fb-on-g70", &quic_url)
            },
            peer_b: PeerSpec {
                echo_gain: 0.70,
                aec_enabled: true,
                aec_delay_ms: 60,
                ..base_peer("b-fb-on-g70", &quic_url)
            },
        },
        Scenario {
            name: "feedback_aec_off_g88",
            transport: "quic",
            peer_a: PeerSpec {
                speech: speech.clone(),
                record_wav: Some(mk_wav("feedback_aec_off_g88")),
                ..base_peer("a-fb-off-g88", &quic_url)
            },
            peer_b: PeerSpec {
                echo_gain: 0.88,
                aec_enabled: false,
                ..base_peer("b-fb-off-g88", &quic_url)
            },
        },
        Scenario {
            name: "feedback_aec_on_g88",
            transport: "quic",
            peer_a: PeerSpec {
                speech: speech.clone(),
                record_wav: Some(mk_wav("feedback_aec_on_g88")),
                ..base_peer("a-fb-on-g88", &quic_url)
            },
            peer_b: PeerSpec {
                echo_gain: 0.88,
                aec_enabled: true,
                aec_delay_ms: 60,
                ..base_peer("b-fb-on-g88", &quic_url)
            },
        },
        Scenario {
            name: "howling_loop_aec_off",
            transport: "quic",
            peer_a: PeerSpec {
                speech: speech[..(48_000 * 3).min(speech.len())].to_vec(),
                echo_gain: 0.95,
                aec_enabled: false,
                record_wav: Some(mk_wav("howling_loop_aec_off")),
                ..base_peer("a-howl-off", &quic_url)
            },
            peer_b: PeerSpec {
                echo_gain: 1.05,
                aec_enabled: false,
                ..base_peer("b-howl-off", &quic_url)
            },
        },
        Scenario {
            name: "howling_loop_aec_on",
            transport: "quic",
            peer_a: PeerSpec {
                speech: speech[..(48_000 * 3).min(speech.len())].to_vec(),
                echo_gain: 0.95,
                aec_enabled: false,
                record_wav: Some(mk_wav("howling_loop_aec_on")),
                ..base_peer("a-howl-on", &quic_url)
            },
            peer_b: PeerSpec {
                echo_gain: 1.05,
                aec_enabled: true,
                aec_delay_ms: 60,
                ..base_peer("b-howl-on", &quic_url)
            },
        },
        Scenario {
            name: "double_talk_barge_in",
            transport: "quic",
            peer_a: PeerSpec {
                speech: speech.clone(),
                record_wav: Some(mk_wav("double_talk_barge_in")),
                ..base_peer("a-dt", &quic_url)
            },
            peer_b: PeerSpec {
                speech: barge_speech.clone(),
                speech_start_ms: 2_500,
                echo_gain: 0.65,
                aec_enabled: true,
                aec_delay_ms: 60,
                ..base_peer("b-dt", &quic_url)
            },
        },
        Scenario {
            name: "peer_b_clean_ref",
            transport: "quic",
            peer_a: PeerSpec {
                publish_audio: false,
                record_wav: Some(mk_wav("peer_b_clean_ref")),
                ..base_peer("a-clean", &quic_url)
            },
            peer_b: PeerSpec {
                speech: barge_speech,
                speech_start_ms: 2_500,
                echo_gain: 0.0,
                aec_enabled: false,
                ..base_peer("b-clean", &quic_url)
            },
        },
    ];

    let mut results = Vec::new();
    for sc in scenarios {
        if let Some(f) = filter {
            if !sc.name.contains(f) {
                continue;
            }
        }
        eprintln!("=== {} (target={}) ===", sc.name, sc.transport);
        let attach_barrier = SyncBarrier::new(2);
        let go_barrier = SyncBarrier::new(2);
        let done_barrier = SyncBarrier::new(2);
        let ab1 = Arc::clone(&attach_barrier);
        let gb1 = Arc::clone(&go_barrier);
        let db1 = Arc::clone(&done_barrier);
        let ab2 = Arc::clone(&attach_barrier);
        let gb2 = Arc::clone(&go_barrier);
        let db2 = Arc::clone(&done_barrier);
        let spec_a = sc.peer_a;
        let spec_b = sc.peer_b;
        let h_a = thread::spawn(move || run_peer(spec_a, ab1, gb1, db1));
        let h_b = thread::spawn(move || run_peer(spec_b, ab2, gb2, db2));
        let res_a = h_a.join().expect("peer_a panic")?;
        let res_b = h_b.join().expect("peer_b panic")?;
        eprintln!(
            "    done {} | A={} max_rx={:.3} short={} | B={} max_tx={:.3} drops={}",
            sc.name,
            res_a["final_transport"].as_str().unwrap_or(""),
            res_a["max_render_abs"].as_f64().unwrap_or(0.0),
            res_a["render_short_reads"].as_u64().unwrap_or(0),
            res_b["final_transport"].as_str().unwrap_or(""),
            res_b["max_capture_abs"].as_f64().unwrap_or(0.0),
            res_b["capture_drops"].as_u64().unwrap_or(0),
        );
        results.push(json!({
            "scenario": sc.name,
            "target_transport": sc.transport,
            "peer_a": res_a,
            "peer_b": res_b,
        }));
        fs::write(
            out_json,
            serde_json::to_string_pretty(&json!({
                "speech_source": speech_source,
                "barge_offset": barge_offset,
                "scenarios": results,
            }))?,
        )?;
        wait_sfu_empty(ctrl_addr, Duration::from_secs(5))?;
    }

    fs::write(
        out_json,
        serde_json::to_string_pretty(&json!({
            "speech_source": speech_source,
            "barge_offset": barge_offset,
            "scenarios": results,
        }))?,
    )?;
    eprintln!("Wrote summary to {out_json}");
    Ok(())
}
