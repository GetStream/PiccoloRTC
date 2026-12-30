use anyhow::{bail, Context, Result};
use piccolo::host::{Host, HostConfig, PlayoutDelay};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const SAMPLE_RATE: usize = 48_000;
const FRAME_SAMPLES: usize = 480; // 10 ms at 48 kHz

fn now_unix_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64() * 1000.0)
        .unwrap_or(0.0)
}

fn write_file_atomic(path: &str, data: impl AsRef<[u8]>) -> Result<()> {
    let tmp = format!("{path}.tmp");
    fs::write(&tmp, data).with_context(|| format!("write {tmp}"))?;
    fs::rename(&tmp, path).with_context(|| format!("rename {tmp} -> {path}"))?;
    Ok(())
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
    if audio_fmt != 1 || channels != 1 || bits != 16 {
        bail!("expected mono 16-bit PCM WAV, got fmt={audio_fmt} ch={channels} bits={bits}");
    }
    let mut out = Vec::with_capacity(pcm.len() / 2);
    for chunk in pcm.chunks_exact(2) {
        let s = i16::from_le_bytes([chunk[0], chunk[1]]);
        out.push(s as f32 / 32768.0);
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
    f.write_all(&1u16.to_le_bytes())?; // PCM
    f.write_all(&1u16.to_le_bytes())?; // mono
    f.write_all(&sample_rate.to_le_bytes())?;
    f.write_all(&(sample_rate * 2).to_le_bytes())?; // byte rate
    f.write_all(&2u16.to_le_bytes())?; // block align
    f.write_all(&16u16.to_le_bytes())?; // bits per sample
    f.write_all(b"data")?;
    f.write_all(&data_bytes.to_le_bytes())?;
    let mut buf = Vec::with_capacity(samples.len() * 2);
    for &s in samples {
        let clamped = s.clamp(-1.0, 1.0);
        let v = (clamped * 32767.0).round() as i16;
        buf.extend_from_slice(&v.to_le_bytes());
    }
    f.write_all(&buf)?;
    Ok(())
}

fn wait_for_file(path: &str, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    let p = Path::new(path);
    while Instant::now() < deadline {
        if p.exists() {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(5));
    }
    bail!("timed out waiting for go file: {path}");
}

fn main() -> Result<()> {
    let args = parse_args()?;
    let role = req(&args, "role")?;
    let url = req(&args, "url")?;
    let call_cid = req(&args, "call-cid")?;
    let ca_pem_path = req(&args, "ca-pem")?;
    let meta_out = req(&args, "meta-out")?;
    let ready_file = req(&args, "ready-file")?;
    let go_file = req(&args, "go-file")?;
    let user_id = args
        .get("user-id")
        .cloned()
        .unwrap_or_else(|| format!("piccolo-{role}"));
    let netchange_file = args.get("netchange-file").map(String::as_str);

    let ca_pem = fs::read(ca_pem_path).with_context(|| format!("read ca {ca_pem_path}"))?;
    let auth_json = json!({
        "user_id": user_id,
        "name": format!("Piccolo {role}"),
    })
    .to_string();

    let playout_delay = match args.get("playout-ms") {
        Some(v) => {
            let (min, max) = v.split_once(':').context("--playout-ms wants MIN:MAX")?;
            PlayoutDelay {
                min_ms: min.parse()?,
                max_ms: max.parse()?,
            }
        }
        None => PlayoutDelay::DEFAULT,
    };
    let cfg = HostConfig {
        url: url.to_owned(),
        call_cid: call_cid.to_owned(),
        initial_token: Some(auth_json.clone()),
        ca_pem,
        include_metadata: true,
        publish_audio: role == "sender",
        bitrate: 32_000,
        red: true,
        rtx: true,
        playout_delay,
        ..Default::default()
    };

    let host = Host::new(cfg).context("Host::new failed")?;
    let join_start = Instant::now();
    host.join();

    // Wait up to 15s for Attached event.
    let mut attached_info: Option<Value> = None;
    let mut events_count = 0u64;
    let mut errors: Vec<String> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && attached_info.is_none() {
        let Some(raw) = host.poll_event(Duration::from_millis(50)) else {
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
            Some("attached") => {
                attached_info = Some(ev);
            }
            Some("error") => {
                errors.push(raw);
            }
            Some("closed") => {
                bail!("closed before attach: {raw}");
            }
            _ => {}
        }
    }
    let att = attached_info.context("timed out waiting for Piccolo attached event")?;
    let join_ms = join_start.elapsed().as_secs_f64() * 1000.0;
    let session_id = att
        .get("session_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let transport = att
        .get("transport")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let media_capable = att
        .get("media_capable")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    // Signal readiness and wait for orchestrator sync barrier.
    if role == "sender" {
        host.set_muted(false);
    }
    // Keep draining events briefly while signaling ready.
    let mut active_tracking = false;
    let mut run_t0: Option<Instant> = None;
    let mut in_outage = false;
    let mut disconnect_count = 0u64;
    let mut reconnect_count = 0u64;
    let mut handover_count = 0u64;
    let mut final_transport = transport.clone();
    let mut state_transitions: Vec<Value> = Vec::new();
    let drain_events = |host: &Host,
                        count: &mut u64,
                        errs: &mut Vec<String>,
                        auth: &str,
                        active: bool,
                        t0: Option<Instant>,
                        in_outage: &mut bool,
                        disc: &mut u64,
                        reconn: &mut u64,
                        ho: &mut u64,
                        fin_tr: &mut String,
                        trans: &mut Vec<Value>| {
        while let Some(raw) = host.poll_event(Duration::from_millis(0)) {
            *count += 1;
            if let Ok(ev) = serde_json::from_str::<Value>(&raw) {
                let t_ms = t0
                    .map(|s| (s.elapsed().as_secs_f64() * 1000.0).round())
                    .unwrap_or(0.0);
                match ev.get("type").and_then(Value::as_str) {
                    Some("token_required") => {
                        if let Some(req_id) = ev.get("request_id").and_then(Value::as_u64) {
                            host.supply_token(req_id, auth.to_owned());
                        }
                    }
                    Some("error") => errs.push(raw),
                    Some("state_changed") if active => {
                        let from = ev.get("from").and_then(Value::as_str).unwrap_or("");
                        let to = ev.get("to").and_then(Value::as_str).unwrap_or("");
                        if to == "reconnecting" || to == "closed" {
                            if !*in_outage {
                                *in_outage = true;
                                *disc += 1;
                            }
                        } else if to == "handover" {
                            *ho += 1;
                        }
                        trans.push(json!({ "t_ms": t_ms, "from": from, "to": to }));
                    }
                    Some("attached") if active => {
                        if *in_outage {
                            *in_outage = false;
                            *reconn += 1;
                        }
                        if let Some(tr) = ev.get("transport").and_then(Value::as_str) {
                            if !tr.is_empty() {
                                *fin_tr = tr.to_owned();
                            }
                        }
                        trans.push(json!({
                            "t_ms": t_ms,
                            "event": "attached",
                            "transport": fin_tr.as_str(),
                            "generation": ev.get("generation"),
                        }));
                    }
                    _ => {}
                }
            }
        }
    };

    // Preload sender WAV before ready barrier so disk I/O never delays GO.
    let preloaded_sender = if role == "sender" {
        let input_wav = req(&args, "input-wav")?;
        let (sr, samples) = read_wav_mono_f32(input_wav)?;
        if sr as usize != SAMPLE_RATE {
            bail!("expected {SAMPLE_RATE} Hz input WAV, got {sr}");
        }
        Some(samples)
    } else {
        None
    };

    // Prime 250 ms of silence so transport & session updates settle before ready.
    let silence = [0.0f32; FRAME_SAMPLES];
    let mut discard = [0.0f32; FRAME_SAMPLES];
    for _ in 0..25 {
        if role == "sender" {
            host.push_capture(&silence);
        } else {
            host.pull_render(&mut discard);
        }
        drain_events(
            &host,
            &mut events_count,
            &mut errors,
            &auth_json,
            active_tracking,
            run_t0,
            &mut in_outage,
            &mut disconnect_count,
            &mut reconnect_count,
            &mut handover_count,
            &mut final_transport,
            &mut state_transitions,
        );
        thread::sleep(Duration::from_millis(10));
    }

    // Write exact session_id so orchestrator always binds qst1_before/after deterministically.
    write_file_atomic(ready_file, format!("{session_id}\n"))?;
    // Keep pushing/pulling 10 ms silence continuously until GO so both stacks start hot.
    let go_deadline = Instant::now() + Duration::from_secs(30);
    let go_path = Path::new(go_file);
    while !go_path.exists() {
        if Instant::now() >= go_deadline {
            bail!("timed out waiting for go file: {go_file}");
        }
        if role == "sender" {
            host.push_capture(&silence);
        } else {
            host.pull_render(&mut discard);
        }
        drain_events(
            &host,
            &mut events_count,
            &mut errors,
            &auth_json,
            active_tracking,
            run_t0,
            &mut in_outage,
            &mut disconnect_count,
            &mut reconnect_count,
            &mut handover_count,
            &mut final_transport,
            &mut state_transitions,
        );
        thread::sleep(Duration::from_millis(10));
    }
    active_tracking = true;
    let mut netchange_done = false;
    let mut netchange_triggered_unix_ms: Option<f64> = None;

    let meta = match role {
        "sender" => {
            let samples = preloaded_sender.expect("preloaded sender WAV");
            let send_start_unix_ms = now_unix_ms();
            let t0 = Instant::now();
            run_t0 = Some(t0);
            let mut offset = 0usize;
            let mut tick = 0u64;
            let tail_frames = 150usize; // 1.5 s trailing silence
            let total_frames = samples.len().div_ceil(FRAME_SAMPLES) + tail_frames;
            let mut frame = [0.0f32; FRAME_SAMPLES];
            while tick < total_frames as u64 {
                if !netchange_done {
                    if let Some(nc) = netchange_file {
                        if Path::new(nc).exists() {
                            netchange_done = true;
                            netchange_triggered_unix_ms = Some(now_unix_ms());
                            host.network_changed();
                        }
                    }
                }
                let target = t0 + Duration::from_millis(tick * 10);
                let now = Instant::now();
                if target > now {
                    thread::sleep(target - now);
                }
                frame.fill(0.0);
                if offset < samples.len() {
                    let take = (samples.len() - offset).min(FRAME_SAMPLES);
                    frame[..take].copy_from_slice(&samples[offset..offset + take]);
                    offset += take;
                }
                host.push_capture(&frame);
                drain_events(
                    &host,
                    &mut events_count,
                    &mut errors,
                    &auth_json,
                    active_tracking,
                    run_t0,
                    &mut in_outage,
                    &mut disconnect_count,
                    &mut reconnect_count,
                    &mut handover_count,
                    &mut final_transport,
                    &mut state_transitions,
                );
                tick += 1;
            }
            json!({
                "role": "sender",
                "stack": "piccolo",
                "session_id": session_id,
                "transport": final_transport,
                "initial_transport": transport,
                "media_capable": media_capable,
                "join_ms": join_ms,
                "send_start_unix_ms": send_start_unix_ms,
                "samples_sent": samples.len(),
                "capture_drops": host.capture_dropped_samples(),
                "events_count": events_count,
                "errors": errors,
                "disconnect_count": disconnect_count,
                "reconnect_count": reconnect_count,
                "handover_count": handover_count,
                "state_transitions": state_transitions,
                "netchange_triggered_unix_ms": netchange_triggered_unix_ms,
                "local_ssrc": host.local_ssrc(),
                "local_rtx_ssrc": host.local_rtx_ssrc(),
                "codec": "opus/48000/1 bitrate=32000 dtx=1 adaptive_red=0..3 rtx=1",
            })
        }
        "receiver" => {
            let output_wav = req(&args, "output-wav")?;
            let duration_ms: u64 = req(&args, "duration-ms")?
                .parse()
                .context("invalid --duration-ms")?;
            let total_ticks = duration_ms.div_ceil(10);
            let mut recorded = Vec::with_capacity((total_ticks as usize) * FRAME_SAMPLES);
            let mut buf = [0.0f32; FRAME_SAMPLES];
            let mut render_short_reads = 0u64;
            let mut render_short_samples = 0u64;
            let recv_start_unix_ms = now_unix_ms();
            let t0 = Instant::now();
            run_t0 = Some(t0);
            for tick in 0..total_ticks {
                if !netchange_done {
                    if let Some(nc) = netchange_file {
                        if Path::new(nc).exists() {
                            netchange_done = true;
                            netchange_triggered_unix_ms = Some(now_unix_ms());
                            host.network_changed();
                        }
                    }
                }
                let target = t0 + Duration::from_millis(tick * 10);
                let now = Instant::now();
                if target > now {
                    thread::sleep(target - now);
                }
                let rendered = host.pull_render(&mut buf);
                if rendered < FRAME_SAMPLES {
                    render_short_reads += 1;
                    render_short_samples += (FRAME_SAMPLES - rendered) as u64;
                }
                recorded.extend_from_slice(&buf);
                drain_events(
                    &host,
                    &mut events_count,
                    &mut errors,
                    &auth_json,
                    active_tracking,
                    run_t0,
                    &mut in_outage,
                    &mut disconnect_count,
                    &mut reconnect_count,
                    &mut handover_count,
                    &mut final_transport,
                    &mut state_transitions,
                );
            }
            write_wav_mono_i16(output_wav, SAMPLE_RATE as u32, &recorded)?;
            json!({
                "role": "receiver",
                "stack": "piccolo",
                "session_id": session_id,
                "transport": final_transport,
                "initial_transport": transport,
                "media_capable": media_capable,
                "join_ms": join_ms,
                "recv_start_unix_ms": recv_start_unix_ms,
                "samples_written": recorded.len(),
                "render_short_reads": render_short_reads,
                "render_short_samples": render_short_samples,
                "events_count": events_count,
                "errors": errors,
                "disconnect_count": disconnect_count,
                "reconnect_count": reconnect_count,
                "handover_count": handover_count,
                "state_transitions": state_transitions,
                "netchange_triggered_unix_ms": netchange_triggered_unix_ms,
            })
        }
        other => bail!("unknown --role {other}"),
    };

    host.leave();
    // Allow FINAL QST1 report to flush before closing host.
    thread::sleep(Duration::from_millis(150));
    host.close();

    write_file_atomic(meta_out, serde_json::to_string_pretty(&meta)?)?;
    Ok(())
}
