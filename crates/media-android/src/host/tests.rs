//! Unit and integration tests for `Host` and `AudioPipeline`.
use super::*;
use crate::codec::Codec;
use media_base::jitter::Packet;
use media_rtp::rtcp::{
    for_each_nack, ntp_from_monotonic_ms, write_nack_compound, write_sender_report,
};
use media_rtp::rtx::{pack_red_multi_into, pack_rtx_into, unpack_red, unwrap_rtx, NACK_MAX_BATCH};
use media_rtp::source::SourceStats;
use media_signal::proto::{
    AttachMode, Attached, CallState, Close, GoAwayReason, InboundTrack, Migrate, Participant,
    ParticipantCount, SfuEvent, SfuRequest, TrackList,
};
use media_signal::transport::{ReliableLink, ReliableReader, ReliableWriter};
use serde_json::{json, Value};
struct MockReader {
    rx: mpsc::UnboundedReceiver<Result<Vec<u8>, SignalError>>,
}

impl ReliableReader for MockReader {
    fn read_frame<'a>(
        &'a mut self,
        dst: &'a mut Vec<u8>,
    ) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            match self.rx.recv().await {
                Some(Ok(bytes)) => {
                    dst.clear();
                    dst.extend_from_slice(&bytes);
                    Ok(())
                }
                Some(Err(e)) => Err(e),
                None => Err(SignalError::Eof),
            }
        })
    }
}

struct MockWriter {
    tx: mpsc::UnboundedSender<SfuRequest>,
}

impl ReliableWriter for MockWriter {
    fn write_frame<'a>(&'a mut self, frame: &'a [u8]) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            let req = SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty req"))?;
            self.tx.send(req).map_err(|_| SignalError::Eof)
        })
    }

    fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

struct MockServer {
    req_rx: mpsc::UnboundedReceiver<SfuRequest>,
    ev_tx: mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>,
}

impl MockServer {
    fn send(&self, ev: &SfuEvent) {
        let mut buf = Vec::new();
        ev.encode_frame_into(&mut buf).unwrap();
        let _ = self.ev_tx.send(Ok(buf));
    }
}

struct MockConnector {
    links: Mutex<VecDeque<(String, ReliableLink)>>,
    seen: Mutex<Vec<String>>,
}

impl MockConnector {
    fn new() -> Self {
        Self {
            links: Mutex::new(VecDeque::new()),
            seen: Mutex::new(Vec::new()),
        }
    }

    fn push(&self, expected_url: &str) -> MockServer {
        let (ev_tx, ev_rx) = mpsc::unbounded_channel();
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let link = ReliableLink {
            transport: "mock",
            reader: Box::new(MockReader { rx: ev_rx }),
            writer: Box::new(MockWriter { tx: req_tx }),
        };
        self.links
            .lock()
            .unwrap()
            .push_back((expected_url.to_string(), link));
        MockServer { req_rx, ev_tx }
    }

    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

impl Connector for MockConnector {
    fn connect<'a>(
        &'a self,
        target: &'a str,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<media_signal::QuicMediaConn>>), SignalError>>
    {
        Box::pin(async move {
            self.seen.lock().unwrap().push(target.to_string());
            match self.links.lock().unwrap().pop_front() {
                Some((expected, link)) => {
                    assert_eq!(target, expected);
                    Ok((link, None))
                }
                None => Err(SignalError::Unavailable("no mock link".into())),
            }
        })
    }
}

fn wait_event<F>(host: &Host, timeout: Duration, mut pred: F) -> Value
where
    F: FnMut(&Value) -> bool,
{
    let end = Instant::now() + timeout;
    let mut seen = Vec::new();
    while Instant::now() < end {
        if let Some(raw) = host.poll_event(Duration::from_millis(25)) {
            let v: Value = serde_json::from_str(&raw).unwrap();
            if pred(&v) {
                return v;
            }
            seen.push(raw);
        }
    }
    panic!("timed out waiting for event; seen: {seen:?}");
}

fn wait_req(rx: &mut mpsc::UnboundedReceiver<SfuRequest>) -> SfuRequest {
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        match rx.try_recv() {
            Ok(r) => return r,
            Err(mpsc::error::TryRecvError::Empty) => {
                assert!(Instant::now() < end, "timed out waiting for SfuRequest");
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(mpsc::error::TryRecvError::Disconnected) => panic!("mock server disconnected"),
        }
    }
}

fn test_cfg(url: &str, initial_token: Option<&str>) -> HostConfig {
    HostConfig {
        url: url.into(),
        call_cid: "default:android-test".into(),
        unified_session_id: "us-1".into(),
        initial_token: initial_token.map(String::from),
        ca_pem: Vec::new(),
        include_metadata: false,
        e2ee: false,
        publish_audio: true,
        bitrate: 24_000,
        red: true,
        rtx: true,
        dtx: true,
        playout_delay: PlayoutDelay::DEFAULT,
        max_retries: 0,
        allow_cross_host_migrate: false,
    }
}

fn attach_ok(
    srv: &MockServer,
    epoch: u32,
    session_id: &str,
    resume_tok: &[u8],
    e2ee_enabled: bool,
    inbound_tracks: Option<InboundTracks>,
) {
    srv.send(&SfuEvent::Attached(Attached {
        session_id: session_id.into(),
        resume_token: resume_tok.to_vec(),
        resume_ttl_seconds: 60,
        self_participant_id: 1,
        epoch,
        started_at_unix: 100,
        e2ee_enabled,
        session_update: Some(SessionUpdate {
            resume_token: resume_tok.to_vec(),
            resume_ttl_seconds: 60,
            inbound_tracks,
            ..Default::default()
        }),
    }));
}

fn snapshot_with_peer(
    srv: &MockServer,
    epoch: u32,
    version: u32,
    pid: u32,
    sid: &str,
    track_id: u32,
) {
    srv.send(&SfuEvent::CallState(CallState {
        epoch,
        version,
        is_snapshot: true,
        participant_count: Some(ParticipantCount {
            total: 2,
            anonymous: 0,
        }),
        participants: vec![Participant {
            participant_id: pid,
            user_id: "peer-user-1".into(),
            session_id: sid.into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));
}

fn snapshot_empty(srv: &MockServer, epoch: u32, version: u32) {
    srv.send(&SfuEvent::CallState(CallState {
        epoch,
        version,
        is_snapshot: true,
        participant_count: Some(ParticipantCount {
            total: 1,
            anonymous: 0,
        }),
        participants: vec![],
        ..Default::default()
    }));
}

// Minimal QST1 wire decoder matching crates/media-protocol/src/framing.rs for tests.
fn test_put_varint(v: u64, out: &mut Vec<u8>) {
    if v <= 63 {
        out.push(v as u8);
    } else if v <= 16_383 {
        out.extend_from_slice(&((v as u16) | 0x4000).to_be_bytes());
    } else if v <= 1_073_741_823 {
        out.extend_from_slice(&((v as u32) | 0x8000_0000).to_be_bytes());
    } else {
        out.extend_from_slice(&(v | 0xc000_0000_0000_0000).to_be_bytes());
    }
}

fn test_get_varint(b: &[u8]) -> Result<(u64, usize), &'static str> {
    let first = *b.first().ok_or("eof")?;
    let len = 1usize << (first >> 6);
    if b.len() < len {
        return Err("short");
    }
    let mut v = (first & 0x3f) as u64;
    for &byte in &b[1..len] {
        v = (v << 8) | byte as u64;
    }
    Ok((v, len))
}

fn test_qst1_roundtrip(
    seq: u64,
    tracks: &[TrackRxStats],
    health: AudioHealthStats,
) -> Result<Vec<TrackRxStats>, &'static str> {
    if tracks.len() > MAX_STATS_TRACKS {
        return Err("too many tracks");
    }
    let has_ext = health.max_glitch_ms > 0 || health.uplink_drops > 0;
    let mut buf = Vec::new();
    buf.push((1u8 << 4) | if has_ext { 0x02 } else { 0x00 });
    test_put_varint(seq, &mut buf);
    buf.push(tracks.len() as u8);
    for t in tracks {
        if t.concealed_ms > t.played_ms {
            return Err("concealed_ms > played_ms");
        }
        for v in [
            t.track_id as u64,
            t.source_epoch as u64,
            t.played_ms as u64,
            t.concealed_ms as u64,
            t.underruns as u64,
            t.buffer_ms as u64,
            t.packets_lost as u64,
            t.packets_recovered as u64,
        ] {
            test_put_varint(v, &mut buf);
        }
    }
    if has_ext {
        let ext_len =
            varint_len(health.max_glitch_ms as u64) + varint_len(health.uplink_drops as u64);
        test_put_varint(1, &mut buf);
        test_put_varint(ext_len as u64, &mut buf);
        test_put_varint(health.max_glitch_ms as u64, &mut buf);
        test_put_varint(health.uplink_drops as u64, &mut buf);
    }
    if buf.len() > MAX_STATS_FRAME {
        return Err("frame too long");
    }
    // Decode & enforce unique track_id (receiver_id).
    let (dec_seq, n) = test_get_varint(&buf[1..])?;
    assert_eq!(dec_seq, seq);
    let mut rem = &buf[1 + n..];
    let count = *rem.first().ok_or("eof")? as usize;
    if count > MAX_STATS_TRACKS {
        return Err("too many tracks");
    }
    rem = &rem[1..];
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let mut vals = [0u32; 8];
        for slot in &mut vals {
            let (v, k) = test_get_varint(rem)?;
            *slot = u32::try_from(v).map_err(|_| "overflow")?;
            rem = &rem[k..];
        }
        if out.iter().any(|p: &TrackRxStats| p.track_id == vals[0]) {
            return Err("duplicate receiver_id");
        }
        out.push(TrackRxStats {
            track_id: vals[0],
            source_epoch: vals[1],
            played_ms: vals[2],
            concealed_ms: vals[3],
            underruns: vals[4],
            buffer_ms: vals[5],
            packets_lost: vals[6],
            packets_recovered: vals[7],
        });
    }
    Ok(out)
}

fn make_opus_packet(enc: &mut OpusCodec) -> Vec<u8> {
    let pcm: Vec<f32> = (0..FRAME_SAMPLES)
        .map(|s| 0.25 * (2.0 * std::f32::consts::PI * 440.0 * s as f32 / SAMPLE_RATE as f32).sin())
        .collect();
    let mut buf = vec![0u8; 1276];
    let n = enc.encode(&pcm, &mut buf).unwrap();
    buf.truncate(n);
    buf
}

struct StaticToken(&'static str);

impl TokenProvider for StaticToken {
    fn token(&self) -> BoxFuture<'_, Result<Vec<u8>, SignalError>> {
        let tok = self.0.as_bytes().to_vec();
        Box::pin(async move { Ok(tok) })
    }
}

fn test_sig_client(url: &str, call_cid: &str, conn: Arc<MockConnector>) -> SigClient {
    let mut cfg = SigClientConfig::new(url, call_cid, conn);
    cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
    cfg.migrate_policy = Some(Arc::new(|_| true));
    SigClient::new(cfg)
}

async fn attach_inbound_and_state_async(
    client: &SigClient,
    conn: &MockConnector,
    url: &str,
    epoch: u32,
    participants: Vec<Participant>,
    inbound: Vec<InboundTrack>,
) -> MockServer {
    let mut srv = conn.push(url);
    let c = client.clone();
    let j = tokio::spawn(async move { c.join().await });
    let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
        .await
        .expect("timed out waiting for Attach")
        .expect("mock server disconnected");
    attach_ok(
        &srv,
        epoch,
        "self-s",
        b"res",
        false,
        Some(InboundTracks {
            is_snapshot: true,
            tracks: inbound,
            removed_receiver_ids: vec![],
        }),
    );
    j.await.unwrap().unwrap();
    let expected_ver = if participants.is_empty() { 0 } else { 1 };
    if !participants.is_empty() {
        srv.send(&SfuEvent::CallState(CallState {
            epoch,
            version: 1,
            is_snapshot: true,
            participant_count: Some(ParticipantCount {
                total: participants.len() as u32 + 1,
                anonymous: 0,
            }),
            participants,
            ..Default::default()
        }));
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while client.snapshot().version < expected_ver {
        assert!(Instant::now() < deadline, "timed out waiting for snapshot");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    srv
}

#[test]
fn rtp_encode_decode_roundtrip_and_padding_ext() {
    let payload = [1u8, 2, 3, 4, 5];
    let pkt = encode_rtp(OPUS_PT, true, 0x1234, 0xdead_beef, 0x0a0b_0c0d, &payload);
    let (pt, seq, ts, ssrc, dec) = decode_rtp(&pkt).unwrap();
    assert_eq!(pt, OPUS_PT);
    assert_eq!(seq, 0x1234);
    assert_eq!(ts, 0xdead_beef);
    assert_eq!(ssrc, 0x0a0b_0c0d);
    assert_eq!(dec, payload);

    let mut ext_pkt = vec![
        0xb1, OPUS_PT, 0, 7, 0, 0, 3, 0xc0, 0, 0, 0, 42, 0, 0, 0, 99, 0xbe, 0xde, 0, 1, 0x11, 0x01,
        0x02, 0x00, 0xaa, 0xbb, 0x00, 0x02,
    ];
    let (_, seq, ts, ssrc, dec) = decode_rtp(&ext_pkt).unwrap();
    assert_eq!((seq, ts, ssrc, dec), (7, 960, 42, &[0xaa, 0xbb][..]));
    // Malformed RFC 8285 one-byte extension element must be rejected.
    ext_pkt[20] = 0x1f;
    assert!(decode_rtp(&ext_pkt).is_none());
    ext_pkt.truncate(8);
    assert!(decode_rtp(&ext_pkt).is_none());
}

#[test]
fn rejects_invalid_config_e2ee_and_bad_ca() {
    let mut c = test_cfg("", None);
    assert!(Host::new(c.clone()).is_err());
    // Unsupported scheme rejected by parse_connector_target.
    c.url = "https://127.0.0.1:4433".into();
    assert!(Host::new(c.clone()).is_err());
    // e2ee: true rejected in both Host::new and new_with_connector.
    c.url = "wss://127.0.0.1:4433".into();
    c.e2ee = true;
    assert!(Host::new(c.clone()).is_err());
    assert!(Host::new_with_connector(c.clone(), Arc::new(MockConnector::new())).is_err());
    c.e2ee = false;
    c.call_cid = "".into();
    assert!(Host::new(c.clone()).is_err());
    c.call_cid = "default:call".into();
    c.ca_pem = b"not-a-valid-pem".to_vec();
    assert!(Host::new(c.clone()).is_err());
    c.ca_pem = crate::codec::test_ca_pem();
    let host = Host::new(c).unwrap();
    host.close();
}

#[test]
fn android_ca_dir_loads_valid_pems_and_fails_closed_when_empty() {
    let tmp = std::env::temp_dir().join(format!("qa-ca-dir-test-{}", random_u64()));
    std::fs::create_dir_all(&tmp).unwrap();
    let mut empty_out = Vec::new();
    assert_eq!(load_pem_from_dir(&tmp, &mut empty_out), 0);
    assert!(empty_out.is_empty());

    std::fs::write(tmp.join("garbage.0"), b"not a pem").unwrap();
    std::fs::write(tmp.join("10531352.0"), crate::codec::test_ca_pem()).unwrap();
    let mut out = Vec::new();
    assert_eq!(load_pem_from_dir(&tmp, &mut out), 1);
    assert!(roots_from_pem(&out).is_ok());
    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn e2ee_enabled_in_attached_emits_error_and_closes() {
    let conn = Arc::new(MockConnector::new());
    let mut srv = conn.push("wss://sfu.example:4433");
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    host.join();
    let _ = wait_req(&mut srv.req_rx);
    attach_ok(&srv, 1, "self-e2ee", b"tok", true, None);
    let mut saw_attached = false;
    let mut saw_err = false;
    let mut saw_closed = false;
    let end = Instant::now() + Duration::from_secs(2);
    while Instant::now() < end && !(saw_err && saw_closed) {
        if let Some(raw) = host.poll_event(Duration::from_millis(25)) {
            let v: Value = serde_json::from_str(&raw).unwrap();
            match v["type"].as_str() {
                Some("attached") => saw_attached = true,
                Some("error") if v["code"] == "e2ee_unsupported" => saw_err = true,
                Some("closed") => saw_closed = true,
                _ => {}
            }
        }
    }
    assert!(!saw_attached, "e2ee_enabled attach must not emit attached");
    assert!(saw_err, "expected e2ee_unsupported error");
    assert!(saw_closed, "expected closed event");
    assert!(!host.media_capable());
    host.close();
}

#[test]
fn terminal_close_exits_worker_cleanly_without_spin() {
    let conn = Arc::new(MockConnector::new());
    let mut srv = conn.push("wss://sfu.example:4433");
    let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("bad-jwt")), conn)
        .unwrap();
    host.join();
    let _ = wait_req(&mut srv.req_rx);
    srv.send(&SfuEvent::Close(Close {
        code: CloseCode::Unauthorized,
    }));
    let closed = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "closed");
    assert_eq!(closed["code"], "unauthorized");

    // Host worker should terminate on its own without calling leave()/close().
    let start = Instant::now();
    while !*host.done.done.lock().unwrap() {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "worker thread did not exit cleanly after terminal close"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(host.poll_event(Duration::from_millis(50)).is_none());
    host.close();
}

#[test]
fn true_1rtt_migration_with_populated_inbound_and_zero_followup_subscribe() {
    let conn = Arc::new(MockConnector::new());
    let mut srv1 = conn.push("wss://sfu1.example:4433");
    let mut srv2 = conn.push("wss://sfu2.example:4433");

    let mut cfg = test_cfg("wss://sfu1.example:4433", Some("jwt-initial"));
    cfg.allow_cross_host_migrate = true;
    let host = Host::new_with_connector(cfg, conn.clone()).unwrap();

    host.subscribe_json(r#"[{"session_id":"peer-sess-1","track_type":"video","rid":"q"}]"#)
        .unwrap();
    host.join();

    let SfuRequest::Attach(att1) = wait_req(&mut srv1.req_rx) else {
        panic!("expected Attach");
    };
    assert_eq!(att1.generation, 1);
    assert_eq!(
        att1.subscribe.as_ref().unwrap().subscriptions[0].session_id,
        "peer-sess-1"
    );
    assert!(matches!(att1.mode, Some(AttachMode::Join(_))));
    let active = att1.active_tracks.as_deref().unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].layers[0].ssrc, host.local_ssrc());

    attach_ok(
        &srv1,
        1,
        "self-sess-1",
        b"secret-resume-1",
        false,
        Some(InboundTracks {
            is_snapshot: true,
            tracks: vec![InboundTrack {
                receiver_id: 9,
                participant_id: 42,
                track_id: 7,
                paused: false,
                ssrc: 0x1122_3344,
                rtx_ssrc: 0x5566_7788,
            }],
            removed_receiver_ids: vec![],
        }),
    );
    let att_ev = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");
    assert_eq!(att_ev["url"], "wss://sfu1.example:4433");
    assert_eq!(att_ev["transport"], "mock");
    assert_eq!(att_ev["media_capable"], false);
    assert!(!att_ev.to_string().contains("secret-resume-1"));

    snapshot_with_peer(&srv1, 1, 1, 42, "peer-sess-1", 7);
    wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "state_delta"
    });

    let route: Value =
        serde_json::from_str(&host.resolve_ssrc_media_json(0x1122_3344, OPUS_PT)).unwrap();
    assert_eq!(route["participant_id"], 42);
    assert_eq!(route["track_id"], 7);
    assert_eq!(route["receiver_id"], 9);

    // Cross-SFU migrate with changed participant/track/receiver/SSRC IDs.
    srv1.send(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu2.example:4433".into(),
        resume_token: b"mig-resume-2".to_vec(),
        deadline_ms: 2_000,
        reason: GoAwayReason::ShuttingDown,
    }));
    let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
        panic!("expected Attach on sfu2");
    };
    assert_eq!(att2.generation, 2);
    assert!(matches!(att2.mode, Some(AttachMode::Resume(_))));
    assert_eq!(
        att2.subscribe.as_ref().unwrap().subscriptions[0].session_id,
        "peer-sess-1"
    );

    // Target SFU returns populated InboundTracks directly in Attached with NEW IDs.
    attach_ok(
        &srv2,
        2,
        "self-sess-1",
        b"resume-after-mig",
        false,
        Some(InboundTracks {
            is_snapshot: true,
            tracks: vec![InboundTrack {
                receiver_id: 99,
                participant_id: 77,
                track_id: 14,
                paused: false,
                ssrc: 0x9988_7766,
                rtx_ssrc: 0,
            }],
            removed_receiver_ids: vec![],
        }),
    );
    wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "attached" && v["generation"] == 2
    });
    snapshot_with_peer(&srv2, 2, 1, 77, "peer-sess-1", 14);
    wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "state_delta" && v["epoch"] == 2
    });

    // Verify ZERO follow-up Subscribe was sent after 1-RTT reconciliation!
    std::thread::sleep(Duration::from_millis(80));
    while let Ok(req) = srv2.req_rx.try_recv() {
        assert!(
            !matches!(req, SfuRequest::Subscribe(_)),
            "unexpected redundant follow-up Subscribe after 1-RTT Attach.subscribe: {req:?}"
        );
    }

    let r2: Value =
        serde_json::from_str(&host.resolve_ssrc_media_json(0x9988_7766, OPUS_PT)).unwrap();
    assert_eq!(r2["participant_id"], 77);
    assert_eq!(r2["track_id"], 14);
    assert_eq!(r2["receiver_id"], 99);
    assert_eq!(
        conn.seen(),
        vec!["wss://sfu1.example:4433", "wss://sfu2.example:4433"]
    );

    host.leave();
    host.leave();
    host.close();
}

#[test]
fn late_arriving_publisher_survives_empty_snapshot_and_migrates_in_1rtt() {
    let conn = Arc::new(MockConnector::new());
    let mut srv1 = conn.push("wss://sfu1.example:4433");
    let mut srv2 = conn.push("wss://sfu2.example:4433");

    let mut cfg = test_cfg("wss://sfu1.example:4433", Some("jwt"));
    cfg.allow_cross_host_migrate = true;
    let host = Host::new_with_connector(cfg, conn).unwrap();
    host.subscribe_json(r#"[{"session_id":"late-peer","track_type":"video"}]"#)
        .unwrap();
    host.join();
    let _ = wait_req(&mut srv1.req_rx);
    attach_ok(&srv1, 1, "self-1", b"r1", false, None);
    wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

    // Snapshot arrives WITHOUT late-peer.
    snapshot_empty(&srv1, 1, 1);
    wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "state_delta" && v["is_snapshot"] == true
    });

    // Delta introduces late-peer.
    srv1.send(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 2,
        is_snapshot: false,
        participants: vec![Participant {
            participant_id: 55,
            user_id: "late".into(),
            session_id: "late-peer".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 3,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));
    wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "state_delta" && v["version"] == 2
    });

    // Migrate -> Attach.subscribe must still carry late-peer!
    srv1.send(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu2.example:4433".into(),
        resume_token: b"r2".to_vec(),
        deadline_ms: 2_000,
        reason: GoAwayReason::ShuttingDown,
    }));
    let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
        panic!("expected Attach 2");
    };
    let subs = &att2.subscribe.as_ref().unwrap().subscriptions;
    assert_eq!(subs.len(), 1, "late-arriving publisher intent must survive");
    assert_eq!(subs[0].session_id, "late-peer");
    host.close();
}

#[test]
fn failed_publish_does_not_suppress_default_audio_publication() {
    let conn = Arc::new(MockConnector::new());
    let mut srv = conn.push("wss://sfu.example:4433");
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    assert!(host.publish_json(r#"[{"track_id":0}]"#).is_err());
    host.join();
    let SfuRequest::Attach(att) = wait_req(&mut srv.req_rx) else {
        panic!("expected Attach");
    };
    let active = att.active_tracks.as_deref().unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].layers[0].ssrc, host.local_ssrc());
    host.close();
}

#[test]
fn request_id_token_broker_ignores_stale_req_id_and_cancels_waiters() {
    let conn = Arc::new(MockConnector::new());
    let mut srv1 = conn.push("wss://sfu.example:4433");
    let mut srv2 = conn.push("wss://sfu.example:4433");

    let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", None), conn).unwrap();
    host.join();

    let tr1 = wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "token_required"
    });
    let req1 = tr1["request_id"].as_u64().unwrap();
    assert!(req1 >= 1);
    // Stale/wrong request_id must be ignored without satisfying req1.
    host.supply_token(req1 + 99, "wrong-jwt".into());
    assert_eq!(host.tokens.pending_count(), 1);
    host.supply_token(req1, "fresh-jwt-1".into());

    let SfuRequest::Attach(att1) = wait_req(&mut srv1.req_rx) else {
        panic!("expected Attach 1");
    };
    let Some(AttachMode::Join(j1)) = att1.mode else {
        panic!("expected Join 1");
    };
    assert_eq!(j1.token, b"fresh-jwt-1");
    attach_ok(&srv1, 1, "s1", b"r1", false, None);
    wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

    // Second request_id must be strictly greater; old req1 is ignored.
    srv1.send(&SfuEvent::Close(Close {
        code: CloseCode::ResumeExpired,
    }));
    let tr2 = wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "token_required"
    });
    let req2 = tr2["request_id"].as_u64().unwrap();
    assert!(req2 > req1);
    host.supply_token(req1, "stale-jwt".into());
    assert_eq!(host.tokens.pending_count(), 1);
    host.supply_token(req2, "fresh-jwt-2".into());

    let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
        panic!("expected Attach 2");
    };
    let Some(AttachMode::Join(j2)) = att2.mode else {
        panic!("expected Join 2");
    };
    assert_eq!(j2.token, b"fresh-jwt-2");
    host.close();
    assert_eq!(host.tokens.pending_count(), 0);
}

#[test]
fn sequential_100_speaker_rotations_stay_bounded_and_latest_audible() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu.example:4433", "default:rot100", conn.clone());
        let srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu.example:4433",
            1,
            vec![],
            vec![],
        )
        .await;
        let t0 = Instant::now();
        let opus_pkt = make_opus_packet(&mut enc);

        for i in 1u32..=100 {
            let ssrc = 10_000 + i;
            let rid = i;
            srv.send(&SfuEvent::SessionUpdate(SessionUpdate {
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: rid,
                        participant_id: i,
                        track_id: 1,
                        paused: false,
                        ssrc,
                        rtx_ssrc: 0,
                    }],
                    removed_receiver_ids: vec![],
                }),
                ..Default::default()
            }));
            let deadline = Instant::now() + Duration::from_secs(1);
            while client.resolve_ssrc(ssrc).is_none() {
                assert!(
                    Instant::now() < deadline,
                    "binding for speaker {i} timed out"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            audio.reconcile_inbound(&client, i as u64 * 100);
            assert!(
                audio.rx_tracks.len() <= MAX_RX_TRACKS,
                "decoder count exceeded {MAX_RX_TRACKS} at speaker {i}"
            );
            for f in 0..3u16 {
                audio.ingest_rtp(
                    InboundRtp::from_parts(
                        client.generation(),
                        t0 + Duration::from_millis(i as u64 * 100 + f as u64 * 20),
                        96, // canonical SFU Opus PT
                        f,
                        f as u32 * FRAME_SAMPLES as u32,
                        ssrc,
                        opus_pkt.clone(),
                    ),
                    &client,
                    t0,
                    i as u64 * 100 + f as u64 * 20,
                );
            }
            if i == 100 {
                let mut energy = 0.0f32;
                for f in 0..4u64 {
                    let out = audio.render_frame(i as u64 * 100 + 60 + f * 20);
                    energy += out.iter().map(|s| s * s).sum::<f32>();
                }
                assert!(energy > 0.05, "speaker #100 must be audible, got {energy}");
            }
        }
        assert_eq!(audio.rx_tracks.len(), 1);
        assert!(audio.rx_tracks.contains_key(&10_100));
        audio.close_decoders();
        let _ = client.leave(None).await;
    });
}

#[test]
fn generation_fencing_drops_stale_rtp_and_resets_decoders() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu.example:4433", "default:genfence", conn.clone());
        let _srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu.example:4433",
            1,
            vec![],
            vec![InboundTrack {
                receiver_id: 1,
                participant_id: 2,
                track_id: 1,
                paused: false,
                ssrc: 7777,
                rtx_ssrc: 0,
            }],
        )
        .await;
        let t0 = Instant::now();
        let opus_pkt = make_opus_packet(&mut enc);

        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 111, 0, 0, 7777, opus_pkt.clone()),
            &client,
            t0,
            0,
        );
        assert_eq!(audio.rx_tracks.len(), 1);

        audio.on_generation_changed(2);
        assert!(audio.rx_tracks.is_empty());
        assert_eq!(audio.generation, 2);

        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 111, 1, FRAME_SAMPLES as u32, 7777, opus_pkt),
            &client,
            t0,
            20,
        );
        assert!(audio.rx_tracks.is_empty());

        let dirty = Arc::new(AtomicBool::new(false));
        let q = InboundRtpQueue::new(dirty);
        q.push(InboundRtp::from_parts(1, t0, 96, 0, 0, 1, vec![1, 2, 3]));
        assert_eq!(q.len(), 1);
        q.on_generation(2);
        // A delayed handover notification must not reopen a retired generation.
        q.on_handover_generation(1, 2);
        assert_eq!(q.len(), 0);
        q.push(InboundRtp::from_parts(1, t0, 96, 1, 960, 1, vec![1, 2, 3]));
        assert_eq!(q.len(), 0);
        let _ = client.leave(None).await;
    });
}

#[test]
fn pt_96_and_111_accepted_mismatched_pt_rejected_and_qst1_roundtrips() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu.example:4433", "default:pt-qst1", conn.clone());
        // Two publishers BOTH with publisher track_id = 1, distinct receiver_ids 10 and 20!
        let _srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu.example:4433",
            1,
            vec![
                Participant {
                    participant_id: 2,
                    user_id: "u2".into(),
                    session_id: "p2".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 1,
                            track_type: TrackType::Audio,
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                },
                Participant {
                    participant_id: 3,
                    user_id: "u3".into(),
                    session_id: "p3".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 1,
                            track_type: TrackType::Audio,
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                },
            ],
            vec![
                InboundTrack {
                    receiver_id: 10,
                    participant_id: 2,
                    track_id: 1,
                    paused: false,
                    ssrc: 2001,
                    rtx_ssrc: 2002,
                },
                InboundTrack {
                    receiver_id: 20,
                    participant_id: 3,
                    track_id: 1,
                    paused: false,
                    ssrc: 3001,
                    rtx_ssrc: 0,
                },
            ],
        )
        .await;
        let t0 = Instant::now();
        let opus_pkt = make_opus_packet(&mut enc);

        // Mismatched PT (98) and truncated RTX packet on SSRC 2002 rejected.
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 98, 0, 0, 2001, opus_pkt.clone()),
            &client,
            t0,
            0,
        );
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 96, 0, 0, 2002, vec![0x00]),
            &client,
            t0,
            0,
        );
        assert!(audio.rx_tracks.is_empty());

        // PT 96 and PT 111 both accepted.
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 96, 0, 0, 2001, opus_pkt.clone()),
            &client,
            t0,
            0,
        );
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 111, 0, 0, 3001, opus_pkt),
            &client,
            t0,
            0,
        );
        assert_eq!(audio.rx_tracks.len(), 2);

        let tr = audio.rx_tracks.get_mut(&2001).unwrap();
        tr.note_played();
        tr.note_concealed(true, true);
        tr.note_concealed(false, false);
        assert_eq!(tr.played_ms, 60);
        assert_eq!(tr.concealed_ms, 40);
        tr.note_fec_recovered();
        assert_eq!(tr.played_ms, 80);
        assert_eq!(tr.concealed_ms, 40);
        assert_eq!(tr.packets_lost, 2);
        assert_eq!(tr.packets_recovered, 1);
        assert_eq!(tr.underruns, 1);

        let (tracks, health) = audio.stats_snapshot(1);
        assert_eq!(tracks.len(), 2);
        let decoded = test_qst1_roundtrip(1, &tracks, health).expect("QST1 must round-trip");
        assert_eq!(decoded[0].track_id, 10);
        assert_eq!(decoded[1].track_id, 20);
        audio.close_decoders();
        let _ = client.leave(None).await;
    });
}

#[test]
fn publish_controls_audio_sender_and_qst1_caps_at_16() {
    let dec = OpusCodec::new(24_000).unwrap();
    let blocked = Arc::new(AtomicBool::new(false));
    let mut audio = AudioPipeline::new(dec, 1001, false, blocked, Arc::new(AtomicU64::new(0)));
    assert!(!audio.publish_audio);

    // Publishing audio enables sender with committed SSRC and PT.
    audio.apply_publication(&[Track {
        track_id: 3,
        track_type: TrackType::Audio,
        muted: false,
        paused: false,
        encodings: vec![Encoding {
            codec: CodecId::Opus,
            payload_type: 96,
            ..Default::default()
        }],
        layers: vec![Layer {
            ssrc: 0x4242,
            ..Default::default()
        }],
    }]);
    assert!(audio.publish_audio);
    assert_eq!(audio.packetizer.ssrc, 0x4242);
    assert_eq!(audio.packetizer.payload_type, 96);

    // Publishing empty list disables sender.
    audio.apply_publication(&[]);
    assert!(!audio.publish_audio);

    // 20 tracks in rx_tracks still emit <= 16 unique receiver_ids accepted by QST1.
    for i in 1u32..=20 {
        let mut tr = RxTrackState::new(100 + i, i, 1, 1, i as u64);
        tr.note_played();
        audio.rx_tracks.insert(5000 + i, tr);
    }
    let (tracks, health) = audio.stats_snapshot(1);
    assert_eq!(tracks.len(), MAX_STATS_TRACKS);
    let decoded = test_qst1_roundtrip(1, &tracks, health).expect("QST1 <= 16 must pass");
    assert_eq!(decoded.len(), MAX_STATS_TRACKS);
}

#[test]
fn strict_json_validation_and_prejoin_numeric_rejection() {
    let conn = Arc::new(MockConnector::new());
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    let mut out = [1f32; 480];
    assert_eq!(host.pull_render(&mut out), 0);
    assert!(out.iter().all(|&x| x == 0.0));
    assert_eq!(host.push_capture(&[0.25; 480]), 480);
    assert_eq!(host.push_capture(&vec![0.0; RING]), RING - 480);

    // Overflowing u32 (4294967297) rejected, not truncated to 1.
    assert!(host.publish_json(r#"[{"track_id":4294967297}]"#).is_err());
    // Unknown / misspelled field rejected.
    assert!(host.publish_json(r#"[{"trck_id":1}]"#).is_err());
    // Wrong type rejected.
    assert!(host.publish_json(r#"[{"track_id":"1"}]"#).is_err());
    assert!(host
        .publish_json(r#"[{"track_id":1,"encodings":{}}]"#)
        .is_err());
    // Numeric-only pre-join subscription rejected cleanly before snapshot.
    assert!(host
        .subscribe_json(r#"[{"participant_id":42,"track_id":1}]"#)
        .is_err());

    // Valid publish / session-based subscribe succeed.
    host.publish_json(
            r#"[{"track_id":1,"track_type":"audio","encodings":[{"codec":"opus","payload_type":111,"clock_rate":48000,"channels":1,"dtx":true}],"layers":[{"ssrc":42}]}]"#,
        )
        .unwrap();
    host.subscribe_json(r#"[{"session_id":"peer-1","track_type":"video"}]"#)
        .unwrap();
    host.set_muted(true);
    host.close();
}

#[test]
fn event_queue_drains_closed_then_returns_none() {
    let q = EventQueue::new();
    q.push_reliable(
        EventPriority::Critical,
        r#"{"type":"closed","code":"leave"}"#.into(),
    );
    q.close();
    let first = q.poll(Duration::from_millis(50)).unwrap();
    assert!(first.contains("\"closed\""));
    assert!(q.poll(Duration::from_millis(50)).is_none());
}

#[test]
fn opus_duration_and_silence_helpers() {
    assert!(!opus_silence(&[]));
    assert!(opus_silence(&[0xf8]));
    assert!(opus_silence(&[0xf8, 0xff, 0xfe]));
    assert!(!opus_silence(&[0xf8, 0x01, 0x02, 0x03]));
    // config 3 -> 60 ms = 2880 samples (code 0 = 1 frame).
    assert_eq!(opus_packet_samples(&[3 << 3]), Some(2880));
    // config 1 -> 20 ms = 960 samples.
    assert_eq!(opus_packet_samples(&[1 << 3]), Some(960));
    // config 0 -> 10 ms = 480 samples.
    assert_eq!(opus_packet_samples(&[0]), Some(480));
    // Wraparound headroom keeps earlier packet ordered before wrapped packet.
    let mut ts = TsUnwrapper::default();
    let e1 = ts.unwrap(5);
    let e0 = ts.unwrap(u32::MAX - 954);
    assert!(e0 < e1, "expected wrapped earlier ts {e0} < {e1}");
    let mut seq = SeqUnwrapper::default();
    let s1 = seq.unwrap(2);
    let s0 = seq.unwrap(u16::MAX - 1);
    assert!(s0 < s1, "expected wrapped earlier seq {s0} < {s1}");
}

#[test]
fn failed_handover_preserves_committed_generation_and_downlink() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu1.example:4433", "default:failho", conn.clone());
        let srv1 = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu1.example:4433",
            1,
            vec![],
            vec![InboundTrack {
                receiver_id: 1,
                participant_id: 2,
                track_id: 1,
                paused: false,
                ssrc: 7777,
                rtx_ssrc: 0,
            }],
        )
        .await;
        assert_eq!(client.generation(), 1);
        let t0 = Instant::now();
        let opus_pkt = make_opus_packet(&mut enc);

        // Trigger migrate to sfu2, but do NOT push a mock link for sfu2 so handover fails & rolls back.
        srv1.send(&SfuEvent::Migrate(Migrate {
            url: "wss://sfu2.example:4433".into(),
            resume_token: b"mig-fail".to_vec(),
            deadline_ms: 500,
            reason: GoAwayReason::ShuttingDown,
        }));
        let deadline = Instant::now() + Duration::from_secs(2);
        while conn.seen().len() < 2 {
            assert!(Instant::now() < deadline, "handover attempt never fired");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Committed generation MUST still be 1 after failed handover!
        assert_eq!(client.generation(), 1);
        audio.reconcile_inbound(&client, 20);
        assert_eq!(audio.generation, 1);

        // RTP from the retained generation-1 link must still be accepted.
        audio.ingest_rtp(
            InboundRtp::from_parts(
                1,
                t0 + Duration::from_millis(20),
                111,
                1,
                FRAME_SAMPLES as u32,
                7777,
                opus_pkt,
            ),
            &client,
            t0,
            20,
        );
        assert!(audio.rx_tracks.contains_key(&7777));
        audio.close_decoders();
        let _ = client.leave(None).await;
    });
}

#[test]
fn inherited_ssrc_bindings_survive_reconcile_and_prune_on_state_removal() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu.example:4433", "default:inherited", conn.clone());
        // InboundTrack has ssrc == 0 -> inherits publisher layer ssrc 4444.
        let srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu.example:4433",
            1,
            vec![Participant {
                participant_id: 2,
                user_id: "u2".into(),
                session_id: "p2".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 5,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: 111,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: 4444,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            vec![InboundTrack {
                receiver_id: 15,
                participant_id: 2,
                track_id: 5,
                paused: false,
                ssrc: 0,
                rtx_ssrc: 0,
            }],
        )
        .await;
        let t0 = Instant::now();
        let opus_pkt = make_opus_packet(&mut enc);
        audio.reconcile_inbound(&client, 0);
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 111, 0, 0, 4444, opus_pkt),
            &client,
            t0,
            0,
        );
        audio.rx_tracks.get_mut(&4444).unwrap().note_played();
        let epoch_before = audio.rx_tracks.get(&4444).unwrap().source_epoch;

        // Reconciling must preserve the inherited ssrc == 0 binding and its counters.
        audio.reconcile_inbound(&client, 20);
        let tr = audio
            .rx_tracks
            .get(&4444)
            .expect("inherited binding must survive reconcile");
        assert_eq!(tr.source_epoch, epoch_before);
        assert_eq!(tr.played_ms, 20);

        // Removing participant 2 via CallState delta must clear the inherited decoder on reconcile.
        srv.send(&SfuEvent::CallState(CallState {
            epoch: 1,
            version: 2,
            is_snapshot: false,
            removed_participant_ids: vec![2],
            ..Default::default()
        }));
        let deadline = Instant::now() + Duration::from_secs(1);
        while client.snapshot().version < 2 {
            assert!(Instant::now() < deadline, "state delta not applied");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        audio.reconcile_inbound(&client, 40);
        assert!(
            !audio.rx_tracks.contains_key(&4444),
            "removed participant's inherited decoder must be pruned"
        );
        audio.close_decoders();
        let _ = client.leave(None).await;
    });
}

#[test]
fn paused_receiver_drops_rtp_without_reopening_decoder() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu.example:4433", "default:paused", conn.clone());
        let _srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu.example:4433",
            1,
            vec![],
            vec![InboundTrack {
                receiver_id: 9,
                participant_id: 2,
                track_id: 1,
                paused: true,
                ssrc: 8888,
                rtx_ssrc: 0,
            }],
        )
        .await;
        let t0 = Instant::now();
        let opus_pkt = make_opus_packet(&mut enc);
        audio.reconcile_inbound(&client, 0);
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 111, 0, 0, 8888, opus_pkt),
            &client,
            t0,
            0,
        );
        assert!(
            !audio.rx_tracks.contains_key(&8888),
            "paused receiver must not reopen decoder on RTP ingress"
        );
        audio.close_decoders();
        let _ = client.leave(None).await;
    });
}

#[test]
fn on_state_delta_marks_inbound_dirty() {
    let events = EventQueue::new();
    let dirty = Arc::new(AtomicBool::new(false));
    let listener = HostListener {
        events,
        shutdown: Arc::new(Notify::new()),
        media_blocked: Arc::new(AtomicBool::new(false)),
        transport_is_quic: Arc::new(AtomicBool::new(false)),
        inbound_dirty: Arc::clone(&dirty),
        inbound_auth_gen: Arc::new(AtomicU64::new(0)),
        has_snapshot: Arc::new(AtomicBool::new(false)),
        last_epoch: AtomicU32::new(1),
        last_generation: AtomicU32::new(0),
        last_session: Mutex::new("s1".into()),
        self_participant_id: Arc::new(AtomicU32::new(0)),
        self_session_id: Arc::new(Mutex::new(String::new())),
        participant_identities: Arc::new(Mutex::new(ParticipantIdentityCache::default())),
        closed_once: Arc::new(AtomicBool::new(false)),
    };
    listener.on_state_delta(StateDelta {
        epoch: 1,
        version: 2,
        is_snapshot: false,
        truncated: false,
        total: 1,
        anonymous: 0,
        pins_changed: false,
        pins: vec![],
        upserted: vec![],
        removed: vec![42],
    });
    assert!(dirty.load(Ordering::Acquire));
}

#[test]
fn variable_opus_durations_10ms_40ms_60ms_decode_without_skip_or_loss() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        // Test 10 ms (480), 40 ms (1920), and 60 ms (2880) packets by encoding/feeding
        // valid Opus packets of each duration via libopus (via media_lite_host isn't needed
        // for multi-frame TOC; construct valid RFC 6716 code-3/code-1/code-0 packets from
        // real 20 ms encoded frames for 40 ms and 60 ms, and test 10 ms TOC directly).
        let mut enc = OpusCodec::new(24_000).unwrap();
        let base20 = make_opus_packet(&mut enc);
        // Wrap 2x 20 ms frames into a single 40 ms code-1 (CBR 2-frame) packet:
        // keep config/stereo bits (top 6 bits), set code bits = 1 (equal size).
        let mut pkt40 = Vec::with_capacity(1 + base20.len() * 2);
        pkt40.push((base20[0] & !0x03) | 0x01);
        pkt40.extend_from_slice(&base20[1..]);
        pkt40.extend_from_slice(&base20[1..]);
        assert_eq!(opus_packet_samples(&pkt40), Some(1920));

        // Wrap 3x 20 ms frames into a single 60 ms code-3 CBR packet (count = 3).
        let mut pkt60 = Vec::with_capacity(2 + base20.len() * 3);
        pkt60.push((base20[0] & !0x03) | 0x03);
        pkt60.push(0x03); // CBR, 3 frames
        pkt60.extend_from_slice(&base20[1..]);
        pkt60.extend_from_slice(&base20[1..]);
        pkt60.extend_from_slice(&base20[1..]);
        assert_eq!(opus_packet_samples(&pkt60), Some(2880));

        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu.example:4433", "default:vardur", conn.clone());
        let _srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu.example:4433",
            1,
            vec![],
            vec![
                InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 1,
                    paused: false,
                    ssrc: 6040,
                    rtx_ssrc: 0,
                },
                InboundTrack {
                    receiver_id: 2,
                    participant_id: 3,
                    track_id: 1,
                    paused: false,
                    ssrc: 6060,
                    rtx_ssrc: 0,
                },
                InboundTrack {
                    receiver_id: 3,
                    participant_id: 4,
                    track_id: 1,
                    paused: false,
                    ssrc: 6010,
                    rtx_ssrc: 0,
                },
            ],
        )
        .await;
        let t0 = Instant::now();

        // 40 ms packets (2 packets = 80 ms = 4 x 20 ms output frames, zero loss).
        for i in 0..2u16 {
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(i as u64 * 40),
                    111,
                    i,
                    i as u32 * 1920,
                    6040,
                    pkt40.clone(),
                ),
                &client,
                t0,
                i as u64 * 40,
            );
        }
        // 60 ms packets (2 packets = 120 ms = 6 x 20 ms output frames, zero loss).
        for i in 0..2u16 {
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(i as u64 * 60),
                    111,
                    i,
                    i as u32 * 2880,
                    6060,
                    pkt60.clone(),
                ),
                &client,
                t0,
                i as u64 * 60,
            );
        }
        // 10 ms packets (8 packets = 80 ms = 4 x 20 ms output frames, zero loss).
        let pkt10 = vec![0x00u8, 0x01, 0x02];
        assert_eq!(opus_packet_samples(&pkt10), Some(480));
        for i in 0..8u16 {
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(i as u64 * 10),
                    111,
                    i,
                    i as u32 * 480,
                    6010,
                    pkt10.clone(),
                ),
                &client,
                t0,
                i as u64 * 10,
            );
        }

        let mut total_energy = 0.0f32;
        for tick in 0..4u64 {
            let out = audio.render_frame(40 + tick * 20);
            total_energy += out.iter().map(|s| s * s).sum::<f32>();
        }
        assert!(
            total_energy > 0.05,
            "40ms/60ms decoded audio must be audible, got {total_energy}"
        );
        let tr40 = audio.rx_tracks.get(&6040).unwrap();
        assert_eq!(tr40.packets_lost, 0, "40ms packets must not trigger loss");
        assert_eq!(tr40.played_ms, 80);
        let tr60 = audio.rx_tracks.get(&6060).unwrap();
        assert_eq!(tr60.packets_lost, 0, "60ms packets must not trigger loss");
        assert_eq!(tr60.played_ms, 80);
        // 10 ms track must step by 480 samples and consume all 8 packets without skipping!
        let tr10 = audio.rx_tracks.get(&6010).unwrap();
        assert_eq!(
            tr10.var_jitter.as_ref().unwrap().next_ts,
            Some((1u64 << 32) + 8 * 480),
            "all eight 10ms packets (8 * 480 = 3840 samples) must be consumed in order"
        );
        assert_eq!(tr10.played_ms, 80);
        assert_eq!(tr10.packets_lost, 0);
        audio.close_decoders();
        let _ = client.leave(None).await;
    });
}

#[test]
fn publish_write_failure_syncs_ssrc_for_reconnect_and_maps_error_types() {
    struct FailWriteConnector {
        links: Mutex<VecDeque<ReliableLink>>,
    }
    struct FailOnceWriter {
        fail_next: Arc<AtomicBool>,
        tx: mpsc::UnboundedSender<SfuRequest>,
    }
    impl ReliableWriter for FailOnceWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async move {
                if self.fail_next.swap(false, Ordering::AcqRel) {
                    return Err(SignalError::Unavailable("simulated write failure".into()));
                }
                let req = SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty req"))?;
                self.tx.send(req).map_err(|_| SignalError::Eof)
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }
    impl Connector for FailWriteConnector {
        fn connect<'a>(
            &'a self,
            _target: &'a str,
        ) -> BoxFuture<
            'a,
            Result<(ReliableLink, Option<Arc<media_signal::QuicMediaConn>>), SignalError>,
        > {
            Box::pin(async move {
                self.links
                    .lock()
                    .unwrap()
                    .pop_front()
                    .map(|l| (l, None))
                    .ok_or_else(|| SignalError::Unavailable("no link".into()))
            })
        }
    }

    let (ev_tx1, ev_rx1) = mpsc::unbounded_channel();
    let (req_tx1, req_rx1) = mpsc::unbounded_channel();
    let fail_flag = Arc::new(AtomicBool::new(false));
    let link1 = ReliableLink {
        transport: "mock",
        reader: Box::new(MockReader { rx: ev_rx1 }),
        writer: Box::new(FailOnceWriter {
            fail_next: Arc::clone(&fail_flag),
            tx: req_tx1,
        }),
    };
    let (ev_tx2, ev_rx2) = mpsc::unbounded_channel();
    let (req_tx2, req_rx2) = mpsc::unbounded_channel();
    let link2 = ReliableLink {
        transport: "mock",
        reader: Box::new(MockReader { rx: ev_rx2 }),
        writer: Box::new(MockWriter { tx: req_tx2 }),
    };
    let conn = Arc::new(FailWriteConnector {
        links: Mutex::new(VecDeque::from([link1, link2])),
    });
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    let mut srv1 = MockServer {
        req_rx: req_rx1,
        ev_tx: ev_tx1,
    };
    let mut srv2 = MockServer {
        req_rx: req_rx2,
        ev_tx: ev_tx2,
    };
    host.join();
    let _ = wait_req(&mut srv1.req_rx);
    attach_ok(&srv1, 1, "s1", b"r1", false, None);
    wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

    // Validation failure maps to InvalidArgument.
    let val_err = host.publish_json(r#"[{"track_id":0}]"#).unwrap_err();
    assert!(matches!(
        val_err.downcast_ref::<HostError>(),
        Some(HostError::InvalidArgument(_))
    ));

    // Write failure maps to State error (IllegalStateException in JNI), AND reconnect
    // advertises the newly committed SSRC 0x55aa.
    fail_flag.store(true, Ordering::Release);
    let pub_err = host
            .publish_json(
                r#"[{"track_id":2,"track_type":"audio","encodings":[{"codec":"opus","payload_type":111,"clock_rate":48000,"channels":1,"dtx":true}],"layers":[{"ssrc":21930}]}]"#,
            )
            .unwrap_err();
    assert!(matches!(
        pub_err.downcast_ref::<HostError>(),
        Some(HostError::State(_))
    ));

    let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
        panic!("expected reconnect Attach");
    };
    let active2 = att2.active_tracks.as_deref().unwrap();
    assert_eq!(active2.len(), 1);
    assert_eq!(active2[0].track_id, 2);
    assert_eq!(active2[0].layers[0].ssrc, 21930);
    let deadline = Instant::now() + Duration::from_secs(1);
    while host.active_pub_ssrc.load(Ordering::Acquire) != 21930 {
        assert!(
            Instant::now() < deadline,
            "encoder packetizer SSRC must match committed reconnect SSRC 21930, got {}",
            host.active_pub_ssrc.load(Ordering::Acquire)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    host.close();
}

#[test]
fn control_timeout_cancels_and_returns_state_error() {
    struct StallConnector {
        link: Mutex<Option<ReliableLink>>,
    }
    struct StallWriter {
        first: bool,
        tx: mpsc::UnboundedSender<SfuRequest>,
    }
    impl ReliableWriter for StallWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            let first = self.first;
            self.first = false;
            let tx = self.tx.clone();
            let owned = frame.to_vec();
            Box::pin(async move {
                if !first {
                    std::future::pending::<()>().await;
                }
                let req = SfuRequest::decode(&owned)?.ok_or(SignalError::Invalid("empty req"))?;
                tx.send(req).map_err(|_| SignalError::Eof)
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }
    impl Connector for StallConnector {
        fn connect<'a>(
            &'a self,
            _target: &'a str,
        ) -> BoxFuture<
            'a,
            Result<(ReliableLink, Option<Arc<media_signal::QuicMediaConn>>), SignalError>,
        > {
            Box::pin(async move {
                self.link
                    .lock()
                    .unwrap()
                    .take()
                    .map(|l| (l, None))
                    .ok_or_else(|| SignalError::Unavailable("stalled".into()))
            })
        }
    }
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    let (req_tx, mut req_rx) = mpsc::unbounded_channel();
    let conn = Arc::new(StallConnector {
        link: Mutex::new(Some(ReliableLink {
            transport: "mock",
            reader: Box::new(MockReader { rx: ev_rx }),
            writer: Box::new(StallWriter {
                first: true,
                tx: req_tx,
            }),
        })),
    });
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    let srv = MockServer {
        req_rx: mpsc::unbounded_channel().1,
        ev_tx,
    };
    host.join();
    let _ = wait_req(&mut req_rx);
    attach_ok(&srv, 1, "s1", b"r1", false, None);
    wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");
    // Seed peer-1 in the call snapshot so Subscribe writes immediately to the stalled writer.
    snapshot_with_peer(&srv, 1, 1, 42, "peer-1", 7);
    wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "state_delta" && v["is_snapshot"] == true
    });

    let err = host
        .subscribe_json_timeout(
            r#"[{"session_id":"peer-1","track_type":"video"}]"#,
            Duration::from_millis(80),
        )
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<HostError>(),
        Some(HostError::State(_))
    ));
    host.close();
}

#[test]
fn capture_ring_drops_surface_in_qst1_uplink_drops() {
    let conn = Arc::new(MockConnector::new());
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    // Fill the ring completely, then push 480 more samples that must be dropped & counted.
    assert_eq!(host.push_capture(&vec![0.1; RING]), RING);
    assert_eq!(host.push_capture(&vec![0.2; 480]), 0);
    assert_eq!(host.capture_dropped_samples.load(Ordering::Relaxed), 480);
    host.note_capture_dropped_samples(960);
    assert_eq!(host.capture_dropped_samples.load(Ordering::Relaxed), 1440);

    let dec = OpusCodec::new(24_000).unwrap();
    let mut audio = AudioPipeline::new(
        dec,
        1001,
        true,
        Arc::new(AtomicBool::new(false)),
        Arc::clone(&host.capture_dropped_samples),
    );
    let (_, health) = audio.stats_snapshot(1);
    assert_eq!(health.uplink_drops, 2); // ceil(1440 / 960) == 2
    host.close();
}

struct TunnelMockServer {
    req_rx: mpsc::UnboundedReceiver<SfuRequest>,
    media_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    ev_tx: mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>,
}

impl TunnelMockServer {
    fn send_event(&self, ev: &SfuEvent) {
        let mut buf = Vec::new();
        ev.encode_frame_into(&mut buf).unwrap();
        let _ = self.ev_tx.send(Ok(buf));
    }

    fn send_flow(&self, flow: u8, payload: &[u8]) {
        let mut frame = Vec::with_capacity(1 + payload.len());
        frame.push(flow);
        frame.extend_from_slice(payload);
        let _ = self.ev_tx.send(Ok(frame));
    }
}

struct TunnelMockWriter {
    req_tx: mpsc::UnboundedSender<SfuRequest>,
    media_tx: mpsc::UnboundedSender<Vec<u8>>,
}

impl ReliableWriter for TunnelMockWriter {
    fn write_frame<'a>(&'a mut self, frame: &'a [u8]) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            if !frame.is_empty() && frame[0] < 0x08 {
                self.media_tx
                    .send(frame.to_vec())
                    .map_err(|_| SignalError::Eof)
            } else {
                let req = SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty req"))?;
                self.req_tx.send(req).map_err(|_| SignalError::Eof)
            }
        })
    }

    fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

struct TunnelMockConnector {
    transport: &'static str,
    links: Mutex<VecDeque<(String, ReliableLink)>>,
}

impl TunnelMockConnector {
    fn new(transport: &'static str) -> Self {
        Self {
            transport,
            links: Mutex::new(VecDeque::new()),
        }
    }

    fn push(&self, expected_url: &str) -> TunnelMockServer {
        let (ev_tx, ev_rx) = mpsc::unbounded_channel();
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let (media_tx, media_rx) = mpsc::unbounded_channel();
        let link = ReliableLink {
            transport: self.transport,
            reader: Box::new(MockReader { rx: ev_rx }),
            writer: Box::new(TunnelMockWriter { req_tx, media_tx }),
        };
        self.links
            .lock()
            .unwrap()
            .push_back((expected_url.to_string(), link));
        TunnelMockServer {
            req_rx,
            media_rx,
            ev_tx,
        }
    }
}

impl Connector for TunnelMockConnector {
    fn connect<'a>(
        &'a self,
        target: &'a str,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<media_signal::QuicMediaConn>>), SignalError>>
    {
        Box::pin(async move {
            match self.links.lock().unwrap().pop_front() {
                Some((expected, link)) => {
                    assert_eq!(target, expected);
                    // Return `None` for QuicMediaConn so media-signal wraps tcp/ws in TunnelMediaConn.
                    Ok((link, None))
                }
                None => Err(SignalError::Unavailable("no tunnel mock link".into())),
            }
        })
    }
}

fn attach_ok_tunnel(srv: &TunnelMockServer, remote_ssrc: u32) {
    srv.send_event(&SfuEvent::Attached(Attached {
        session_id: "self-tunnel".into(),
        resume_token: b"res-tunnel".to_vec(),
        resume_ttl_seconds: 60,
        self_participant_id: 1,
        epoch: 1,
        started_at_unix: 100,
        e2ee_enabled: false,
        session_update: Some(SessionUpdate {
            resume_token: b"res-tunnel".to_vec(),
            resume_ttl_seconds: 60,
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 7,
                    participant_id: 2,
                    track_id: 1,
                    paused: false,
                    ssrc: remote_ssrc,
                    rtx_ssrc: 0,
                }],
                removed_receiver_ids: vec![],
            }),
            ..Default::default()
        }),
    }));
}

fn assert_tunnel_media_roundtrip(transport: &'static str, url: &str) {
    let conn = Arc::new(TunnelMockConnector::new(transport));
    let mut srv = conn.push(url);
    let host = Host::new_with_connector(test_cfg(url, Some("jwt-tunnel")), conn).unwrap();
    host.join();

    let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) else {
        panic!("expected Attach");
    };
    let remote_ssrc = 0x2233_4455;
    attach_ok_tunnel(&srv, remote_ssrc);

    let att_ev = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");
    assert_eq!(att_ev["transport"], transport);
    assert_eq!(att_ev["media_capable"], true);
    assert!(host.media_capable());
    let snap: Value = serde_json::from_str(&host.snapshot_json()).unwrap();
    assert_eq!(snap["media_capable"], true);

    // No media_unavailable error should be emitted on tunneled TCP/WSS.
    while let Some(raw) = host.poll_event(Duration::from_millis(20)) {
        let v: Value = serde_json::from_str(&raw).unwrap();
        assert!(
            !(v["type"] == "error" && v["code"] == "media_unavailable"),
            "unexpected media_unavailable error on {transport}: {v}"
        );
    }

    // Uplink: push 480 Hz tone into capture ring -> encoded Opus RTP sent on FLOW_RTP (0).
    let uplink_pcm: Vec<f32> = (0..FRAME_SAMPLES * 2)
        .map(|s| 0.25 * (2.0 * std::f32::consts::PI * 480.0 * s as f32 / SAMPLE_RATE as f32).sin())
        .collect();
    assert_eq!(host.push_capture(&uplink_pcm), uplink_pcm.len());

    // Downlink: send 4 frames of Opus RTP prefixed with FLOW_RTP (0) over the tunnel.
    let mut enc = OpusCodec::new(24_000).unwrap();
    let opus_pkt = make_opus_packet(&mut enc);
    for i in 0..4u16 {
        let rtp = encode_rtp(
            OPUS_PT,
            i == 0,
            i,
            i as u32 * FRAME_SAMPLES as u32,
            remote_ssrc,
            &opus_pkt,
        );
        srv.send_flow(media_signal::FLOW_RTP as u8, &rtp);
    }

    // Verify inbound Opus RTP decoded through TunnelMediaConn -> AudioPipeline -> pull_render.
    let mut render_buf = vec![0f32; FRAME_SAMPLES];
    let mut total_energy = 0.0f32;
    let render_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < render_deadline && total_energy <= 0.05 {
        let n = host.pull_render(&mut render_buf);
        if n > 0 {
            total_energy += render_buf[..n].iter().map(|s| s * s).sum::<f32>();
        }
        if total_energy <= 0.05 {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    assert!(
            total_energy > 0.05,
            "inbound tunneled Opus RTP on {transport} must produce audible PCM, got energy={total_energy}"
        );

    // Verify uplink Opus RTP (FLOW_RTP) and periodic QST1 stats (FLOW_STATS) arrive.
    let mut saw_rtp = false;
    let mut saw_stats = false;
    let media_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < media_deadline && !(saw_rtp && saw_stats) {
        match srv.media_rx.try_recv() {
            Ok(frame) => {
                assert!(!frame.is_empty());
                match frame[0] as u64 {
                    media_signal::FLOW_RTP => {
                        let (pt, _, _, ssrc, payload) =
                            decode_rtp(&frame[1..]).expect("valid tunneled uplink RTP");
                        assert_eq!(pt, OPUS_PT);
                        assert_eq!(ssrc, host.local_ssrc());
                        assert!(!payload.is_empty());
                        saw_rtp = true;
                    }
                    media_signal::FLOW_STATS => {
                        let stats_payload = &frame[1..];
                        assert!(
                            !stats_payload.is_empty() && (stats_payload[0] >> 4) == 1,
                            "expected QST1 v1 frame header, got {:?}",
                            stats_payload.first()
                        );
                        let (seq, seq_len) =
                            test_get_varint(&stats_payload[1..]).expect("valid QST1 seq");
                        assert!(seq >= 1);
                        let rem = &stats_payload[1 + seq_len..];
                        let count = *rem.first().expect("QST1 track count") as usize;
                        assert!(count >= 1, "expected rx track in QST1 stats");
                        let (rid, _) = test_get_varint(&rem[1..]).expect("valid receiver_id");
                        assert_eq!(rid, 7);
                        saw_stats = true;
                    }
                    media_signal::FLOW_RTCP => {
                        // Periodic RTCP Receiver Report emitted on the 1 s tick.
                    }
                    other => panic!("unexpected tunneled flow id {other}"),
                }
            }
            Err(mpsc::error::TryRecvError::Empty) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(mpsc::error::TryRecvError::Disconnected) => {
                panic!("tunnel mock writer disconnected before seeing RTP+QST1");
            }
        }
    }
    assert!(saw_rtp, "expected uplink FLOW_RTP frame on {transport}");
    assert!(
        saw_stats,
        "expected periodic FLOW_STATS QST1 frame on {transport}"
    );

    host.close();
}

#[test]
fn mic_audio_is_sent_before_attached() {
    let url = "wss://sfu.example:4433";
    let conn = Arc::new(TunnelMockConnector::new("tcp"));
    let mut srv = conn.push(url);
    let host = Host::new_with_connector(test_cfg(url, Some("jwt")), conn).unwrap();
    host.join();
    let SfuRequest::Attach(att) = wait_req(&mut srv.req_rx) else {
        panic!("expected Attach");
    };
    let tracks = att.active_tracks.unwrap();
    assert_eq!(tracks[0].layers[0].ssrc, host.local_ssrc());

    let tone = vec![0.25f32; FRAME_SAMPLES];
    let (_never, unused) = mpsc::unbounded_channel();
    let mut media_rx = std::mem::replace(&mut srv.media_rx, unused);
    let mut wait_rtp = |host: &Host| {
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            host.push_capture(&tone);
            while let Ok(frame) = media_rx.try_recv() {
                if frame[0] as u64 == media_signal::FLOW_RTP {
                    return decode_rtp(&frame[1..]).unwrap().1;
                }
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        panic!("no RTP");
    };
    // The server has not answered yet.
    let early = wait_rtp(&host);
    attach_ok_tunnel(&srv, 0x2233_4455);
    wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");
    assert_eq!(wait_rtp(&host), early.wrapping_add(1), "sequence restarted");
    host.close();
}

#[test]
fn tunneled_tcp_reports_media_capable_and_carries_rtp_and_qst1() {
    assert_tunnel_media_roundtrip("tcp", "wss://sfu.example:4433");
}

#[test]
fn tunneled_ws_reports_media_capable_and_carries_rtp_and_qst1() {
    assert_tunnel_media_roundtrip("ws", "wss://sfu.example:4433");
}

#[test]
fn custom_event_reliable_and_unreliable_roundtrip_and_bounds() {
    assert_eq!(base64_encode(b""), "");
    assert_eq!(base64_encode(b"f"), "Zg==");
    assert_eq!(base64_encode(b"fo"), "Zm8=");
    assert_eq!(base64_encode(b"foo"), "Zm9v");
    assert_eq!(base64_encode(&[0xfb, 0xff, 0xfe]), "+//+");

    let conn = Arc::new(TunnelMockConnector::new("tcp"));
    let mut srv = conn.push("wss://sfu.example:4433");
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();

    // Bounds validation before attach.
    let long_name = "a".repeat(media_signal::MAX_CUSTOM_EVENT_NAME + 1);
    let rel_too_big = vec![0x5au8; media_signal::MAX_CUSTOM_EVENT_DATA + 1];
    let unrel_too_big = vec![0x5au8; media_signal::MAX_UNRELIABLE_CUSTOM_EVENT_DATA + 1];
    assert!(matches!(
        host.send_event("", b"x"),
        Err(HostError::InvalidArgument(_))
    ));
    assert!(matches!(
        host.send_event(&long_name, b"x"),
        Err(HostError::InvalidArgument(_))
    ));
    assert!(matches!(
        host.send_event("ok", &rel_too_big),
        Err(HostError::InvalidArgument(_))
    ));
    assert!(matches!(
        host.send_unreliable_event("", b"x"),
        Err(HostError::InvalidArgument(_))
    ));
    assert!(matches!(
        host.send_unreliable_event(&long_name, b"x"),
        Err(HostError::InvalidArgument(_))
    ));
    assert!(matches!(
        host.send_unreliable_event("ok", &unrel_too_big),
        Err(HostError::InvalidArgument(_))
    ));
    // Valid bounds fail with State before attach.
    assert!(matches!(
        host.send_event("ok", b"x"),
        Err(HostError::State(_))
    ));
    assert!(matches!(
        host.send_unreliable_event("ok", b"x"),
        Err(HostError::State(_))
    ));

    host.join();
    let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) else {
        panic!("expected Attach");
    };
    attach_ok_tunnel(&srv, 0x1122_3344);
    wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

    // Send reliable custom event.
    host.send_event("chat.msg", b"foo").unwrap();
    match wait_req(&mut srv.req_rx) {
        SfuRequest::CustomEvent(ev) => {
            assert_eq!(ev.name, "chat.msg");
            assert_eq!(ev.data, b"foo");
        }
        other => panic!("expected reliable CustomEvent, got {other:?}"),
    }

    // Send unreliable custom event (max allowed 1100 bytes).
    let unrel_payload = vec![0x42u8; media_signal::MAX_UNRELIABLE_CUSTOM_EVENT_DATA];
    assert!(host
        .send_unreliable_event("cursor", &unrel_payload)
        .unwrap());
    let deadline = Instant::now() + Duration::from_secs(2);
    let frame = loop {
        match srv.media_rx.try_recv() {
            Ok(f) if f.first() == Some(&(media_signal::FLOW_EPHEMERAL as u8)) => break f,
            Ok(_) => continue,
            Err(mpsc::error::TryRecvError::Empty) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            other => panic!("expected FLOW_EPHEMERAL custom event, got {other:?}"),
        }
    };
    let ev = media_signal::proto::decode_custom_event(&frame[1..], false).unwrap();
    assert_eq!(ev.name, "cursor");
    assert_eq!(ev.data, unrel_payload);

    // Receive reliable custom event with JSON-escaped name and binary data.
    let special_name = "quote\"slash\\nl\n";
    srv.send_event(&SfuEvent::CustomEvent(CustomEvent {
        name: special_name.into(),
        data: vec![0xfb, 0xff, 0xfe],
    }));
    let rel_ev = wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "custom_event" && v["name"] == special_name
    });
    assert_eq!(rel_ev["data_b64"], "+//+"); // base64([0xfb, 0xff, 0xfe])

    // Receive unreliable custom event on FLOW_EPHEMERAL.
    let mut eph_payload = Vec::new();
    media_signal::proto::encode_custom_event_payload_into("ping", b"fo", false, &mut eph_payload)
        .unwrap();
    srv.send_flow(media_signal::FLOW_EPHEMERAL as u8, &eph_payload);
    let eph_ev = wait_event(&host, Duration::from_secs(2), |v| {
        v["type"] == "custom_event" && v["name"] == "ping"
    });
    assert_eq!(eph_ev["data_b64"], "Zm8=");

    host.close();
}

#[test]
fn concurrent_events_network_changed_and_leave() {
    let conn = Arc::new(TunnelMockConnector::new("tcp"));
    let mut srv = conn.push("wss://sfu.example:4433");
    let host = Arc::new(
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap(),
    );
    host.join();
    let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) else {
        panic!("expected Attach");
    };
    attach_ok_tunnel(&srv, 0x1122_3344);
    wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

    let mut handles = Vec::new();
    for i in 0..4 {
        let h = Arc::clone(&host);
        handles.push(std::thread::spawn(move || {
            for j in 0..10 {
                let payload = format!("rel-{i}-{j}");
                match h.send_event("ev.rel", payload.as_bytes()) {
                    Ok(()) | Err(HostError::State(_)) => {}
                    Err(e) => panic!("unexpected reliable event error: {e}"),
                }
            }
        }));
    }
    for i in 0..4 {
        let h = Arc::clone(&host);
        handles.push(std::thread::spawn(move || {
            for j in 0..10 {
                let payload = format!("unrel-{i}-{j}");
                match h.send_unreliable_event("ev.unrel", payload.as_bytes()) {
                    Ok(_) | Err(HostError::State(_)) => {}
                    Err(e) => panic!("unexpected unreliable event error: {e}"),
                }
            }
        }));
    }
    {
        let h = Arc::clone(&host);
        handles.push(std::thread::spawn(move || {
            for _ in 0..5 {
                h.network_changed();
                std::thread::yield_now();
            }
        }));
    }
    {
        let h = Arc::clone(&host);
        handles.push(std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            h.leave();
        }));
    }

    for t in handles {
        t.join().expect("concurrent worker thread panicked");
    }

    // Host worker must terminate cleanly after concurrent leave.
    let start = Instant::now();
    while !*host.done.done.lock().unwrap() {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "worker thread did not exit after concurrent leave"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    // Drain reliable events emitted during handover/leave; queue must terminate cleanly.
    let mut saw_closed = false;
    while let Some(raw) = host.poll_event(Duration::from_millis(50)) {
        let v: Value = serde_json::from_str(&raw).unwrap();
        if v["type"] == "closed" {
            saw_closed = true;
        }
    }
    assert!(saw_closed, "expected terminal closed event after leave");
    assert!(host.poll_event(Duration::from_millis(50)).is_none());
    host.leave(); // idempotent
}

#[test]
fn a1_muted_samples_are_zeroed_before_capture_ring_and_decode_to_silence() {
    let conn = Arc::new(TunnelMockConnector::new("tcp"));
    let mut srv = conn.push("wss://sfu.example:4433");

    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    host.join();

    let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) else {
        panic!("expected Attach");
    };
    attach_ok_tunnel(&srv, 9001);
    let _att = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

    // Push 480 loud tone samples while muted, then unmute and push 480 silent samples.
    let tone: Vec<f32> = (0..480)
        .map(|i| 0.6 * (2.0 * std::f32::consts::PI * 440.0 * i as f32 / 48_000.0).sin())
        .collect();
    host.set_muted(true);
    assert_eq!(host.push_capture(&tone), 480);
    host.set_muted(false);
    assert_eq!(host.push_capture(&[0.0f32; 480]), 480);

    let rtp_deadline = Instant::now() + Duration::from_secs(2);
    let rtp_payload = loop {
        match srv.media_rx.try_recv() {
            Ok(frame) if !frame.is_empty() && frame[0] as u64 == media_signal::FLOW_RTP => {
                if let Some((_, _, _, _, payload)) = decode_rtp(&frame[1..]) {
                    break payload.to_vec();
                }
            }
            Ok(_) => {}
            Err(_) => std::thread::sleep(Duration::from_millis(5)),
        }
        assert!(
            Instant::now() < rtp_deadline,
            "expected transmitted Opus packet after unmute"
        );
    };

    let mut dec = OpusCodec::new(24_000).unwrap();
    dec.open(1);
    let mut decoded = vec![0f32; FRAME_SAMPLES];
    if !opus_silence(&rtp_payload) {
        assert!(dec.decode(1, Some(&rtp_payload), &mut decoded));
        let rms = (decoded.iter().map(|s| s * s).sum::<f32>() / decoded.len() as f32).sqrt();
        assert!(
            rms < 0.005,
            "muted tone leaked into unmuted transmitted frame (rms={rms})"
        );
    }
    host.close();
    drop(srv);
}

#[test]
fn a2_republish_same_ssrc_preserves_seq_and_ts_across_pt_and_track_id_change() {
    let dec = OpusCodec::new(24_000).unwrap();
    let blocked = Arc::new(AtomicBool::new(false));
    let mut audio = AudioPipeline::new(dec, 0x5555, true, blocked, Arc::new(AtomicU64::new(0)));

    let pub_track = |track_id: u32, pt: u32, ssrc: u32| {
        vec![Track {
            track_id,
            track_type: TrackType::Audio,
            muted: false,
            paused: false,
            encodings: vec![Encoding {
                codec: CodecId::Opus,
                payload_type: pt,
                ..Default::default()
            }],
            layers: vec![Layer {
                ssrc,
                ..Default::default()
            }],
        }]
    };

    audio.apply_publication(&pub_track(1, 96, 0x5555));
    assert_eq!(audio.packetizer.payload_type, 96);
    for _ in 0..3 {
        audio.packetizer.commit(false);
    }
    let before = audio.packetizer.next_header();
    let epoch_before = audio.packetizer.source_epoch;

    // Change PT 96 -> PT 111 with same SSRC and track_id: seq/ts must stay contiguous.
    audio.apply_publication(&pub_track(1, 111, 0x5555));
    let after_pt = audio.packetizer.next_header();
    assert_eq!(after_pt.ssrc, 0x5555);
    assert_eq!(after_pt.payload_type, 111);
    assert_eq!(after_pt.sequence, before.sequence);
    assert_eq!(after_pt.timestamp, before.timestamp);
    assert_eq!(audio.packetizer.source_epoch, epoch_before);

    // Change track_id 1 -> 2 with same SSRC: seq/ts still preserved, epoch bumps.
    audio.packetizer.commit(false);
    let before_tid = audio.packetizer.next_header();
    audio.apply_publication(&pub_track(2, 96, 0x5555));
    let after_tid = audio.packetizer.next_header();
    assert_eq!(after_tid.ssrc, 0x5555);
    assert_eq!(after_tid.payload_type, 96);
    assert_eq!(after_tid.sequence, before_tid.sequence);
    assert_eq!(after_tid.timestamp, before_tid.timestamp);
    assert_ne!(audio.packetizer.source_epoch, epoch_before);
}

#[test]
fn a3_run_host_runtime_does_not_hang_on_slow_blocking_task_or_panic() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let start = Instant::now();
    let res = run_host_runtime(rt, Duration::from_millis(100), |rt| {
        rt.block_on(async {
            let _stuck = tokio::task::spawn_blocking(|| {
                std::thread::sleep(Duration::from_secs(5));
            });
            tokio::task::yield_now().await;
        });
    });
    assert!(res.is_ok());
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "runtime shutdown hung on blocking task: {:?}",
        start.elapsed()
    );

    let rt_panic = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let start_panic = Instant::now();
    let res_panic = run_host_runtime(rt_panic, Duration::from_millis(100), |rt| {
        rt.block_on(async {
            let _stuck = tokio::task::spawn_blocking(|| {
                std::thread::sleep(Duration::from_secs(5));
            });
            tokio::task::yield_now().await;
            panic!("simulated host panic");
        });
    });
    assert!(res_panic.is_err());
    assert!(
        start_panic.elapsed() < Duration::from_secs(1),
        "runtime shutdown hung after panic: {:?}",
        start_panic.elapsed()
    );
}

#[test]
fn a4_authoritative_inbound_rejects_fallback_receiver_id_zero_even_when_empty() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let opus_pkt = make_opus_packet(&mut enc);
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let auth_gen = Arc::new(AtomicU64::new(0));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        audio.set_inbound_auth_gen(Arc::clone(&auth_gen));

        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu.example:4433", "default:a4-auth", conn.clone());
        // CallState advertises SSRC 7777, and InboundTracks initially binds it as inherited.
        let srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu.example:4433",
            1,
            vec![Participant {
                participant_id: 2,
                user_id: "u2".into(),
                session_id: "p2".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 5,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: 111,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: 7777,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            vec![InboundTrack {
                receiver_id: 99,
                participant_id: 2,
                track_id: 5,
                paused: false,
                ssrc: 0,
                rtx_ssrc: 0,
            }],
        )
        .await;

        let t0 = Instant::now();
        audio.reconcile_inbound(&client, 0);
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 111, 0, 0, 7777, opus_pkt.clone()),
            &client,
            t0,
            0,
        );
        assert!(audio.rx_tracks.contains_key(&7777));

        // Remove the inherited receiver binding via an authoritative empty snapshot.
        srv.send(&SfuEvent::SessionUpdate(SessionUpdate {
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![],
                removed_receiver_ids: vec![],
            }),
            ..Default::default()
        }));
        let deadline = Instant::now() + Duration::from_secs(1);
        while !client.inbound_tracks().is_empty() {
            assert!(Instant::now() < deadline, "empty InboundTracks not applied");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        audio.reconcile_inbound(&client, 20);
        assert!(!audio.rx_tracks.contains_key(&7777));

        // A fallback CallState route with receiver_id == 0 must NOT reopen the decoder.
        let drops_before = audio.unrouted_drops;
        audio.ingest_rtp(
            InboundRtp::from_parts(
                1,
                t0 + Duration::from_millis(20),
                111,
                1,
                960,
                7777,
                opus_pkt.clone(),
            ),
            &client,
            t0,
            20,
        );
        assert!(!audio.rx_tracks.contains_key(&7777));
        assert_eq!(audio.unrouted_drops, drops_before + 1);

        // Also verify a fresh pipeline that ONLY saw an empty authoritative snapshot rejects fallback.
        let dec2 = OpusCodec::new(24_000).unwrap();
        let mut audio2 = AudioPipeline::new(
            dec2,
            1002,
            true,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let auth_gen2 = Arc::new(AtomicU64::new(1 + 1)); // generation 1 authoritative snapshot
        audio2.set_inbound_auth_gen(auth_gen2);
        audio2.reconcile_inbound(&client, 40);
        assert!(audio2.has_seen_inbound);
        audio2.ingest_rtp(
            InboundRtp::from_parts(
                1,
                t0 + Duration::from_millis(40),
                111,
                2,
                1920,
                7777,
                opus_pkt,
            ),
            &client,
            t0,
            40,
        );
        assert!(!audio2.rx_tracks.contains_key(&7777));
        assert_eq!(audio2.unrouted_drops, 1);

        audio.close_decoders();
        audio2.close_decoders();
        let _ = client.leave(None).await;
    });
}

#[test]
fn a5_20ms_followed_by_40ms_transfers_queued_packet_into_var_jitter() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let pkt20 = make_opus_packet(&mut enc);
        let base20 = make_opus_packet(&mut enc);
        assert_eq!(opus_packet_samples(&pkt20), Some(960));
        let mut pkt40 = Vec::with_capacity(1 + base20.len() * 2);
        pkt40.push((base20[0] & !0x03) | 0x01);
        pkt40.extend_from_slice(&base20[1..]);
        pkt40.extend_from_slice(&base20[1..]);
        assert_eq!(opus_packet_samples(&pkt40), Some(1920));

        let dec = OpusCodec::new(24_000).unwrap();
        let mut audio = AudioPipeline::new(
            dec,
            1001,
            true,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu.example:4433", "default:a5-var", conn.clone());
        let _srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu.example:4433",
            1,
            vec![],
            vec![InboundTrack {
                receiver_id: 1,
                participant_id: 2,
                track_id: 1,
                paused: false,
                ssrc: 8020,
                rtx_ssrc: 0,
            }],
        )
        .await;

        let t0 = Instant::now();
        // Push 20ms packet first (before playout starts), then 40ms packet.
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 111, 0, 0, 8020, pkt20),
            &client,
            t0,
            0,
        );
        assert!(audio.rx_tracks.get(&8020).unwrap().var_jitter.is_none());
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0 + Duration::from_millis(20), 111, 1, 960, 8020, pkt40),
            &client,
            t0,
            20,
        );
        let vj = audio
            .rx_tracks
            .get(&8020)
            .unwrap()
            .var_jitter
            .as_ref()
            .expect("40ms packet must promote track to VarJitter");
        assert_eq!(
            vj.buf.len(),
            2,
            "queued 20ms packet must be transferred into VarJitter, not stranded"
        );
        assert_eq!(vj.buffered_samples(), 2880);

        // Render all 60 ms (3 x 20 ms frames) with zero loss.
        let mut played = 0;
        for tick in 0..3u64 {
            let out = audio.render_frame(40 + tick * 20);
            let energy: f32 = out.iter().map(|s| s * s).sum();
            assert!(energy.is_finite());
            played += 1;
        }
        let tr = audio.rx_tracks.get(&8020).unwrap();
        assert_eq!(played, 3);
        assert_eq!(tr.played_ms, 60);
        assert_eq!(tr.packets_lost, 0);
        assert_eq!(
            tr.var_jitter.as_ref().unwrap().next_ts,
            Some((1u64 << 32) + 2880)
        );
        audio.close_decoders();
        let _ = client.leave(None).await;
    });
}

#[test]
fn a6_var_jitter_trims_excess_duration_after_stall_and_reanchors_near_target() {
    let mut enc = OpusCodec::new(24_000).unwrap();
    let base20 = make_opus_packet(&mut enc);
    let mut pkt40 = Vec::with_capacity(1 + base20.len() * 2);
    pkt40.push((base20[0] & !0x03) | 0x01);
    pkt40.extend_from_slice(&base20[1..]);
    pkt40.extend_from_slice(&base20[1..]);
    assert_eq!(opus_packet_samples(&pkt40), Some(1920));

    let mut vj = VarJitter::new(1920);
    let mut dec = OpusCodec::new(24_000).unwrap();
    dec.open(42);
    let mut scratch = vec![0f32; MAX_OPUS_PACKET_SAMPLES];
    let mut out = vec![0f32; FRAME_SAMPLES];

    // Prime playout with first 2 packets (80 ms).
    for i in 0..2u64 {
        vj.push(
            VarPacket {
                ext_seq: i,
                timestamp: i * 1920,
                samples: 1920,
                payload: pkt40.clone(),
                dtx: false,
            },
            i * 40,
        );
    }
    assert!(matches!(
        vj.render_20ms(40, 42, &mut dec, &mut scratch, &mut out),
        VarPlayout::Played
    ));

    // Simulate a 1-second stall: 25 x 40 ms packets arrive without rendering.
    for i in 2..27u64 {
        vj.push(
            VarPacket {
                ext_seq: i,
                timestamp: i * 1920,
                samples: 1920,
                payload: pkt40.clone(),
                dtx: false,
            },
            1000,
        );
    }
    let max_expected_ms = (VAR_JITTER_MAX_BUFFERED_SAMPLES / (SAMPLE_RATE as usize / 1000)) as u32;
    assert!(
        vj.level_ms() <= max_expected_ms,
        "expected VarJitter to bound stall backlog (<={max_expected_ms} ms), got {} ms",
        vj.level_ms()
    );
    // Playout must have re-anchored forward past the stale stall packets.
    let anchored_ts = vj.next_ts.expect("next_ts must stay anchored");
    assert!(
        anchored_ts >= 17 * 1920,
        "expected re-anchor forward after stall, got ts={anchored_ts}"
    );

    // Resume arriving/rendering cleanly; crossing the cap re-anchors near target delay.
    for i in 27..30u64 {
        vj.push(
            VarPacket {
                ext_seq: i,
                timestamp: i * 1920,
                samples: 1920,
                payload: pkt40.clone(),
                dtx: false,
            },
            1000 + (i - 26) * 40,
        );
    }
    assert!(
        vj.level_ms() <= PlayoutDelay::DEFAULT.min_ms + 120,
        "expected re-anchor near target delay after crossing cap, got {} ms",
        vj.level_ms()
    );
    assert!(matches!(
        vj.render_20ms(1120, 42, &mut dec, &mut scratch, &mut out),
        VarPlayout::Played
    ));
}

#[test]
fn a7_apply_publication_propagates_explicit_dtx_false_and_true() {
    let dec = OpusCodec::new(24_000).unwrap();
    let mut audio = AudioPipeline::new(
        dec,
        0x7777,
        true,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    assert!(audio.codec.dtx_enabled());

    let pub_with_dtx = |dtx: bool| {
        vec![Track {
            track_id: 1,
            track_type: TrackType::Audio,
            muted: false,
            paused: false,
            encodings: vec![Encoding {
                codec: CodecId::Opus,
                payload_type: 111,
                dtx,
                ..Default::default()
            }],
            layers: vec![Layer {
                ssrc: 0x7777,
                ..Default::default()
            }],
        }]
    };

    audio.apply_publication(&pub_with_dtx(false));
    assert!(!audio.pub_dtx);
    assert!(
        !audio.codec.dtx_enabled(),
        "explicit dtx=false must disable encoder DTX"
    );

    audio.apply_publication(&pub_with_dtx(true));
    assert!(audio.pub_dtx);
    assert!(
        audio.codec.dtx_enabled(),
        "explicit dtx=true must re-enable encoder DTX"
    );
}

#[test]
fn hitless_handover_preserves_decoder_and_zero_plc_across_ssrc_change() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client("wss://sfu-a.example:4433", "default:hitless", conn.clone());
        let _srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu-a.example:4433",
            1,
            vec![Participant {
                participant_id: 2,
                user_id: "bob".into(),
                session_id: "bob-sess-1".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 7,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: 111,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: 0x1111,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            vec![InboundTrack {
                receiver_id: 1,
                participant_id: 2,
                track_id: 7,
                paused: false,
                ssrc: 0x1111,
                rtx_ssrc: 0,
            }],
        )
        .await;

        let t0 = Instant::now();
        let opus_pkt = make_opus_packet(&mut enc);
        for i in 0u16..3 {
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(i as u64 * 20),
                    111,
                    i,
                    i as u32 * FRAME_SAMPLES as u32,
                    0x1111,
                    opus_pkt.clone(),
                ),
                &client,
                t0,
                i as u64 * 20,
            );
        }
        assert_eq!(audio.rx_tracks.len(), 1);
        let epoch_before = audio.rx_tracks.get(&0x1111).unwrap().source_epoch;

        // Hitless handover to gen 2 on sfu-b: same remote session_id, new participant_id=9, new ssrc=0x2222.
        audio.on_hitless_handover(1, 2);
        let mut srv2 = conn.push("wss://sfu-b.example:4433");
        _srv.send(&SfuEvent::Migrate(Migrate {
            url: "wss://sfu-b.example:4433".into(),
            resume_token: b"res2".to_vec(),
            deadline_ms: 2000,
            reason: GoAwayReason::Rebalance,
        }));
        let _ = tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
            .await
            .expect("timed out waiting for resume Attach")
            .expect("mock server disconnected");
        attach_ok(
            &srv2,
            2,
            "self-s",
            b"res2",
            false,
            Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 42,
                    participant_id: 9,
                    track_id: 7,
                    paused: false,
                    ssrc: 0x2222,
                    rtx_ssrc: 0,
                }],
                removed_receiver_ids: vec![],
            }),
        );
        srv2.send(&SfuEvent::CallState(CallState {
            epoch: 2,
            version: 1,
            is_snapshot: true,
            participant_count: Some(ParticipantCount {
                total: 2,
                anonymous: 0,
            }),
            participants: vec![Participant {
                participant_id: 9,
                user_id: "bob".into(),
                session_id: "bob-sess-1".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 7,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: 111,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: 0x2222,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        }));
        let dl = Instant::now() + Duration::from_secs(2);
        while client.snapshot().epoch != 2 || client.snapshot().participants.is_empty() {
            assert!(Instant::now() < dl, "timed out waiting for sfu-b snapshot");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        // Overlapping duplicate frame 2 + new frames 3..5 on ssrc 0x2222 & gen 2.
        for i in 2u16..6 {
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    2,
                    t0 + Duration::from_millis(i as u64 * 20),
                    111,
                    i,
                    i as u32 * FRAME_SAMPLES as u32,
                    0x2222,
                    opus_pkt.clone(),
                ),
                &client,
                t0,
                i as u64 * 20,
            );
        }
        assert_eq!(
            audio.rx_tracks.len(),
            1,
            "must keep single logical track decoder"
        );
        let tr = audio.rx_tracks.get(&0x1111).unwrap();
        assert_eq!(
            tr.source_epoch, epoch_before,
            "source_epoch must remain unchanged across hitless handover"
        );

        // Interleave a late gen=1 draining packet AFTER sfu-b snapshot replaced sfu-a:
        // decoder must survive and active binding metadata must not rewind to pid=2.
        audio.ingest_rtp(
            InboundRtp::from_parts(
                1,
                t0 + Duration::from_millis(120),
                111,
                1,
                FRAME_SAMPLES as u32,
                0x1111,
                opus_pkt.clone(),
            ),
            &client,
            t0,
            120,
        );
        assert_eq!(audio.rx_tracks.len(), 1);
        let tr_after = audio.rx_tracks.get(&0x1111).unwrap();
        assert_eq!(tr_after.source_epoch, epoch_before);
        assert_eq!(
            tr_after.participant_id, 9,
            "late draining packet must not rewind participant_id"
        );
        assert_eq!(
            tr_after.receiver_id, 42,
            "late draining packet must not rewind receiver_id"
        );

        // Render the 5 compressed/aligned frames (6 packets compressed down toward
        // target_ms=40 yields < 6 full 20 ms slots without extra incoming packets).
        for tick in 0u64..5 {
            let _ = audio.render_frame(40 + tick * 20);
        }
        let tr = audio.rx_tracks.get(&0x1111).unwrap();
        assert_eq!(tr.concealed_ms, 0);
        assert_eq!(tr.underruns, 0);
        assert_eq!(tr.packets_lost, 0);
        let _ = client.leave(None).await;
    });
}

#[test]
fn reconcile_resets_decoder_on_different_session_same_track_id_and_draining_ignores_new_pause() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
        let conn = Arc::new(TunnelMockConnector::new("ws"));
        let mut cfg =
            SigClientConfig::new("wss://sfu-a.example:4433", "default:rebind", conn.clone());
        cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
        cfg.handover_overlap = Duration::from_millis(400);
        cfg.migrate_policy = Some(Arc::new(|_| true));
        let client = SigClient::new(cfg);
        let mut srv1 = conn.push("wss://sfu-a.example:4433");
        let c = client.clone();
        let join = tokio::spawn(async move { c.join().await });
        let _ = tokio::time::timeout(Duration::from_secs(2), srv1.req_rx.recv())
            .await
            .expect("timed out waiting for Attach")
            .expect("mock server disconnected");
        srv1.send_event(&SfuEvent::Attached(Attached {
            session_id: "self-s".into(),
            resume_token: b"res".to_vec(),
            resume_ttl_seconds: 60,
            self_participant_id: 1,
            epoch: 1,
            started_at_unix: 100,
            e2ee_enabled: false,
            session_update: Some(SessionUpdate {
                resume_token: b"res".to_vec(),
                resume_ttl_seconds: 60,
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 1,
                        participant_id: 2,
                        track_id: 7,
                        paused: false,
                        ssrc: 0x1111,
                        rtx_ssrc: 0,
                    }],
                    removed_receiver_ids: vec![],
                }),
                ..Default::default()
            }),
        }));
        srv1.send_event(&SfuEvent::CallState(CallState {
            epoch: 1,
            version: 1,
            is_snapshot: true,
            participant_count: Some(ParticipantCount {
                total: 2,
                anonymous: 0,
            }),
            participants: vec![Participant {
                participant_id: 2,
                user_id: "bob".into(),
                session_id: "bob-sess-1".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 7,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: 111,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: 0x1111,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        }));
        join.await.unwrap().unwrap();
        let dl = Instant::now() + Duration::from_secs(2);
        while client.snapshot().participants.len() != 1 {
            assert!(
                Instant::now() < dl,
                "timed out waiting for initial snapshot"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        let t0 = Instant::now();
        let opus_pkt = make_opus_packet(&mut enc);
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, 111, 1, 0, 0x1111, opus_pkt.clone()),
            &client,
            t0,
            0,
        );
        let bob_epoch = audio.rx_tracks.get(&0x1111).unwrap().source_epoch;

        // Move to gen=2 where receiver_id=1 is PAUSED for a different track;
        // draining gen=1 packet on 0x1111 must NOT be dropped as paused!
        let mut srv2 = conn.push("wss://sfu-b.example:4433");
        srv1.send_event(&SfuEvent::Migrate(Migrate {
            url: "wss://sfu-b.example:4433".into(),
            resume_token: b"res2".to_vec(),
            deadline_ms: 2000,
            reason: GoAwayReason::Rebalance,
        }));
        let _ = tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
            .await
            .unwrap()
            .unwrap();
        srv2.send_event(&SfuEvent::Attached(Attached {
            session_id: "self-s".into(),
            resume_token: b"res2".to_vec(),
            resume_ttl_seconds: 60,
            self_participant_id: 1,
            epoch: 2,
            started_at_unix: 100,
            e2ee_enabled: false,
            session_update: Some(SessionUpdate {
                resume_token: b"res2".to_vec(),
                resume_ttl_seconds: 60,
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 1,
                        participant_id: 3,
                        track_id: 7,
                        paused: true,
                        ssrc: 0x9999,
                        rtx_ssrc: 0,
                    }],
                    removed_receiver_ids: vec![],
                }),
                ..Default::default()
            }),
        }));
        let dl = Instant::now() + Duration::from_secs(2);
        while client.generation() != 2 {
            assert!(Instant::now() < dl);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(
            client.is_draining(),
            "media-capable tunnel handover must keep previous link draining"
        );
        audio.on_hitless_handover(1, 2);
        audio.ingest_rtp(
            InboundRtp::from_parts(
                1,
                t0 + Duration::from_millis(20),
                111,
                2,
                FRAME_SAMPLES as u32,
                0x1111,
                opus_pkt,
            ),
            &client,
            t0,
            20,
        );
        assert_eq!(
            audio
                .rx_tracks
                .get(&0x1111)
                .unwrap()
                .jitter
                .buffered_packet((1u64 << 32) + FRAME_SAMPLES as u64)
                .map(|p| p.ext_seq as u16),
            Some(2),
            "draining gen=1 packet must not be dropped by paused receiver_id=1 on new SFU"
        );

        // Reassign SSRC 0x1111 to Carol (different session_id, same track_id=7):
        // reconcile_inbound MUST reset the decoder and advance source_epoch.
        srv2.send_event(&SfuEvent::CallState(CallState {
            epoch: 2,
            version: 1,
            is_snapshot: true,
            participant_count: Some(ParticipantCount {
                total: 2,
                anonymous: 0,
            }),
            participants: vec![Participant {
                participant_id: 3,
                user_id: "carol".into(),
                session_id: "carol-sess-1".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 7,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: 111,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: 0x1111,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        }));
        srv2.send_event(&SfuEvent::SessionUpdate(SessionUpdate {
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 5,
                    participant_id: 3,
                    track_id: 7,
                    paused: false,
                    ssrc: 0x1111,
                    rtx_ssrc: 0,
                }],
                removed_receiver_ids: vec![],
            }),
            ..Default::default()
        }));
        let dl = Instant::now() + Duration::from_secs(2);
        while client.inbound_track(5).is_none() || client.snapshot().participants.is_empty() {
            assert!(Instant::now() < dl);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        audio.reconcile_inbound(&client, 40);
        let tr = audio.rx_tracks.get(&0x1111).unwrap();
        assert_ne!(
            tr.source_epoch, bob_epoch,
            "reassigning SSRC to a different session with same track_id must reset decoder"
        );
        assert_eq!(tr.session_key, "carol-sess-1");
        assert_eq!(tr.participant_id, 3);
        let _ = client.leave(None).await;
    });
}

#[test]
fn reconcile_preserves_decoder_while_draining_and_stale_ssrc_alias_isolates_speakers() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(TunnelMockConnector::new("ws"));
            let mut cfg =
                SigClientConfig::new("wss://sfu-a.example:4433", "default:alias", conn.clone());
            cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
            cfg.handover_overlap = Duration::from_millis(400);
            cfg.migrate_policy = Some(Arc::new(|_| true));
            let client = SigClient::new(cfg);
            let mut srv1 = conn.push("wss://sfu-a.example:4433");
            let c = client.clone();
            let join = tokio::spawn(async move { c.join().await });
            let _ = tokio::time::timeout(Duration::from_secs(2), srv1.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            srv1.send_event(&SfuEvent::Attached(Attached {
                session_id: "self-s".into(),
                resume_token: b"res".to_vec(),
                resume_ttl_seconds: 60,
                self_participant_id: 1,
                epoch: 1,
                started_at_unix: 100,
                e2ee_enabled: false,
                session_update: Some(SessionUpdate {
                    resume_token: b"res".to_vec(),
                    resume_ttl_seconds: 60,
                    inbound_tracks: Some(InboundTracks {
                        is_snapshot: true,
                        tracks: vec![InboundTrack {
                            receiver_id: 1,
                            participant_id: 2,
                            track_id: 7,
                            paused: false,
                            ssrc: 0x1111,
                            rtx_ssrc: 0,
                        }],
                        removed_receiver_ids: vec![],
                    }),
                    ..Default::default()
                }),
            }));
            srv1.send_event(&SfuEvent::CallState(CallState {
                epoch: 1,
                version: 1,
                is_snapshot: true,
                participant_count: Some(ParticipantCount {
                    total: 2,
                    anonymous: 0,
                }),
                participants: vec![Participant {
                    participant_id: 2,
                    user_id: "bob".into(),
                    session_id: "bob-sess-1".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 7,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 0x1111,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            join.await.unwrap().unwrap();
            let dl = Instant::now() + Duration::from_secs(2);
            while client.snapshot().participants.len() != 1 {
                assert!(Instant::now() < dl);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 0, 0, 0x1111, opus_pkt.clone()),
                &client,
                t0,
                0,
            );
            let bob_epoch = audio.rx_tracks.get(&0x1111).unwrap().source_epoch;

            // Handover to epoch=2 with NEW InboundTracks BEFORE CallState(epoch=2) lands:
            // reconcile_inbound MUST preserve Bob's decoder and enter draining handover mode.
            let mut srv2 = conn.push("wss://sfu-b.example:4433");
            srv1.send_event(&SfuEvent::Migrate(Migrate {
                url: "wss://sfu-b.example:4433".into(),
                resume_token: b"res2".to_vec(),
                deadline_ms: 2000,
                reason: GoAwayReason::Rebalance,
            }));
            let _ = tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            srv2.send_event(&SfuEvent::Attached(Attached {
                session_id: "self-s".into(),
                resume_token: b"res2".to_vec(),
                resume_ttl_seconds: 60,
                self_participant_id: 1,
                epoch: 2,
                started_at_unix: 100,
                e2ee_enabled: false,
                session_update: Some(SessionUpdate {
                    resume_token: b"res2".to_vec(),
                    resume_ttl_seconds: 60,
                    inbound_tracks: Some(InboundTracks {
                        is_snapshot: true,
                        tracks: vec![InboundTrack {
                            receiver_id: 42,
                            participant_id: 9,
                            track_id: 7,
                            paused: false,
                            ssrc: 0x2222,
                            rtx_ssrc: 0,
                        }],
                        removed_receiver_ids: vec![],
                    }),
                    ..Default::default()
                }),
            }));
            let dl = Instant::now() + Duration::from_secs(2);
            while client.generation() != 2 {
                assert!(Instant::now() < dl);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert!(client.is_draining());
            audio.reconcile_inbound(&client, 20);
            assert_eq!(audio.draining_gen, 1);
            assert_eq!(
                audio.rx_tracks.get(&0x1111).map(|t| t.source_epoch),
                Some(bob_epoch),
                "reconcile_inbound during draining before CallState(epoch=2) must preserve Bob's decoder"
            );

            // Seed stale alias 0x2222 -> 0x1111, then send Carol on 0x2222:
            // Bob's decoder at 0x1111 MUST survive untouched.
            audio.ssrc_alias.insert(0x2222, 0x1111);
            srv2.send_event(&SfuEvent::CallState(CallState {
                epoch: 2,
                version: 1,
                is_snapshot: true,
                participant_count: Some(ParticipantCount {
                    total: 2,
                    anonymous: 0,
                }),
                participants: vec![Participant {
                    participant_id: 9,
                    user_id: "carol".into(),
                    session_id: "carol-sess-1".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 7,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 0x2222,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            let dl = Instant::now() + Duration::from_secs(2);
            while client.snapshot().participants.is_empty() {
                assert!(Instant::now() < dl);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            audio.ingest_rtp(
                InboundRtp::from_parts(2, t0 + Duration::from_millis(40), 111, 0, 0, 0x2222, opus_pkt),
                &client,
                t0,
                40,
            );
            assert_eq!(audio.rx_tracks.get(&0x1111).unwrap().source_epoch, bob_epoch);
            assert_eq!(audio.rx_tracks.get(&0x1111).unwrap().session_key, "bob-sess-1");
            assert_eq!(audio.rx_tracks.get(&0x2222).unwrap().session_key, "carol-sess-1");
            assert!(!audio.ssrc_alias.contains_key(&0x2222));
            let _ = client.leave(None).await;
        });
}

#[test]
fn red_rtx_defaults_and_opt_out_advertise_expected_track() {
    let def = HostConfig::default();
    assert!(def.red);
    assert!(def.rtx);

    // Default on: Host advertises PT 63 (RED), PT 97 (RTX), and distinct rtx_ssrc != ssrc.
    let conn = Arc::new(MockConnector::new());
    let mut srv = conn.push("wss://sfu.example:4433");
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    assert_ne!(host.local_rtx_ssrc(), 0);
    assert_ne!(host.local_rtx_ssrc(), host.local_ssrc());
    host.join();
    let SfuRequest::Attach(att) = wait_req(&mut srv.req_rx) else {
        panic!("expected Attach");
    };
    let active = att.active_tracks.as_deref().unwrap();
    assert_eq!(
        active[0].encodings[0].red_payload_type,
        RED_PAYLOAD_TYPE as u32
    );
    assert_eq!(
        active[0].encodings[0].rtx_payload_type,
        RTX_PAYLOAD_TYPE as u32
    );
    assert_eq!(active[0].encodings[0].fmtp, OPUS_FMTP);
    assert_eq!(active[0].layers[0].ssrc, host.local_ssrc());
    assert_eq!(active[0].layers[0].rtx_ssrc, host.local_rtx_ssrc());
    host.close();

    // Explicit opt-out: advertises 0 for red/rtx PTs and rtx_ssrc.
    let conn2 = Arc::new(MockConnector::new());
    let mut srv2 = conn2.push("wss://sfu.example:4433");
    let mut off_cfg = test_cfg("wss://sfu.example:4433", Some("jwt"));
    off_cfg.red = false;
    off_cfg.rtx = false;
    let host2 = Host::new_with_connector(off_cfg, conn2).unwrap();
    assert_eq!(host2.local_rtx_ssrc(), 0);
    host2.join();
    let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
        panic!("expected Attach");
    };
    let active2 = att2.active_tracks.as_deref().unwrap();
    assert_eq!(active2[0].encodings[0].red_payload_type, 0);
    assert_eq!(active2[0].encodings[0].rtx_payload_type, 0);
    assert_eq!(active2[0].layers[0].rtx_ssrc, 0);
    host2.close();
}

#[test]
fn tx_quic_only_red_and_nack_triggers_rfc4588_rtx_retransmit() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let enc = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let is_quic = Arc::new(AtomicBool::new(false));
        let primary_ssrc = 0x1111_2222u32;
        let rtx_ssrc = 0x3333_4444u32;
        let mut audio = AudioPipeline::new(
            enc,
            primary_ssrc,
            true,
            blocked,
            Arc::new(AtomicU64::new(0)),
        );
        audio.configure_red_rtx(rtx_ssrc, true, true, Arc::clone(&is_quic));

        let conn = Arc::new(TunnelMockConnector::new("ws"));
        let mut cfg =
            SigClientConfig::new("wss://sfu.example:4433", "default:red-rtx", conn.clone());
        cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
        let client = SigClient::new(cfg);
        let mut srv = conn.push("wss://sfu.example:4433");
        let c = client.clone();
        let join = tokio::spawn(async move { c.join().await });
        let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
            .await
            .unwrap()
            .unwrap();
        attach_ok_tunnel(&srv, 9001);
        join.await.unwrap().unwrap();

        let tone: Vec<f32> = (0..FRAME_SAMPLES)
            .map(|i| (i as f32 * 0.08).sin() * 0.4)
            .collect();

        // Non-QUIC (WS/TCP): RED is skipped, plain Opus PT 111 is emitted.
        audio.capture_frame(&tone, &client, 1_000);
        audio.capture_frame(&tone, &client, 1_020);
        let raw0 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let raw1 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (f0, pkt0) = (raw0[0] as u64, &raw0[1..]);
        let (f1, pkt1) = (raw1[0] as u64, &raw1[1..]);
        assert_eq!((f0, f1), (media_signal::FLOW_RTP, media_signal::FLOW_RTP));
        let (pt0, seq0, ts0, ssrc0, _) = decode_rtp(pkt0).unwrap();
        let (pt1, seq1, _, ssrc1, _) = decode_rtp(pkt1).unwrap();
        assert_eq!((pt0, ssrc0), (OPUS_PT, primary_ssrc));
        assert_eq!((pt1, ssrc1), (OPUS_PT, primary_ssrc));
        assert_eq!(seq1, seq0.wrapping_add(1));
        assert_eq!(audio.tx_red_sent, 0);

        // Flip to QUIC transport with clean link: plain Opus PT 111 (adaptive RED depth 0).
        is_quic.store(true, Ordering::Release);
        audio.capture_frame(&tone, &client, 1_040);
        let raw2 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (f2, pkt2) = (raw2[0] as u64, &raw2[1..]);
        assert_eq!(f2, media_signal::FLOW_RTP);
        let (pt2, _, _, ssrc2, _) = decode_rtp(pkt2).unwrap();
        assert_eq!((pt2, ssrc2), (OPUS_PT, primary_ssrc));
        assert_eq!(audio.tx_red_sent, 0);

        // NACK targeting wrong SSRC is ignored.
        let mut wrong_nack = Vec::new();
        write_nack_compound(99, 0xdead_beef, &[seq0], &mut wrong_nack);
        audio.ingest_rtcp(1, &wrong_nack, &client, 1_060);
        assert_eq!(audio.tx_rtx_sent, 0);
        assert_eq!(audio.adaptive_red.depth(1_060), 0);

        // Single NACK targeting primary SSRC ramps RED to depth 1 and emits RTX.
        let rtx_seq_start = audio.rtx_seq;
        let mut nack1 = Vec::new();
        write_nack_compound(99, primary_ssrc, &[seq0], &mut nack1);
        audio.ingest_rtcp(1, &nack1, &client, 1_060);
        assert_eq!(audio.tx_rtx_sent, 1);

        let raw_r0 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (fr0, rtx0) = (raw_r0[0] as u64, &raw_r0[1..]);
        assert_eq!(fr0, media_signal::FLOW_RTP);
        let (h0, osn0, pay0) = unwrap_rtx(rtx0).unwrap();
        assert_eq!(h0.payload_type, RTX_PAYLOAD_TYPE);
        assert_eq!(h0.ssrc, rtx_ssrc);
        assert_eq!(h0.sequence, rtx_seq_start);
        assert_eq!(h0.timestamp, ts0);
        assert_eq!(osn0, seq0);
        assert_eq!(pay0, decode_rtp(pkt0).unwrap().4);

        // Next frame on QUIC now packs RED depth 1 (n-1 only).
        audio.capture_frame(&tone, &client, 1_060);
        let raw3 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let blocks1 = unpack_red(&raw3[1..]).expect("depth 1 must emit RED PT 63");
        assert_eq!(blocks1.header.payload_type, RED_PAYLOAD_TYPE);
        assert_eq!(blocks1.redundant_count, 1);
        assert_eq!(audio.tx_red_sent, 1);

        // Burst NACK of 3 unique unseen seqs (seq1, seq2, seq3) escalates RED to depth 3.
        let seq2 = seq1.wrapping_add(1);
        audio.capture_frame(&tone, &client, 1_080);
        let _ = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let mut nack = Vec::new();
        write_nack_compound(
            99,
            primary_ssrc,
            &[seq1, seq2, seq2.wrapping_add(1)],
            &mut nack,
        );
        audio.ingest_rtcp(1, &nack, &client, 1_100);
        assert_eq!(audio.tx_rtx_sent, 4);
        let _ = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let raw_r1 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (fr1, rtx1) = (raw_r1[0] as u64, &raw_r1[1..]);
        assert_eq!(fr1, media_signal::FLOW_RTP);
        let (h1, osn1, _) = unwrap_rtx(rtx1).unwrap();
        assert_eq!(h1.payload_type, RTX_PAYLOAD_TYPE);
        assert_eq!(h1.ssrc, rtx_ssrc);
        assert_eq!(osn1, seq2);

        audio.capture_frame(&tone, &client, 1_100);
        let raw4 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let blocks3 = unpack_red(&raw4[1..]).expect("depth 3 must pack 3 prior frames");
        assert_eq!(blocks3.redundant_count, 3);
        let red3: Vec<_> = blocks3.redundant_blocks().collect();
        assert_eq!(red3[0].0, 3);
        assert_eq!(red3[0].1.ts_offset, (3 * FRAME_SAMPLES) as u16);
        assert_eq!(red3[1].0, 2);
        assert_eq!(red3[1].1.ts_offset, (2 * FRAME_SAMPLES) as u16);
        assert_eq!(red3[2].0, 1);
        assert_eq!(red3[2].1.ts_offset, FRAME_SAMPLES as u16);

        // Independent tier decay: burst tiers expire at +4 s (depth 1), tier 1 at +6 s (plain Opus).
        // Seed one adjacent frame at 5_180 so the 4 s jump resets pause history before checking RED.
        audio.capture_frame(&tone, &client, 5_180);
        let _ = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        audio.capture_frame(&tone, &client, 5_200);
        let raw5 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unpack_red(&raw5[1..]).unwrap().redundant_count, 1);
        audio.capture_frame(&tone, &client, 7_200);
        let raw6 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decode_rtp(&raw6[1..]).unwrap().0, OPUS_PT);

        let _ = client.leave(None).await;
    });
}

#[test]
fn inbound_rtx_and_red_work_when_publish_false_and_config_disabled_without_resetting_primary() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let is_quic = Arc::new(AtomicBool::new(true));
        let mut audio = AudioPipeline::new(
            dec,
            5001,
            false, // publish_audio == false
            blocked,
            Arc::new(AtomicU64::new(0)),
        );
        audio.configure_red_rtx(0, false, false, Arc::clone(&is_quic));

        let conn = Arc::new(TunnelMockConnector::new("ws"));
        let mut cfg =
            SigClientConfig::new("wss://sfu.example:4433", "default:rx-rec", conn.clone());
        cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
        let client = SigClient::new(cfg);
        let mut srv = conn.push("wss://sfu.example:4433");
        let c = client.clone();
        let join = tokio::spawn(async move { c.join().await });
        let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
            .await
            .unwrap()
            .unwrap();

        let primary_ssrc = 2001u32;
        let rtx_ssrc = 2002u32;
        srv.send_event(&SfuEvent::Attached(Attached {
            session_id: "self-s".into(),
            resume_token: b"res".to_vec(),
            resume_ttl_seconds: 60,
            self_participant_id: 1,
            epoch: 1,
            started_at_unix: 100,
            e2ee_enabled: false,
            session_update: Some(SessionUpdate {
                resume_token: b"res".to_vec(),
                resume_ttl_seconds: 60,
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 10,
                        participant_id: 2,
                        track_id: 1,
                        paused: false,
                        ssrc: primary_ssrc,
                        rtx_ssrc,
                    }],
                    removed_receiver_ids: vec![],
                }),
                ..Default::default()
            }),
        }));
        srv.send_event(&SfuEvent::CallState(CallState {
            epoch: 1,
            version: 1,
            is_snapshot: true,
            participant_count: Some(ParticipantCount {
                total: 2,
                anonymous: 0,
            }),
            participants: vec![Participant {
                participant_id: 2,
                user_id: "peer".into(),
                session_id: "peer-s".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 1,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: OPUS_PT as u32,
                            rtx_payload_type: RTX_PAYLOAD_TYPE as u32,
                            red_payload_type: RED_PAYLOAD_TYPE as u32,
                            clock_rate: SAMPLE_RATE,
                            channels: 1,
                            dtx: true,
                            fmtp: String::new(),
                        }],
                        layers: vec![Layer {
                            ssrc: primary_ssrc,
                            rtx_ssrc,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        }));
        join.await.unwrap().unwrap();
        let end = Instant::now() + Duration::from_secs(2);
        while client.snapshot().participants.is_empty() && Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let t0 = Instant::now();
        let opus_pkt = make_opus_packet(&mut enc);

        // Receive primary seq 0, skip seq 1, receive primary seq 2.
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, OPUS_PT, 0, 0, primary_ssrc, opus_pkt.clone()),
            &client,
            t0,
            0,
        );
        let orig_epoch = audio.rx_tracks.get(&primary_ssrc).unwrap().source_epoch;
        // Receive seq 2 at t=40 (single-packet gap held off until t=55), then check NACK at t=60.
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, OPUS_PT, 2, 1920, primary_ssrc, opus_pkt.clone()),
            &client,
            t0,
            40,
        );
        {
            let local_ssrc = audio.active_pub_ssrc.load(Ordering::Relaxed);
            let tr = audio.rx_tracks.get_mut(&primary_ssrc).unwrap();
            let mut nack_buf = Vec::new();
            AudioPipeline::maybe_emit_nack(
                &mut nack_buf,
                local_ssrc,
                tr,
                primary_ssrc,
                (2, (1u64 << 32) + 1920),
                60,
                &client,
            );
        }

        // On QUIC, gap 0->2 must emit RTCP Generic NACK targeting primary_ssrc (never rtx_ssrc).
        let raw_rtcp = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (flow, rtcp_pkt) = (raw_rtcp[0] as u64, &raw_rtcp[1..]);
        assert_eq!(flow, media_signal::FLOW_RTCP);
        let mut nacked = Vec::new();
        for_each_nack(rtcp_pkt, |media, seq| nacked.push((media, seq)));
        assert_eq!(nacked, vec![(primary_ssrc, 1)]);

        // Deliver seq 1 via RFC 4588 RTX on rtx_ssrc: must NOT key rx_tracks by rtx_ssrc
        // and must NOT reset primary decoder's source_epoch.
        let mut rtx_wire = [0u8; 256];
        let rtx_len = pack_rtx_into(
            RTX_PAYLOAD_TYPE,
            false,
            500,
            960,
            rtx_ssrc,
            1,
            &opus_pkt,
            &mut rtx_wire,
        )
        .unwrap();
        audio.ingest_rtp(
            InboundRtp::from_wire(1, t0, rtx_wire[..rtx_len].to_vec()),
            &client,
            t0,
            50,
        );
        assert_eq!(audio.rx_tracks.len(), 1);
        assert!(!audio.rx_tracks.contains_key(&rtx_ssrc));
        let tr = audio.rx_tracks.get(&primary_ssrc).unwrap();
        assert_eq!(tr.source_epoch, orig_epoch);
        assert!(tr.jitter.has(960 + (1u64 << 32)));
        assert_eq!(audio.rx_rtx_recovered, 1);
        assert_eq!(tr.packets_recovered, 1);

        // Skip seq 3 and seq 4, deliver 2-block RED packet seq 5 containing (3, 4, 5).
        let mut red_wire = [0u8; 512];
        let red_len = pack_red_multi_into(
            RED_PAYLOAD_TYPE,
            OPUS_PT,
            false,
            5,
            4800,
            primary_ssrc,
            &[(2880, &opus_pkt), (3840, &opus_pkt)],
            &opus_pkt,
            &mut red_wire,
        )
        .unwrap();
        audio.ingest_rtp(
            InboundRtp::from_wire(1, t0, red_wire[..red_len].to_vec()),
            &client,
            t0,
            100,
        );
        let tr = audio.rx_tracks.get(&primary_ssrc).unwrap();
        assert!(tr.jitter.has(2880 + (1u64 << 32)));
        assert!(tr.jitter.has(3840 + (1u64 << 32)));
        assert!(tr.jitter.has(4800 + (1u64 << 32)));
        assert_eq!(audio.rx_red_recovered, 2);
        assert_eq!(tr.packets_recovered, 3);

        let _ = client.leave(None).await;
    });
}

#[test]
fn rtcp_rr_fraction_lost_adapts_opus_loss_hint_even_without_rtx() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let enc = OpusCodec::new(DEFAULT_BITRATE).unwrap();
        let primary_ssrc = 0x4444_5555u32;
        let mut audio = AudioPipeline::new(
            enc,
            primary_ssrc,
            true,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        audio.configure_red_rtx(0, true, false, Arc::new(AtomicBool::new(true)));
        assert_eq!(audio.codec.expected_loss_pct(), BASE_LOSS_HINT_PCT);

        let conn = Arc::new(TunnelMockConnector::new("ws"));
        let mut cfg =
            SigClientConfig::new("wss://sfu.example:4433", "default:rr-fec", conn.clone());
        cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
        let client = SigClient::new(cfg);
        let mut srv = conn.push("wss://sfu.example:4433");
        let c = client.clone();
        let join = tokio::spawn(async move { c.join().await });
        let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
            .await
            .unwrap()
            .unwrap();
        attach_ok_tunnel(&srv, 9001);
        join.await.unwrap().unwrap();

        // Build RTCP RR (PT=201, RC=1, len=7 -> 32 bytes) reporting 40% loss (102/256).
        let mut rr = Vec::with_capacity(32);
        rr.extend_from_slice(&[0x81, 201, 0, 7]);
        rr.extend_from_slice(&0x9999u32.to_be_bytes());
        rr.extend_from_slice(&primary_ssrc.to_be_bytes());
        rr.extend_from_slice(&[102, 0, 0, 5]);
        rr.extend_from_slice(&[0u8; 16]);
        // With RED active on QUIC, RR escalates AdaptiveRed and suppresses duplicate LBRR.
        audio.ingest_rtcp(1, &rr, &client, 1_000);
        assert_eq!(audio.adaptive_red.depth(1_000), 3);
        assert_eq!(audio.codec.expected_loss_pct(), 0);
        assert!(audio.loss_hint_pct > BASE_LOSS_HINT_PCT);

        // With RED off (e.g. non-QUIC fallback), RR fraction_lost drives Opus LBRR hint directly.
        audio.configure_red_rtx(0, false, false, Arc::new(AtomicBool::new(false)));
        audio.ingest_rtcp(1, &rr, &client, 1_020);
        assert!(
            audio.codec.expected_loss_pct() > BASE_LOSS_HINT_PCT,
            "expected RTCP RR fraction_lost to raise loss hint when RED is off, got {}",
            audio.codec.expected_loss_pct()
        );

        // Feed clean RR (0% loss) repeatedly: hint decays back to BASE_LOSS_HINT_PCT.
        rr[12] = 0;
        for i in 0..20 {
            audio.ingest_rtcp(1, &rr, &client, 1_100 + i * 20);
        }
        assert_eq!(audio.codec.expected_loss_pct(), BASE_LOSS_HINT_PCT);

        let _ = client.leave(None).await;
    });
}

#[test]
fn adaptive_jitter_floor_decays_after_clean_interval() {
    let dec = OpusCodec::new(DEFAULT_BITRATE).unwrap();
    let mut audio = AudioPipeline::new(
        dec,
        0x1234,
        false,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let mut tr = RxTrackState::new(1, 2, 3, 1, 0);
    tr.last_nack_ms = 1_000;
    tr.last_floor_decay_ms = 1_000;
    tr.active_floor_ms = 80;
    tr.jitter.set_floor_ms(80);
    audio.rx_tracks.insert(0x5555, tr);

    // Before 1s clean window: unchanged.
    audio.render_frame(1_500);
    assert_eq!(audio.rx_tracks[&0x5555].active_floor_ms, 80);

    // At 1s clean window: steps down 20 ms -> 60 ms.
    audio.render_frame(2_000);
    assert_eq!(audio.rx_tracks[&0x5555].active_floor_ms, 60);

    // Next 3 clean seconds decay to 0.
    audio.render_frame(3_000);
    audio.render_frame(4_000);
    audio.render_frame(5_000);
    assert_eq!(audio.rx_tracks[&0x5555].active_floor_ms, 0);
}

#[test]
fn maybe_emit_nack_prunes_stale_seqs_behind_playout() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let connector = Arc::new(MockConnector::new());
        let mut cfg = SigClientConfig::new("mock://sfu", "default:call", connector.clone());
        cfg.tokens = Some(Arc::new(StaticToken("jwt")));
        let client = SigClient::new(cfg);

        let mut tr = RxTrackState::new(1, 2, 3, 1, 0);
        tr.primary_ssrc = 0x1234_5678;
        // Push frames 0..3 and play through frame 2 so frames <= 2 are behind playout.
        for seq in 0u16..3 {
            let ts = (seq as u64) * (FRAME_SAMPLES as u64);
            tr.jitter.push(
                Packet {
                    ext_seq: seq as u64,
                    timestamp: ts,
                    payload: vec![0xf8, 0xff, 0xfe],
                    dtx: false,
                },
                (seq as u64) * 20,
            );
        }
        for t in 0u64..8 {
            let _ = tr.jitter.pop(t * 20);
        }
        // Record gap seq 1..2 (stale, behind playout) against ref (seq 3, ts 3*960).
        tr.nack.record(0, 0);
        tr.nack.record(3, 60);
        let mut nack_buf = Vec::new();
        // Advance +20 ms so the single-packet gap clears the 15 ms reorder wait and is pruned.
        AudioPipeline::maybe_emit_nack(
            &mut nack_buf,
            0xdead_beef,
            &mut tr,
            0x1234_5678,
            (3, 3 * (FRAME_SAMPLES as u64)),
            80,
            &client,
        );
        assert!(
            nack_buf.is_empty(),
            "stale seqs behind jb playout must be pruned"
        );
        let mut remaining = [0u16; NACK_MAX_BATCH];
        assert_eq!(tr.nack.collect_nacks(200, &mut remaining), 0);
    });
}

#[test]
fn maybe_emit_nack_emits_after_push_rx_frame_and_render_with_64bit_ext_ts() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let conn = Arc::new(TunnelMockConnector::new("ws"));
        let mut srv = conn.push("wss://sfu.example:4433");
        let mut cfg =
            SigClientConfig::new("wss://sfu.example:4433", "default:nack-64", conn.clone());
        cfg.tokens = Some(Arc::new(StaticToken("jwt")));
        let client = SigClient::new(cfg);
        let c2 = client.clone();
        let join = tokio::spawn(async move { c2.join().await });
        let req = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let SfuRequest::Attach(_) = req else {
            panic!("expected Attach");
        };
        attach_ok_tunnel(&srv, 9101);
        join.await.unwrap().unwrap();

        let dec = OpusCodec::new(DEFAULT_BITRATE).unwrap();
        let mut enc = OpusCodec::new(DEFAULT_BITRATE).unwrap();
        let opus_pkt = make_opus_packet(&mut enc);
        let mut audio = AudioPipeline::new(
            dec,
            0x1111,
            false,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let media_ssrc = 0x2222_3333u32;
        audio.codec.open(media_ssrc);
        let mut tr = RxTrackState::new(1, 2, 1, 1, 0);
        tr.primary_ssrc = media_ssrc;
        audio.rx_tracks.insert(media_ssrc, tr);

        // Push frames 0..3 incrementally and render so jitter.next_ts advances past
        // (1u64 << 32) while frame 3 remains ahead of playout.
        for seq in 0u16..3 {
            let tr = audio.rx_tracks.get_mut(&media_ssrc).unwrap();
            tr.nack.record(seq, (seq as u64) * 20);
            let _ = AudioPipeline::push_rx_frame(
                tr,
                seq,
                (seq as u32) * (FRAME_SAMPLES as u32),
                &opus_pkt,
                FRAME_SAMPLES,
                (seq as u64) * 20,
                RxFrameKind::Primary,
            );
            audio.render_frame((seq as u64) * 20);
        }
        let tr = audio.rx_tracks.get_mut(&media_ssrc).unwrap();
        assert!(
            tr.jitter.wants((1u64 << 32) + 3 * (FRAME_SAMPLES as u64)),
            "frame 3 must still be ahead of playout"
        );
        // Skip seq 3 and receive seq 4 -> gap must NOT be pruned against >= 2^32 next_ts.
        tr.nack.record(4, 60);
        let (_, ref_ext_ts) = AudioPipeline::push_rx_frame(
            tr,
            4,
            4 * (FRAME_SAMPLES as u32),
            &opus_pkt,
            FRAME_SAMPLES,
            60,
            RxFrameKind::Primary,
        );
        let mut nack_buf = Vec::new();
        // Advance +20 ms so the single-packet gap clears the 15 ms reorder holdoff.
        AudioPipeline::maybe_emit_nack(
            &mut nack_buf,
            0x1111,
            tr,
            media_ssrc,
            (4, ref_ext_ts),
            80,
            &client,
        );
        assert!(!nack_buf.is_empty(), "expected NACK compound packet");
        let mut nacked = Vec::new();
        for_each_nack(&nack_buf, |media, seq| nacked.push((media, seq)));
        assert_eq!(nacked, vec![(media_ssrc, 3)]);
        let _ = client.leave(None).await;
    });
}

#[test]
fn nack_targets_new_ssrc_after_handover_rebind() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let conn = Arc::new(TunnelMockConnector::new("ws"));
        let mut srv = conn.push("wss://sfu.example:4433");
        let mut cfg =
            SigClientConfig::new("wss://sfu.example:4433", "default:rebind", conn.clone());
        cfg.tokens = Some(Arc::new(StaticToken("jwt")));
        let client = SigClient::new(cfg);
        let c2 = client.clone();
        let join = tokio::spawn(async move { c2.join().await });
        let req = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let SfuRequest::Attach(_) = req else {
            panic!("expected Attach");
        };
        attach_ok_tunnel(&srv, 9102);
        join.await.unwrap().unwrap();

        let old_ssrc = 0xaaaa_1111u32;
        let new_ssrc = 0xbbbb_2222u32;
        srv.send_event(&SfuEvent::CallState(CallState {
            epoch: 1,
            version: 1,
            is_snapshot: true,
            participants: vec![Participant {
                participant_id: 2,
                user_id: "user-remote".into(),
                session_id: "sess-remote".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 1,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: OPUS_PT as u32,
                            clock_rate: SAMPLE_RATE,
                            channels: 1,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: old_ssrc,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        }));
        srv.send_event(&SfuEvent::SessionUpdate(SessionUpdate {
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 10,
                    participant_id: 2,
                    track_id: 1,
                    paused: false,
                    ssrc: old_ssrc,
                    rtx_ssrc: 0,
                }],
                ..Default::default()
            }),
            ..Default::default()
        }));
        let deadline = Instant::now() + Duration::from_secs(2);
        while (client.snapshot().participants.is_empty()
            || client.resolve_ssrc_media(old_ssrc, OPUS_PT).is_none())
            && Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(client.resolve_ssrc_media(old_ssrc, OPUS_PT).is_some());

        let dec = OpusCodec::new(DEFAULT_BITRATE).unwrap();
        let mut enc = OpusCodec::new(DEFAULT_BITRATE).unwrap();
        let opus_pkt = make_opus_packet(&mut enc);
        let mut audio = AudioPipeline::new(
            dec,
            0x9999,
            false,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        audio.transport_is_quic.store(true, Ordering::Release);
        let t0 = Instant::now();
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, OPUS_PT, 0, 0, old_ssrc, opus_pkt.clone()),
            &client,
            t0,
            0,
        );
        assert_eq!(audio.rx_tracks[&old_ssrc].primary_ssrc, old_ssrc);

        // Simulate handover: same logical track (sess-remote, track 1) moves to new_ssrc.
        srv.send_event(&SfuEvent::CallState(CallState {
            epoch: 2,
            version: 1,
            is_snapshot: true,
            participants: vec![Participant {
                participant_id: 3,
                user_id: "user-remote".into(),
                session_id: "sess-remote".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 1,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: OPUS_PT as u32,
                            clock_rate: SAMPLE_RATE,
                            channels: 1,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: new_ssrc,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        }));
        srv.send_event(&SfuEvent::SessionUpdate(SessionUpdate {
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 11,
                    participant_id: 3,
                    track_id: 1,
                    paused: false,
                    ssrc: new_ssrc,
                    rtx_ssrc: 0,
                }],
                ..Default::default()
            }),
            ..Default::default()
        }));
        let deadline = Instant::now() + Duration::from_secs(2);
        while (client.snapshot().epoch < 2
            || client.resolve_ssrc_media(new_ssrc, OPUS_PT).is_none())
            && Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(client.resolve_ssrc_media(new_ssrc, OPUS_PT).is_some());

        audio.reconcile_inbound(&client, 20);
        assert_eq!(audio.rx_tracks[&old_ssrc].primary_ssrc, new_ssrc);

        // Skip seq 1 on new_ssrc, deliver seq 2 then seq 3 -> NACK must target new_ssrc, not old_ssrc.
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, OPUS_PT, 2, 1920, new_ssrc, opus_pkt.clone()),
            &client,
            t0,
            40,
        );
        audio.ingest_rtp(
            InboundRtp::from_parts(1, t0, OPUS_PT, 3, 2880, new_ssrc, opus_pkt),
            &client,
            t0,
            60,
        );
        let raw_rtcp = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(raw_rtcp[0] as u64, media_signal::FLOW_RTCP);
        let mut nacked = Vec::new();
        for_each_nack(&raw_rtcp[1..], |media, seq| nacked.push((media, seq)));
        assert_eq!(nacked, vec![(new_ssrc, 1)]);
        let _ = client.leave(None).await;
    });
}

#[test]
fn start_muted_publishes_muted_true_and_toggle_republishes() {
    let conn = Arc::new(TunnelMockConnector::new("tcp"));
    let mut srv = conn.push("wss://sfu.example:4433");
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    host.set_muted(true);
    host.join();

    let first_pub = loop {
        match wait_req(&mut srv.req_rx) {
            SfuRequest::Publish(p) => break p.tracks,
            SfuRequest::Attach(a) => {
                attach_ok_tunnel(&srv, 9103);
                if let Some(tracks) = a.active_tracks {
                    if !tracks.is_empty() {
                        break tracks;
                    }
                }
            }
            _ => {}
        }
    };
    assert_eq!(first_pub.len(), 1);
    assert!(
        first_pub[0].muted,
        "startMuted=true must publish muted=true"
    );

    let _att = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

    // Toggling mute off must republish muted=false.
    host.set_muted(false);
    let second_pub = loop {
        if let SfuRequest::Publish(p) = wait_req(&mut srv.req_rx) {
            break p.tracks;
        }
    };
    assert_eq!(second_pub.len(), 1);
    assert!(!second_pub[0].muted, "unmute must republish muted=false");
    host.close();
}

#[test]
fn mute_toggle_during_explicit_publish_preserves_tracks_and_applies_mute() {
    let conn = Arc::new(TunnelMockConnector::new("tcp"));
    let mut srv = conn.push("wss://sfu.example:4433");
    let host =
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap();
    host.join();

    loop {
        if let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) {
            attach_ok_tunnel(&srv, 9104);
            break;
        }
    }
    let _att = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

    // Publish explicit tracks with a distinctive custom SSRC while toggling mute concurrently.
    let custom_ssrc = 0x55AA_1234u32;
    let pub_json = format!(
        r#"[{{"track_id":7,"track_type":"audio","muted":false,"encodings":[{{"codec":"opus","payload_type":111,"clock_rate":48000,"channels":1,"dtx":true}}],"layers":[{{"ssrc":{custom_ssrc}}}]}}]"#
    );
    host.publish_json(&pub_json).unwrap();
    host.set_muted(true);

    // Drain publishes until the server converges on the explicit track with muted=true.
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut last_tracks = Vec::new();
    while Instant::now() < deadline {
        match srv.req_rx.try_recv() {
            Ok(SfuRequest::Publish(p)) => {
                last_tracks = p.tracks;
                if last_tracks.len() == 1
                    && last_tracks[0].track_id == 7
                    && last_tracks[0]
                        .layers
                        .first()
                        .is_some_and(|l| l.ssrc == custom_ssrc)
                    && last_tracks[0].muted
                {
                    break;
                }
            }
            Ok(_) => {}
            Err(mpsc::error::TryRecvError::Empty) => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(mpsc::error::TryRecvError::Disconnected) => break,
        }
    }
    assert_eq!(last_tracks.len(), 1);
    assert_eq!(last_tracks[0].track_id, 7);
    assert_eq!(last_tracks[0].layers[0].ssrc, custom_ssrc);
    assert!(
        last_tracks[0].muted,
        "concurrent mute toggle must be applied to explicit publish tracks"
    );
    host.close();
}

#[test]
fn cross_host_migrate_blocked_by_default_and_opt_in_blocks_ws_downgrade() {
    // Default allow_cross_host_migrate = false blocks cross-host Migrate before dialing.
    let conn = Arc::new(MockConnector::new());
    let mut srv1 = conn.push("wss://sfu1.example:4433");
    let host = Host::new_with_connector(
        test_cfg("wss://sfu1.example:4433", Some("jwt")),
        conn.clone(),
    )
    .unwrap();
    host.join();
    let _ = wait_req(&mut srv1.req_rx);
    attach_ok(&srv1, 1, "self-1", b"r1", false, None);
    wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

    srv1.send(&SfuEvent::Migrate(Migrate {
        url: "wss://evil.example:4433".into(),
        resume_token: b"mig-blocked".to_vec(),
        deadline_ms: 500,
        reason: GoAwayReason::Rebalance,
    }));
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(conn.seen(), vec!["wss://sfu1.example:4433"]);
    host.close();

    // Opt-in allow_cross_host_migrate = true still rejects plaintext ws:// downgrades.
    let conn2 = Arc::new(MockConnector::new());
    let mut srv_a = conn2.push("wss://sfu1.example:4433");
    let mut cfg = test_cfg("wss://sfu1.example:4433", Some("jwt"));
    cfg.allow_cross_host_migrate = true;
    let host2 = Host::new_with_connector(cfg, conn2.clone()).unwrap();
    host2.join();
    let _ = wait_req(&mut srv_a.req_rx);
    attach_ok(&srv_a, 1, "self-2", b"r2", false, None);
    wait_event(&host2, Duration::from_secs(2), |v| v["type"] == "attached");

    srv_a.send(&SfuEvent::Migrate(Migrate {
        url: "ws://evil.example:4433".into(),
        resume_token: b"mig-ws".to_vec(),
        deadline_ms: 500,
        reason: GoAwayReason::Rebalance,
    }));
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(conn2.seen(), vec!["wss://sfu1.example:4433"]);
    host2.close();
}

#[test]
fn local_participant_mute_drops_rtp_evicts_decoder_and_survives_migration() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let conn = Arc::new(MockConnector::new());
        let client = test_sig_client(
            "wss://sfu1.example:4433",
            "default:local-mute",
            conn.clone(),
        );
        let bob_ssrc = 0x4444_1111u32;
        let srv = attach_inbound_and_state_async(
            &client,
            &conn,
            "wss://sfu1.example:4433",
            1,
            vec![Participant {
                participant_id: 2,
                user_id: "bob".into(),
                session_id: "sess-bob".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 1,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: OPUS_PT as u32,
                            clock_rate: SAMPLE_RATE,
                            channels: 1,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: bob_ssrc,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            vec![InboundTrack {
                receiver_id: 10,
                participant_id: 2,
                track_id: 1,
                paused: false,
                ssrc: bob_ssrc,
                rtx_ssrc: 0,
            }],
        )
        .await;

        let dec = OpusCodec::new(DEFAULT_BITRATE).unwrap();
        let mut enc = OpusCodec::new(DEFAULT_BITRATE).unwrap();
        let tone = (0..FRAME_SAMPLES)
            .map(|i| (i as f32 * 0.1).sin() * 0.5)
            .collect::<Vec<_>>();
        let mut pkt_buf = [0u8; 1276];
        let pkt_len = enc.encode(&tone, &mut pkt_buf).unwrap();
        let opus_pkt = pkt_buf[..pkt_len].to_vec();

        let mut audio = AudioPipeline::new(
            dec,
            0x9999,
            false,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let t0 = Instant::now();
        audio.reconcile_inbound(&client, 0);
        for i in 0..4u16 {
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(i as u64 * 20),
                    OPUS_PT,
                    i,
                    i as u32 * FRAME_SAMPLES as u32,
                    bob_ssrc,
                    opus_pkt.clone(),
                ),
                &client,
                t0,
                i as u64 * 20,
            );
        }
        assert!(audio.rx_tracks.contains_key(&bob_ssrc));

        // Mute locally: evicts decoder state immediately and renders silence.
        audio.set_participant_muted("sess-bob", true);
        assert!(!audio.rx_tracks.contains_key(&bob_ssrc));
        let muted_out = audio.render_frame(120);
        assert!(muted_out.iter().all(|&s| s == 0.0));

        // Further RTP packets for muted session are dropped before decoder allocation.
        for i in 4..8u16 {
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(i as u64 * 20),
                    OPUS_PT,
                    i,
                    i as u32 * FRAME_SAMPLES as u32,
                    bob_ssrc,
                    opus_pkt.clone(),
                ),
                &client,
                t0,
                i as u64 * 20,
            );
        }
        assert!(!audio.rx_tracks.contains_key(&bob_ssrc));

        // Survives generation change (migration) with new participant_id / SSRC.
        audio.on_generation_changed(2);
        let bob_ssrc_new = 0x5555_2222u32;
        srv.send(&SfuEvent::Attached(Attached {
            session_id: "self-s".into(),
            resume_token: b"r2".to_vec(),
            self_participant_id: 1,
            epoch: 2,
            session_update: Some(SessionUpdate {
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 20,
                        participant_id: 7,
                        track_id: 1,
                        paused: false,
                        ssrc: bob_ssrc_new,
                        rtx_ssrc: 0,
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }));
        srv.send(&SfuEvent::CallState(CallState {
            epoch: 2,
            version: 1,
            is_snapshot: true,
            participants: vec![Participant {
                participant_id: 7,
                user_id: "bob".into(),
                session_id: "sess-bob".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 1,
                        track_type: TrackType::Audio,
                        encodings: vec![Encoding {
                            codec: CodecId::Opus,
                            payload_type: OPUS_PT as u32,
                            clock_rate: SAMPLE_RATE,
                            channels: 1,
                            ..Default::default()
                        }],
                        layers: vec![Layer {
                            ssrc: bob_ssrc_new,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        }));
        let dl = Instant::now() + Duration::from_secs(2);
        while client.resolve_ssrc_media(bob_ssrc_new, OPUS_PT).is_none() && Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        audio.reconcile_inbound(&client, 200);
        audio.ingest_rtp(
            InboundRtp::from_parts(
                2,
                t0 + Duration::from_millis(200),
                OPUS_PT,
                1,
                4800,
                bob_ssrc_new,
                opus_pkt.clone(),
            ),
            &client,
            t0,
            200,
        );
        assert!(
            !audio.rx_tracks.contains_key(&bob_ssrc_new),
            "local mute must survive migration and drop new SSRC"
        );

        // Unmute restores decoding.
        audio.set_participant_muted("sess-bob", false);
        audio.ingest_rtp(
            InboundRtp::from_parts(
                2,
                t0 + Duration::from_millis(220),
                OPUS_PT,
                2,
                5760,
                bob_ssrc_new,
                opus_pkt,
            ),
            &client,
            t0,
            220,
        );
        assert!(audio.rx_tracks.contains_key(&bob_ssrc_new));
        drop(srv);
    });
}

#[test]
fn bwe_couples_red_depth_with_opus_bitrate_and_records_sr_on_listener() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let conn = Arc::new(TunnelMockConnector::new("ws"));
        let mut cfg = SigClientConfig::new("wss://sfu.example:4433", "default:bwe", conn.clone());
        cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
        let client = SigClient::new(cfg);
        let mut srv = conn.push("wss://sfu.example:4433");
        let c = client.clone();
        let join = tokio::spawn(async move { c.join().await });
        let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
            .await
            .unwrap()
            .unwrap();
        attach_ok_tunnel(&srv, 9001);
        join.await.unwrap().unwrap();

        // Listener-only AudioPipeline (publish_audio = false) must still record inbound SR.
        let mut listener = AudioPipeline::new(
            OpusCodec::new(32_000).unwrap(),
            2001,
            false,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let mut st = RxTrackState::new(9, 2, 1, 1, 100);
        st.primary_ssrc = 0x4444;
        st.source_stats = Some(SourceStats::new(1));
        listener.rx_tracks.insert(0x4444, st);

        let ntp = ntp_from_monotonic_ms(5_000);
        let mut sr = Vec::new();
        write_sender_report(0x4444, ntp, 48_000, 10, 800, &mut sr);
        listener.ingest_rtcp(1, &sr, &client, 5_040);
        let ss = listener.rx_tracks[&0x4444].source_stats.as_ref().unwrap();
        assert_eq!(ss.last_sr_middle, ((ntp >> 16) & 0xffff_ffff) as u32);
        assert_eq!(ss.last_sr_arrival_ms, Some(5_040));

        // Publisher AudioPipeline couples RED-2 with lower Opus bitrate (~20 kbps).
        let mut pub_audio = AudioPipeline::new(
            OpusCodec::new(32_000).unwrap(),
            1001,
            true,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let quic = Arc::new(AtomicBool::new(true));
        pub_audio.configure_red_rtx(1002, true, true, quic);
        pub_audio.adaptive_red.on_nack(2, 1_000);
        let pcm: Vec<f32> = (0..FRAME_SAMPLES)
            .map(|i| 0.3 * (2.0 * std::f32::consts::PI * 220.0 * i as f32 / 48_000.0).sin())
            .collect();
        pub_audio.capture_frame(&pcm, &client, 1_020);
        assert_eq!(pub_audio.applied_bitrate_bps, 20_000);
        assert_eq!(pub_audio.codec.bitrate_bps(), 20_000);
        assert_eq!(pub_audio.applied_loss_hint_pct, 0);
        drop(srv);
    });
}

#[test]
fn playout_lost_does_not_arm_post_plc_merge() {
    let mut audio = AudioPipeline::new(
        OpusCodec::new(32_000).unwrap(),
        1001,
        false,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let ssrc = 0x7777;
    audio.codec.open(ssrc);
    let pcm: Vec<f32> = (0..FRAME_SAMPLES)
        .map(|i| 0.3 * (2.0 * std::f32::consts::PI * 220.0 * i as f32 / 48_000.0).sin())
        .collect();
    let mut enc = vec![0u8; 1276];
    let n = audio.codec.encode(&pcm, &mut enc).unwrap();
    let frame = enc[..n].to_vec();

    let mut tr = RxTrackState::new(1, 2, 1, 1, 0);
    tr.primary_ssrc = ssrc;
    // Prime frames 0 and 1, skip frame 2 (Lost without LBRR), push frame 3.
    tr.jitter.push(
        Packet {
            ext_seq: 0,
            timestamp: 0,
            payload: frame.clone(),
            dtx: false,
        },
        0,
    );
    tr.jitter.push(
        Packet {
            ext_seq: 1,
            timestamp: FRAME_SAMPLES as u64,
            payload: frame.clone(),
            dtx: false,
        },
        20,
    );
    tr.jitter.push(
        Packet {
            ext_seq: 3,
            timestamp: 3 * FRAME_SAMPLES as u64,
            payload: frame,
            dtx: false,
        },
        60,
    );
    audio.rx_tracks.insert(ssrc, tr);
    let _ = audio.render_frame(40);
    let _ = audio.render_frame(60);
    let plc = audio.render_frame(80).to_vec(); // lost slot 2 -> PLC
    let next = audio.render_frame(100).to_vec(); // real slot 3
    let max_boundary_step = (next[0] - plc[FRAME_SAMPLES - 1]).abs();
    assert!(
        max_boundary_step <= 0.15,
        "expected smooth PLC-to-frame transition, step={max_boundary_step}"
    );
}

#[test]
fn ordered_hold_recovery_does_not_rewind_or_step() {
    let mut audio = AudioPipeline::new(
        OpusCodec::new(32_000).unwrap(),
        2001,
        false,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let ssrc = 0x8888;
    audio.codec.open(ssrc);
    let mut frames = Vec::new();
    let mut enc = vec![0u8; 1276];
    for idx in 0..8usize {
        let start = idx * FRAME_SAMPLES;
        let pcm: Vec<f32> = (0..FRAME_SAMPLES)
            .map(|i| {
                let t = (start + i) as f32 / 48_000.0;
                0.2 * (std::f32::consts::TAU * 150.0 * t).sin()
                    + 0.15 * (std::f32::consts::TAU * 230.0 * t).sin()
            })
            .collect();
        let n = audio.codec.encode(&pcm, &mut enc).unwrap();
        frames.push(enc[..n].to_vec());
    }

    let mut tr = RxTrackState::new(1, 2, 1, 1, 0);
    tr.primary_ssrc = ssrc;
    tr.jitter = media_base::jitter::JitterBuffer::new(media_base::jitter::JitterConfig {
        catchup: true,
        max_delay_ms: 260,
        ..media_base::jitter::JitterConfig::default()
    });
    for (i, payload) in frames.iter().take(4).enumerate() {
        tr.jitter.push(
            Packet {
                ext_seq: i as u64,
                timestamp: (i * FRAME_SAMPLES) as u64,
                payload: payload.clone(),
                dtx: false,
            },
            i as u64 * 20,
        );
    }
    audio.rx_tracks.insert(ssrc, tr);

    let mut out = Vec::new();
    for t in [40, 60, 80, 100] {
        out.extend_from_slice(audio.render_frame(t));
    }
    // Stall for one tick (Hold runs PLC), then deliver the delayed frames.
    out.extend_from_slice(audio.render_frame(120));
    let hold_end = out.len();
    for (offset, payload) in frames.iter().skip(4).enumerate() {
        let seq = 4 + offset;
        audio.rx_tracks.get_mut(&ssrc).unwrap().jitter.push(
            Packet {
                ext_seq: seq as u64,
                timestamp: (seq * FRAME_SAMPLES) as u64,
                payload: payload.clone(),
                dtx: false,
            },
            140,
        );
    }
    out.extend_from_slice(audio.render_frame(140));
    out.extend_from_slice(audio.render_frame(160));

    let max_step = out[hold_end - 8..hold_end + 8]
        .windows(2)
        .map(|w| (w[1] - w[0]).abs())
        .fold(0.0f32, f32::max);
    assert!(
        max_step <= 0.15,
        "expected smooth Hold-to-frame transition without rewind step, max_step={max_step}"
    );
    // Ensure the first 60 samples after Hold do not duplicate the tail 240 samples earlier.
    let prev = &out[hold_end - 240..hold_end - 180];
    let after = &out[hold_end..hold_end + 60];
    let exact_rewind_diff: f32 = prev
        .iter()
        .zip(after)
        .map(|(a, b)| (a - b).abs())
        .sum::<f32>()
        / 60.0;
    assert!(
        exact_rewind_diff > 0.01,
        "output duplicated 240-sample concealed tail after Hold (mean diff={exact_rewind_diff})"
    );
}

#[test]
fn software_aec_attenuates_delayed_echo_and_toggles_cleanly() {
    let mut audio = AudioPipeline::new(
        OpusCodec::new(32_000).unwrap(),
        2002,
        true,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    assert!(audio.software_aec.is_none());
    audio.set_software_aec(true, 40);
    assert!(audio.software_aec.is_some());
    assert_eq!(audio.software_aec.as_ref().unwrap().stream_delay_ms(), 40);

    let total_frames = 100;
    let delay_samples = 40 * 48;
    let mut rng = 0x55AA_1234u32;
    let mut far = vec![0.0f32; total_frames * FRAME_SAMPLES];
    let mut lp = 0.0f32;
    for (i, s) in far.iter_mut().enumerate() {
        rng ^= rng << 13;
        rng ^= rng >> 17;
        rng ^= rng << 5;
        let raw = ((rng as f32) / (u32::MAX as f32)) * 2.0 - 1.0;
        lp += 0.2 * (raw - lp);
        let t = i as f32 / 48_000.0;
        let env = (0.5 + 0.5 * (std::f32::consts::TAU * 3.0 * t).sin()).powf(1.5);
        *s = lp * env * 0.5;
    }

    let mut raw_sq = 0.0f64;
    let mut out_sq = 0.0f64;
    let mut cap = [0.0f32; FRAME_SAMPLES];
    for frame in 0..total_frames {
        let start = frame * FRAME_SAMPLES;
        let render = &far[start..start + FRAME_SAMPLES];
        for (i, c) in cap.iter_mut().enumerate() {
            let idx = start + i;
            *c = if idx >= delay_samples {
                far[idx - delay_samples] * 0.6
            } else {
                0.0
            };
        }
        let raw = cap;
        let aec = audio.software_aec.as_mut().unwrap();
        aec.analyze_render_20ms(render);
        aec.process_capture_20ms(&mut cap);
        if frame >= 60 {
            raw_sq += raw
                .iter()
                .map(|&x| f64::from(x) * f64::from(x))
                .sum::<f64>();
            out_sq += cap
                .iter()
                .map(|&x| f64::from(x) * f64::from(x))
                .sum::<f64>();
        }
    }
    let atten_db = 10.0 * (raw_sq / out_sq.max(1e-12)).log10();
    assert!(
        atten_db >= 15.0,
        "expected >= 15 dB attenuation via AudioPipeline software AEC, got {atten_db:.2} dB"
    );

    audio.set_software_aec(false, 0);
    assert!(audio.software_aec.is_none());
}

#[test]
fn pull_render_10ms_cadence_refills_without_short_reads() {
    let (mut prod, cons) = rtrb::RingBuffer::<f32>::new(RING);
    let mut audio = AudioPipeline::new(
        OpusCodec::new(32_000).unwrap(),
        2003,
        false,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let notify = Arc::new(Notify::new());
    let render = Endpoint::new(cons);
    refill_render(&mut audio, &mut prod, 0);
    assert_eq!(RING - prod.slots(), FRAME_SAMPLES);

    let mut out = [0.0f32; FRAME_SAMPLES / 2];
    let mut wake_count = 0usize;
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for i in 0..10u64 {
        let n = pull_render_from_ring(&render, &notify, &mut out);
        assert_eq!(n, out.len(), "short read at 10 ms callback {i}");
        let woke = {
            let fut = std::pin::pin!(notify.notified());
            std::future::Future::poll(fut, &mut cx).is_ready()
        };
        if i == 0 {
            assert!(
                woke,
                "pull_render must notify when ring drops to RENDER_AHEAD ({RENDER_AHEAD})"
            );
            refill_render(&mut audio, &mut prod, 10);
            assert_eq!(
                RING - prod.slots(),
                FRAME_SAMPLES + RENDER_AHEAD,
                "refill_render must top up when buffered == RENDER_AHEAD"
            );
            wake_count += 1;
            continue;
        }
        if woke {
            wake_count += 1;
            refill_render(&mut audio, &mut prod, (i + 1) * 10);
        }
    }
    assert!(
        wake_count >= 5,
        "expected refill wake at 10 ms boundary, got {wake_count}"
    );
}

#[test]
fn event_queue_bounds_all_critical_events() {
    let q = EventQueue::new();
    for i in 0..(MAX_RELIABLE_EVENTS + 50) {
        q.push_reliable(EventPriority::Critical, format!(r#"{{"i":{i}}}"#));
    }
    let g = q.inner.lock().unwrap();
    assert_eq!(g.reliable.len(), MAX_RELIABLE_EVENTS);
    assert!(g.reliable.front().unwrap().1.contains(r#""i":50"#));
    assert!(g.resync_notice_needed);
    assert_eq!(g.critical_dropped, 50);
    drop(g);
    for _ in 0..MAX_RELIABLE_EVENTS {
        assert!(q.poll(Duration::from_millis(10)).is_some());
    }
    let overflow = q.poll(Duration::from_millis(10)).unwrap();
    assert!(overflow.contains(r#""code":"event_overflow""#));
    assert!(overflow.contains("50 critical"));
}

#[test]
fn event_queue_evicts_replaceable_before_critical() {
    let q = EventQueue::new();
    q.push_reliable(EventPriority::Critical, r#"{"type":"attached"}"#.into());
    for i in 0..(MAX_RELIABLE_EVENTS - 1) {
        q.push_reliable(
            EventPriority::Replaceable,
            format!(r#"{{"type":"state_changed","i":{i}}}"#),
        );
    }
    // Critical event must evict oldest replaceable entry, preserving attached.
    q.push_reliable(
        EventPriority::Critical,
        r#"{"type":"grants_changed"}"#.into(),
    );
    let g = q.inner.lock().unwrap();
    assert_eq!(g.reliable.len(), MAX_RELIABLE_EVENTS);
    assert_eq!(g.critical_dropped, 0);
    assert!(g.reliable.front().unwrap().1.contains(r#""attached""#));
    assert!(g.reliable.back().unwrap().1.contains(r#""grants_changed""#));
}

#[test]
fn event_queue_does_not_evict_critical_for_replaceable() {
    let q = EventQueue::new();
    for i in 0..MAX_RELIABLE_EVENTS {
        q.push_reliable(EventPriority::Critical, format!(r#"{{"i":{i}}}"#));
    }
    q.push_reliable(
        EventPriority::Replaceable,
        r#"{"type":"state_changed","to":"reconnecting"}"#.into(),
    );
    let g = q.inner.lock().unwrap();
    assert_eq!(g.reliable.len(), MAX_RELIABLE_EVENTS);
    assert_eq!(g.critical_dropped, 0);
    assert!(g.reliable.front().unwrap().1.contains(r#""i":0"#));
    assert!(g.resync_notice_needed);
}

#[test]
fn update_muted_set_reports_false_at_cap_and_true_for_existing() {
    let set = Mutex::new(HashSet::new());
    let has_any = AtomicBool::new(false);
    for i in 0..media_signal::state::MAX_TRACKED_PARTICIPANTS {
        assert!(update_muted_set(&set, &has_any, &format!("s{i}"), true));
    }
    assert!(!update_muted_set(&set, &has_any, "overflow-session", true));
    assert!(update_muted_set(&set, &has_any, "s0", true));
    assert!(update_muted_set(&set, &has_any, "s0", false));
    assert!(update_muted_set(&set, &has_any, "overflow-session", true));
}

#[test]
fn control_overflow_emits_single_terminal_event() {
    let (tx, _rx) = mpsc::channel(1);
    let overflow_once = AtomicBool::new(false);
    let closed_once = Arc::new(AtomicBool::new(false));
    let events = EventQueue::new();
    let shutdown = Arc::new(Notify::new());

    tx.try_send(Ctl::Mute(false)).unwrap();
    enqueue_ctl(
        &tx,
        &overflow_once,
        &closed_once,
        &events,
        &shutdown,
        Ctl::Mute(true),
    );
    enqueue_ctl(
        &tx,
        &overflow_once,
        &closed_once,
        &events,
        &shutdown,
        Ctl::Join,
    );

    let listener = HostListener {
        events: Arc::clone(&events),
        shutdown: Arc::clone(&shutdown),
        media_blocked: Arc::new(AtomicBool::new(false)),
        transport_is_quic: Arc::new(AtomicBool::new(false)),
        inbound_dirty: Arc::new(AtomicBool::new(false)),
        inbound_auth_gen: Arc::new(AtomicU64::new(0)),
        has_snapshot: Arc::new(AtomicBool::new(false)),
        last_epoch: AtomicU32::new(0),
        last_generation: AtomicU32::new(0),
        last_session: Mutex::new(String::new()),
        self_participant_id: Arc::new(AtomicU32::new(0)),
        self_session_id: Arc::new(Mutex::new(String::new())),
        participant_identities: Arc::new(Mutex::new(ParticipantIdentityCache::default())),
        closed_once: Arc::clone(&closed_once),
    };
    listener.on_closed(CloseCode::Leave);

    let mut got = Vec::new();
    while let Some(ev) = events.poll(Duration::from_millis(5)) {
        got.push(ev);
    }
    assert_eq!(got.len(), 2, "expected single error + closed, got {got:?}");
    assert!(got[0].contains(r#""code":"control_overflow""#));
    assert!(got[0].contains(r#""type":"error""#));
    assert!(got[1].contains(r#""type":"closed""#));
    assert!(got[1].contains(r#""code":"control_overflow""#));
}

#[test]
fn set_muted_serializes_capture_flag_and_ctl_order() {
    let conn = Arc::new(MockConnector::new());
    let _srv = conn.push("wss://sfu.example:4433");
    let host = Arc::new(
        Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn).unwrap(),
    );
    let mut handles = Vec::new();
    for tid in 0..8 {
        let h = Arc::clone(&host);
        handles.push(std::thread::spawn(move || {
            for i in 0..20 {
                h.set_muted(((tid + i) & 1) == 0);
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    host.set_muted(true);
    let pcm = vec![0.5f32; FRAME_SAMPLES];
    assert_eq!(host.push_capture(&pcm), FRAME_SAMPLES);
    assert!(host.capture_muted.load(Ordering::Acquire));
    host.set_muted(false);
    assert!(!host.capture_muted.load(Ordering::Acquire));
    host.close();
}

#[test]
fn default_audio_track_propagates_dtx_flag() {
    let dtx_off = default_audio_track(100, 101, true, true, false, false);
    assert!(!dtx_off.encodings[0].dtx);
    let dtx_on = default_audio_track(100, 101, true, true, true, false);
    assert!(dtx_on.encodings[0].dtx);
}

#[test]
fn host_config_defaults_dtx_and_max_retries() {
    let cfg = HostConfig::default();
    assert!(cfg.dtx);
    assert_eq!(cfg.max_retries, 0);
}

#[test]
fn event_queue_coalesces_audio_levels_without_evicting_reliable_events() {
    use media_base::level::TrackAudioLevel;
    let q = EventQueue::new();
    for i in 0..MAX_RELIABLE_EVENTS {
        q.push_reliable(
            EventPriority::Critical,
            json!({ "type": "custom_event", "name": format!("e{i}"), "data_b64": "" }).to_string(),
        );
    }
    let zero_a = TrackAudioLevel {
        participant_id: 2,
        track_id: 1,
        ssrc: 20,
        level: 0.0,
        dbov: 127,
        is_speaking: false,
        is_local: false,
        from_extension: false,
    };
    let speak_b = TrackAudioLevel {
        participant_id: 3,
        track_id: 1,
        ssrc: 30,
        level: 0.9,
        dbov: 6,
        is_speaking: true,
        is_local: false,
        from_extension: true,
    };
    let speak_b_updated = TrackAudioLevel {
        level: 0.7,
        dbov: 18,
        ..speak_b
    };
    q.push_audio_levels(&[zero_a], 1);
    q.push_audio_levels(&[speak_b], 1);
    q.push_audio_levels(&[speak_b_updated], 1);

    let mut reliable_count = 0;
    let mut last_levels = None;
    while let Some(ev) = q.poll(Duration::from_millis(1)) {
        if ev.contains(r#""type":"audio_levels""#) {
            last_levels = Some(ev);
        } else {
            reliable_count += 1;
        }
    }
    assert_eq!(reliable_count, MAX_RELIABLE_EVENTS);
    let parsed: Value = serde_json::from_str(&last_levels.unwrap()).unwrap();
    let arr = parsed["levels"].as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert!(arr
        .iter()
        .any(|e| e["participant_id"] == 2 && e["level"] == 0.0 && e["is_speaking"] == false));
    assert!(arr
        .iter()
        .any(|e| e["participant_id"] == 3 && e["level"].as_f64().unwrap() > 0.65));
    // Double-buffered drain retains capacity across consecutive push+poll cycles.
    assert!(
        q.inner.lock().unwrap().pending_audio_levels.capacity()
            >= media_base::engine::MAX_AUDIO_LEVEL_ENTRIES
    );
    q.push_audio_levels(&[speak_b_updated], 1);
    let second = q.poll(Duration::from_millis(1)).unwrap();
    assert!(second.contains(r#""type":"audio_levels""#));
    assert!(
        q.inner.lock().unwrap().pending_audio_levels.capacity()
            >= media_base::engine::MAX_AUDIO_LEVEL_ENTRIES
    );

    q.push_audio_levels(&[zero_a], 1);
    q.close();
    assert!(q.poll(Duration::from_millis(1)).is_none());
}

#[test]
fn audio_pipeline_emits_enriched_local_and_remote_audio_levels() {
    let events = EventQueue::new();
    let self_pid = Arc::new(AtomicU32::new(7));
    let self_sid = Arc::new(Mutex::new("sess-local".to_owned()));
    let identities = Arc::new(Mutex::new(ParticipantIdentityCache::default()));
    let mut audio = AudioPipeline::new(
        OpusCodec::new(32_000).unwrap(),
        0x1111,
        true,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    audio.engine.set_audio_level_interval_ms(100);
    let mut scratch = Vec::with_capacity(media_base::engine::MAX_AUDIO_LEVEL_ENTRIES);
    let conn = Arc::new(MockConnector::new());
    let mut sig_cfg = SigClientConfig::new("wss://sfu.example:4433", "default:lvl", conn);
    sig_cfg.codecs = vec![CodecId::Opus];
    let client = SigClient::new(sig_cfg);

    let loud = vec![0.5f32; FRAME_SAMPLES];
    audio.engine.encode_frame(&loud, false, None, 100, |_| true);
    audio.maybe_emit_audio_levels(100, &events, &mut scratch);
    let raw = events
        .poll_with_levels(Duration::from_millis(1), |levels, pub_track_id| {
            format_audio_levels_json(
                levels,
                pub_track_id,
                &client,
                &self_pid,
                &self_sid,
                &identities,
            )
        })
        .expect("levels event");
    let v: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["type"], "audio_levels");
    let levels = v["levels"].as_array().unwrap();
    assert_eq!(levels.len(), 1);
    assert_eq!(levels[0]["is_local"], true);
    assert_eq!(levels[0]["participant_id"], 7);
    assert_eq!(levels[0]["session_id"], "sess-local");
    assert!(levels[0]["level"].as_f64().unwrap() > 0.0);

    // Local mute emits one trailing zero.
    audio.engine.set_muted(true);
    audio.maybe_emit_audio_levels(200, &events, &mut scratch);
    let raw = events
        .poll_with_levels(Duration::from_millis(1), |levels, pub_track_id| {
            format_audio_levels_json(
                levels,
                pub_track_id,
                &client,
                &self_pid,
                &self_sid,
                &identities,
            )
        })
        .expect("zero event");
    let v: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["levels"][0]["level"], 0.0);
    assert_eq!(v["levels"][0]["is_speaking"], false);

    // Departed participant with two tracks keeps last-known user_id/session_id on both zeros, then evicts cache.
    identities
        .lock()
        .unwrap()
        .insert_departed_for_test(99, "user-left", "sess-left");
    let departed_zeros = [
        media_base::level::TrackAudioLevel {
            participant_id: 99,
            track_id: 3,
            ssrc: 0x9999,
            level: 0.0,
            dbov: 127,
            is_speaking: false,
            is_local: false,
            from_extension: false,
        },
        media_base::level::TrackAudioLevel {
            participant_id: 99,
            track_id: 4,
            ssrc: 0x999a,
            level: 0.0,
            dbov: 127,
            is_speaking: false,
            is_local: false,
            from_extension: false,
        },
    ];
    let raw = format_audio_levels_json(
        &departed_zeros,
        1,
        &client,
        &self_pid,
        &self_sid,
        &identities,
    );
    let v: Value = serde_json::from_str(&raw).unwrap();
    let arr = v["levels"].as_array().unwrap();
    assert_eq!(arr.len(), 2);
    for entry in arr {
        assert_eq!(entry["user_id"], "user-left");
        assert_eq!(entry["session_id"], "sess-left");
    }
    assert!(!identities.lock().unwrap().has_departed(99));

    // Idle poll emits nothing.
    audio.maybe_emit_audio_levels(300, &events, &mut scratch);
    assert!(events.poll(Duration::from_millis(1)).is_none());
}

#[test]
fn identity_cap_prunes_only_departed_participants() {
    let identities = Arc::new(Mutex::new(ParticipantIdentityCache::default()));
    let listener = HostListener {
        events: EventQueue::new(),
        shutdown: Arc::new(Notify::new()),
        media_blocked: Arc::new(AtomicBool::new(false)),
        transport_is_quic: Arc::new(AtomicBool::new(false)),
        inbound_dirty: Arc::new(AtomicBool::new(false)),
        inbound_auth_gen: Arc::new(AtomicU64::new(0)),
        has_snapshot: Arc::new(AtomicBool::new(false)),
        last_epoch: AtomicU32::new(1),
        last_generation: AtomicU32::new(0),
        last_session: Mutex::new("s1".into()),
        self_participant_id: Arc::new(AtomicU32::new(0)),
        self_session_id: Arc::new(Mutex::new(String::new())),
        participant_identities: Arc::clone(&identities),
        closed_once: Arc::new(AtomicBool::new(false)),
    };
    let make_participant = |pid: u32| {
        Arc::new(media_signal::ParticipantView {
            participant_id: pid,
            backstage: false,
            user_id: format!("u-{pid}"),
            session_id: format!("s-{pid}"),
            tracks: None,
            metadata: None,
        })
    };
    let live_participants: Vec<_> = (1..=600).map(make_participant).collect();
    listener.on_state_delta(StateDelta {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        truncated: false,
        total: 600,
        anonymous: 0,
        pins_changed: false,
        pins: vec![],
        upserted: live_participants,
        removed: vec![],
    });
    // Removing one participant from a >512 live call preserves its departed identity for trailing zero.
    listener.on_state_delta(StateDelta {
        epoch: 1,
        version: 2,
        is_snapshot: false,
        truncated: false,
        total: 599,
        anonymous: 0,
        pins_changed: false,
        pins: vec![],
        upserted: vec![],
        removed: vec![42],
    });
    {
        let map = identities.lock().unwrap();
        assert_eq!(map.live_len(), 599);
        assert!(map.has_departed(42));
    }
    let conn = Arc::new(MockConnector::new());
    let mut sig_cfg = SigClientConfig::new("wss://sfu.example:4433", "default:cap", conn);
    sig_cfg.codecs = vec![CodecId::Opus];
    let client = SigClient::new(sig_cfg);
    let self_pid = Arc::new(AtomicU32::new(0));
    let self_sid = Arc::new(Mutex::new(String::new()));
    let zero_42 = [media_base::level::TrackAudioLevel {
        participant_id: 42,
        track_id: 1,
        ssrc: 0x42,
        level: 0.0,
        dbov: 127,
        is_speaking: false,
        is_local: false,
        from_extension: false,
    }];
    let raw = format_audio_levels_json(&zero_42, 1, &client, &self_pid, &self_sid, &identities);
    let v: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["levels"][0]["user_id"], "u-42");
    assert_eq!(v["levels"][0]["session_id"], "s-42");
    assert!(!identities.lock().unwrap().has_departed(42));

    // Departed cache caps at 512 oldest-first without touching any live entries.
    let transient: Vec<_> = (1001..=1600).map(make_participant).collect();
    let removed: Vec<u32> = (1001..=1600).collect();
    listener.on_state_delta(StateDelta {
        epoch: 1,
        version: 3,
        is_snapshot: false,
        truncated: false,
        total: 1199,
        anonymous: 0,
        pins_changed: false,
        pins: vec![],
        upserted: transient,
        removed: vec![],
    });
    listener.on_state_delta(StateDelta {
        epoch: 1,
        version: 4,
        is_snapshot: false,
        truncated: false,
        total: 599,
        anonymous: 0,
        pins_changed: false,
        pins: vec![],
        upserted: vec![],
        removed,
    });
    let map = identities.lock().unwrap();
    assert_eq!(map.live_len(), 599);
    for pid in 1..=600u32 {
        if pid == 42 {
            continue;
        }
        assert!(map.has_live(pid), "live participant {pid} was evicted");
    }
    assert_eq!(map.departed_len(), MAX_DEPARTED_IDENTITIES);
    assert!(!map.has_departed(1001), "oldest departed should be pruned");
    assert!(map.has_departed(1600), "newest departed should be retained");
}

#[test]
fn host_preconnect_before_join_reuses_warm_link() {
    let url = "wss://sfu.example:4433";
    let conn = Arc::new(MockConnector::new());
    let mut srv = conn.push(url);
    let host = Host::new_with_connector(test_cfg(url, Some("jwt")), conn.clone()).unwrap();

    host.preconnect();
    let deadline = Instant::now() + Duration::from_secs(2);
    while conn.seen().is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(conn.seen(), vec![url.to_string()]);

    host.join();
    let _ = wait_req(&mut srv.req_rx);
    assert_eq!(
        conn.seen().len(),
        1,
        "join must reuse the preconnected link without redialing"
    );
    host.close();
}
