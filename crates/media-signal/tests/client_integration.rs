use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct TrackingAlloc;

static ALLOC_TRACKING: AtomicBool = AtomicBool::new(false);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static ALLOC_MAX_SIZE: AtomicUsize = AtomicUsize::new(0);

std::thread_local! {
    static TRACK_THIS_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

unsafe impl GlobalAlloc for TrackingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ALLOC_TRACKING.load(Ordering::Relaxed)
            && TRACK_THIS_THREAD.try_with(|c| c.get()).unwrap_or(false)
        {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOC_MAX_SIZE.fetch_max(layout.size(), Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL_ALLOC: TrackingAlloc = TrackingAlloc;

fn measure_allocs<R>(f: impl FnOnce() -> R) -> (R, usize, usize) {
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    ALLOC_MAX_SIZE.store(0, Ordering::SeqCst);
    TRACK_THIS_THREAD.with(|c| c.set(true));
    ALLOC_TRACKING.store(true, Ordering::SeqCst);
    let out = f();
    ALLOC_TRACKING.store(false, Ordering::SeqCst);
    TRACK_THIS_THREAD.with(|c| c.set(false));
    (
        out,
        ALLOC_COUNT.load(Ordering::SeqCst),
        ALLOC_MAX_SIZE.load(Ordering::SeqCst),
    )
}

use bytes::Bytes;
use media_protocol::framing::{decode_stats_report, encode_stats_report};
use media_signal::proto::{
    AttachMode, Attached, CallState, Close, CloseCode, CustomEvent, GoAwayReason, Migrate,
    Participant, ParticipantCount, SessionUpdate, SfuEvent, SfuRequest, Track, TrackSubscription,
    TrackType,
};
use media_signal::transport::{
    dial_quic, dial_tcp, BoxFuture, Connector, MediaSink, QuicMediaConn, ReliableLink,
    ReliableReader, ReliableWriter,
};
use media_signal::wire::{
    decode_flow, encode_flow_into, write_varint_frame_into, VarintFrameReader,
};
use media_signal::{
    decode_custom_event, encode_custom_event_payload_into, AttachedInfo, AudioHealthStats,
    CallSnapshot, Client, ClientConfig, ClientState, Listener, SignalError, TokenProvider,
    TrackRxStats, ALPN, FLOW_EPHEMERAL, FLOW_RTCP, FLOW_RTP, FLOW_STATS,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

// -----------------------------------------------------------------------------
// Mock link & listener helpers
// -----------------------------------------------------------------------------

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
    closed: Arc<AtomicBool>,
}

impl ReliableWriter for MockWriter {
    fn write_frame<'a>(&'a mut self, frame: &'a [u8]) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            let req = SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty request"))?;
            self.tx.send(req).map_err(|_| SignalError::Eof)
        })
    }

    fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.closed.store(true, Ordering::Release);
        })
    }
}

struct MockServerConn {
    req_rx: mpsc::UnboundedReceiver<SfuRequest>,
    ev_tx: mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>,
    closed: Arc<AtomicBool>,
}

impl MockServerConn {
    fn send_event(&self, ev: &SfuEvent) {
        let mut buf = Vec::new();
        ev.encode_frame_into(&mut buf).unwrap();
        let _ = self.ev_tx.send(Ok(buf));
    }

    fn drop_link(&self) {
        let _ = self.ev_tx.send(Err(SignalError::Eof));
    }
}

struct ScriptedConnector {
    queue: Mutex<
        VecDeque<(
            String,
            Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>,
        )>,
    >,
    seen: Mutex<Vec<String>>,
    connect_notify: tokio::sync::Notify,
}

impl ScriptedConnector {
    fn new() -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            seen: Mutex::new(Vec::new()),
            connect_notify: tokio::sync::Notify::new(),
        }
    }

    fn push_link(&self, expected_target: &str) -> MockServerConn {
        let (ev_tx, ev_rx) = mpsc::unbounded_channel();
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let closed = Arc::new(AtomicBool::new(false));
        let link = ReliableLink {
            transport: "mock",
            reader: Box::new(MockReader { rx: ev_rx }),
            writer: Box::new(MockWriter {
                tx: req_tx,
                closed: Arc::clone(&closed),
            }),
        };
        self.queue
            .lock()
            .unwrap()
            .push_back((expected_target.to_string(), Ok((link, None))));
        MockServerConn {
            req_rx,
            ev_tx,
            closed,
        }
    }

    fn push_err(&self, expected_target: &str, err: SignalError) {
        self.queue
            .lock()
            .unwrap()
            .push_back((expected_target.to_string(), Err(err)));
    }

    fn push_custom_link(&self, expected_target: &str, link: ReliableLink) {
        self.queue
            .lock()
            .unwrap()
            .push_back((expected_target.to_string(), Ok((link, None))));
    }

    fn seen_targets(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

impl Connector for ScriptedConnector {
    fn connect<'a>(
        &'a self,
        target: &'a str,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>> {
        Box::pin(async move {
            self.seen.lock().unwrap().push(target.to_string());
            let entry = self.queue.lock().unwrap().pop_front();
            self.connect_notify.notify_waiters();
            match entry {
                Some((expected, res)) => {
                    assert_eq!(target, expected, "connector dialed unexpected target URL");
                    res
                }
                None => Err(SignalError::Unavailable("no mock link".into())),
            }
        })
    }
}

struct FixedTokens {
    calls: AtomicUsize,
    prefix: &'static str,
    delay: Duration,
}

impl FixedTokens {
    fn new(prefix: &'static str) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            prefix,
            delay: Duration::ZERO,
        }
    }
}

impl TokenProvider for FixedTokens {
    fn token(&self) -> BoxFuture<'_, Result<Vec<u8>, SignalError>> {
        Box::pin(async move {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            let n = self.calls.fetch_add(1, Ordering::AcqRel) + 1;
            Ok(format!("{}-{n}", self.prefix).into_bytes())
        })
    }
}

#[derive(Default)]
struct RecordingListener {
    events: Mutex<Vec<String>>,
    attached: Mutex<Vec<AttachedInfo>>,
    snapshots: Mutex<Vec<CallSnapshot>>,
    custom_events: Mutex<Vec<CustomEvent>>,
    closed: Mutex<Vec<CloseCode>>,
    close_count: AtomicU32,
}

impl Listener for RecordingListener {
    fn on_attached(&self, info: AttachedInfo) {
        self.events.lock().unwrap().push("attached".into());
        self.attached.lock().unwrap().push(info);
    }
    fn on_state_changed(&self, snap: CallSnapshot) {
        self.events
            .lock()
            .unwrap()
            .push(format!("state:{}", snap.version));
        self.snapshots.lock().unwrap().push(snap);
    }
    fn on_session_update(&self, dir: SessionUpdate) {
        self.events
            .lock()
            .unwrap()
            .push(format!("session_update:{}", dir.resume_token.len()));
    }
    fn on_custom_event(&self, ev: CustomEvent) {
        self.custom_events.lock().unwrap().push(ev);
    }
    fn on_closed(&self, code: CloseCode) {
        self.close_count.fetch_add(1, Ordering::AcqRel);
        self.closed.lock().unwrap().push(code);
    }
}

fn attached_ev(epoch: u32, ver: u32, tok: &[u8]) -> SfuEvent {
    SfuEvent::Attached(Attached {
        session_id: format!("sess-{epoch}-{ver}"),
        resume_token: tok.to_vec(),
        resume_ttl_seconds: 60,
        self_participant_id: 1,
        epoch,
        started_at_unix: 1_700_000_000,
        e2ee_enabled: false,
        session_update: Some(SessionUpdate {
            resume_ttl_seconds: 60,
            ..Default::default()
        }),
    })
}

async fn wait_for(desc: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("timed out waiting for: {desc}");
}

// -----------------------------------------------------------------------------
// Mock lifecycle, reconnect, migrate, cancellation tests
// -----------------------------------------------------------------------------

#[tokio::test]
async fn lifecycle_ordering_live_seq_and_graceful_leave() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut srv = conn.push_link("sfu1:443");
    let tokens = Arc::new(FixedTokens::new("jwt"));
    let listener = Arc::new(RecordingListener::default());

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-1", conn);
    cfg.tokens = Some(tokens);
    cfg.listener = Some(listener.clone());
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });

    let req = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
        .await
        .unwrap()
        .unwrap();
    match req {
        SfuRequest::Attach(a) => {
            assert_eq!(a.generation, 1);
            assert!(matches!(a.mode, Some(AttachMode::Join(_))));
        }
        other => panic!("expected Attach, got {other:?}"),
    }

    // Queue Attached + CallState back-to-back; on_attached must precede state:1.
    srv.send_event(&attached_ev(10, 1, b"r1"));
    srv.send_event(&SfuEvent::CallState(CallState {
        epoch: 10,
        version: 1,
        is_snapshot: true,
        participant_count: Some(ParticipantCount {
            total: 1,
            anonymous: 0,
        }),
        participants: vec![Participant {
            participant_id: 1,
            user_id: "u1".into(),
            session_id: "s1".into(),
            ..Default::default()
        }],
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();
    assert_eq!(client.state(), ClientState::Attached);

    wait_for("state:1 delivered", || {
        listener
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "state:1")
    })
    .await;
    {
        let evs = listener.events.lock().unwrap();
        let pos_att = evs.iter().position(|e| e == "attached").unwrap();
        let pos_dir = evs
            .iter()
            .position(|e| e.starts_with("session_update:"))
            .unwrap();
        let pos_st = evs.iter().position(|e| e == "state:1").unwrap();
        assert!(pos_att < pos_dir && pos_dir < pos_st, "bad order: {evs:?}");
    }

    // Declarative Publish & Subscribe.
    client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Audio,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        srv.req_rx.recv().await.unwrap(),
        SfuRequest::Publish(_)
    ));

    client
        .subscribe(vec![TrackSubscription {
            participant_id: 2,
            track_id: 1,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        srv.req_rx.recv().await.unwrap(),
        SfuRequest::Subscribe(_)
    ));

    // Reliable CustomEvent delivery ordering.
    srv.send_event(&SfuEvent::CustomEvent(CustomEvent {
        name: "call.telemetry".into(),
        data: b"{\"seq\":3}".to_vec(),
    }));
    wait_for("custom event telemetry", || {
        listener
            .custom_events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.name == "call.telemetry")
    })
    .await;

    // SessionUpdate rotate resume_token.
    srv.send_event(&SfuEvent::SessionUpdate(SessionUpdate {
        resume_token: b"r2".to_vec(),
        resume_ttl_seconds: 60,
        ..Default::default()
    }));
    wait_for("rotated session_update", || {
        listener
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "session_update:2")
    })
    .await;

    // Graceful leave sends Close(LEAVE) and fires on_closed exactly once.
    client.leave(None).await.unwrap();
    assert!(matches!(
        srv.req_rx.recv().await.unwrap(),
        SfuRequest::Close(Close {
            code: CloseCode::Leave
        })
    ));
    assert_eq!(client.state(), ClientState::Closed);
    assert_eq!(listener.close_count.load(Ordering::Acquire), 1);
    assert_eq!(*listener.closed.lock().unwrap(), vec![CloseCode::Leave]);
    // Second leave is a no-op.
    client.leave(None).await.unwrap();
    assert_eq!(listener.close_count.load(Ordering::Acquire), 1);
}

#[tokio::test]
async fn reconnect_resume_expired_refreshes_token_and_kicked_is_terminal() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut srv1 = conn.push_link("sfu1:443");
    let mut srv2 = conn.push_link("sfu1:443");
    let mut srv3 = conn.push_link("sfu1:443");
    let tokens = Arc::new(FixedTokens::new("tok"));
    let listener = Arc::new(RecordingListener::default());

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-2", conn);
    cfg.tokens = Some(tokens.clone());
    cfg.listener = Some(listener.clone());
    cfg.reconnect_backoff = Duration::from_millis(10);
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        srv1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(a) if a.generation == 1
    ));
    srv1.send_event(&attached_ev(1, 0, b"res-1"));
    join_task.await.unwrap().unwrap();

    // Server closes with RESUME_EXPIRED -> client must attempt Resume (gen=2),
    // or immediately refresh JWT and Join when RESUME_EXPIRED arrives.
    srv1.send_event(&SfuEvent::Close(Close {
        code: CloseCode::ResumeExpired,
    }));
    let req2 = tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
        .await
        .unwrap()
        .unwrap();
    match req2 {
        SfuRequest::Attach(a) => {
            assert_eq!(a.generation, 2);
            match a.mode {
                Some(AttachMode::Join(j)) => assert_eq!(j.token, b"tok-2"),
                other => panic!("expected fresh Join on RESUME_EXPIRED, got {other:?}"),
            }
        }
        other => panic!("expected Attach, got {other:?}"),
    }
    srv2.send_event(&attached_ev(2, 0, b"res-2"));
    srv2.send_event(&SfuEvent::CallState(CallState {
        epoch: 2,
        version: 1,
        is_snapshot: true,
        ..Default::default()
    }));
    wait_for("gen 2 attached + state", || {
        listener.attached.lock().unwrap().len() == 2
            && listener.snapshots.lock().unwrap().len() == 1
    })
    .await;

    // Drop link -> client attempts warm Resume (gen=3) with rotated token and committed epoch/version.
    srv2.drop_link();
    let req3 = tokio::time::timeout(Duration::from_secs(2), srv3.req_rx.recv())
        .await
        .unwrap()
        .unwrap();
    match req3 {
        SfuRequest::Attach(a) => {
            assert_eq!(a.generation, 3);
            match a.mode {
                Some(AttachMode::Resume(r)) => {
                    assert_eq!(r.token, b"res-2");
                    assert_eq!(r.epoch, 2);
                    assert_eq!(r.state_version, 1);
                }
                other => panic!("expected Resume, got {other:?}"),
            }
        }
        other => panic!("expected Attach, got {other:?}"),
    }
    srv3.send_event(&attached_ev(2, 0, b"res-3"));
    wait_for("gen 3 attached", || {
        listener.attached.lock().unwrap().len() == 3
    })
    .await;

    // Terminal CloseCode::Kicked stops reconnect immediately.
    srv3.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Kicked,
    }));
    wait_for("closed kicked", || {
        client.state() == ClientState::Closed && listener.close_count.load(Ordering::Acquire) == 1
    })
    .await;
    assert_eq!(*listener.closed.lock().unwrap(), vec![CloseCode::Kicked]);
    assert_eq!(tokens.calls.load(Ordering::Acquire), 2);
}

#[tokio::test]
async fn migrate_downgrade_blocked_rollback_and_success() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut old_srv = conn.push_link("sfu1:443");
    // First migrate attempt fails to dial (triggers rollback to Attached).
    conn.push_err(
        "sfu-fail:443",
        SignalError::Unavailable("target down".into()),
    );
    // Second migrate attempt succeeds (asserts exact target URL).
    let mut new_srv = conn.push_link("wss://sfu2.example/signal/v2");

    let tokens = Arc::new(FixedTokens::new("tok"));
    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new("sfu1:443", "default:call-3", conn.clone());
    cfg.tokens = Some(tokens);
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        old_srv.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    old_srv.send_event(&attached_ev(1, 0, b"r1"));
    join_task.await.unwrap().unwrap();

    client
        .subscribe(vec![TrackSubscription {
            participant_id: 9,
            track_id: 2,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        old_srv.req_rx.recv().await.unwrap(),
        SfuRequest::Subscribe(_)
    ));

    // Plaintext ws:// downgrade must be ignored silently while staying attached.
    old_srv.send_event(&SfuEvent::Migrate(Migrate {
        url: "ws://evil.example/signal/v2".into(),
        resume_token: b"mig-bad".to_vec(),
        deadline_ms: 1000,
        reason: GoAwayReason::Rebalance,
    }));

    // Valid target that fails dial rolls back to Attached on old_srv once deadline expires.
    old_srv.send_event(&SfuEvent::Migrate(Migrate {
        url: "sfu-fail:443".into(),
        resume_token: b"mig-1".to_vec(),
        deadline_ms: 100,
        reason: GoAwayReason::Rebalance,
    }));
    wait_for("failed migrate attempt observed and rolled back", || {
        conn.seen_targets().len() == 2 && client.state() == ClientState::Attached
    })
    .await;
    assert_eq!(conn.seen_targets(), vec!["sfu1:443", "sfu-fail:443"]);
    assert!(!old_srv.closed.load(Ordering::Acquire));

    // Valid target that succeeds completes make-before-break handover (same epoch/session).
    old_srv.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu2.example/signal/v2".into(),
        resume_token: b"mig-2".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::ShuttingDown,
    }));
    let req_new = tokio::time::timeout(Duration::from_secs(2), new_srv.req_rx.recv())
        .await
        .unwrap()
        .unwrap();
    match req_new {
        SfuRequest::Attach(a) => match a.mode {
            Some(AttachMode::Resume(r)) => assert_eq!(r.token, b"mig-2"),
            other => panic!("expected Resume on migrate, got {other:?}"),
        },
        other => panic!("expected Attach, got {other:?}"),
    }
    new_srv.send_event(&attached_ev(1, 0, b"r-new"));

    // New link receives declarative Subscribe re-sent; old link receives Close(REPLACED)
    // because session_id matched (sess-1-0 == sess-1-0).
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), new_srv.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Subscribe(_)
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), old_srv.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Close(Close {
            code: CloseCode::Replaced
        })
    ));
    let _ = old_srv.ev_tx.send(Err(SignalError::Eof));
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn join_future_drop_transitions_to_closed() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut tokens = FixedTokens::new("slow");
    tokens.delay = Duration::from_secs(5);
    let listener = Arc::new(RecordingListener::default());

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-drop", conn);
    cfg.tokens = Some(Arc::new(tokens));
    cfg.listener = Some(listener.clone());
    let client = Client::new(cfg);

    let fut = client.join();
    let res = tokio::time::timeout(Duration::from_millis(30), fut).await;
    assert!(res.is_err());
    assert_eq!(client.state(), ClientState::Closed);
    assert_eq!(listener.close_count.load(Ordering::Acquire), 1);
}

// -----------------------------------------------------------------------------
// Real loopback QUIC & TLS/TCP tests
// -----------------------------------------------------------------------------

/// A fresh certificate for `localhost`, and the roots that trust it.
fn loopback_tls() -> (Arc<rustls::RootCertStore>, rustls::ServerConfig) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut scfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key.into())
        .unwrap();
    scfg.alpn_protocols = vec![ALPN.to_vec()];
    (Arc::new(roots), scfg)
}

#[derive(Default)]
struct LoopbackMediaSink {
    rtp: Mutex<Vec<Vec<u8>>>,
    rtcp: Mutex<Vec<Vec<u8>>>,
    stats: Mutex<Vec<(u64, bool)>>,
}

impl MediaSink for LoopbackMediaSink {
    fn on_rtp(&self, pkt: &[u8]) {
        self.rtp.lock().unwrap().push(pkt.to_vec());
    }
    fn on_rtcp(&self, pkt: &[u8]) {
        self.rtcp.lock().unwrap().push(pkt.to_vec());
    }
    fn on_stats(
        &self,
        seq: u64,
        is_final: bool,
        _tracks: &[TrackRxStats],
        _health: AudioHealthStats,
    ) {
        self.stats.lock().unwrap().push((seq, is_final));
    }
}

#[tokio::test]
async fn rtp_reaches_the_server_before_attached_when_attach_declares_tracks() {
    let (roots, scfg) = loopback_tls();
    let qscfg = quinn::crypto::rustls::QuicServerConfig::try_from(scfg).unwrap();
    let srv_cfg = quinn::ServerConfig::with_crypto(Arc::new(qscfg));
    let ep = quinn::Endpoint::server(srv_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = ep.local_addr().unwrap();

    struct QuicConnector(Arc<rustls::RootCertStore>);
    impl Connector for QuicConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            Box::pin(async move {
                let (link, media) = dial_quic(target, "localhost", &self.0).await?;
                Ok((link, Some(media)))
            })
        }
    }
    let mut cfg = ClientConfig::new(
        addr.to_string(),
        "default:early-audio",
        Arc::new(QuicConnector(roots)),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("q")));
    let client = Client::new(cfg);
    client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Audio,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(!client.can_send_rtp());
    let joining = tokio::spawn({
        let client = client.clone();
        async move { client.join().await }
    });

    let conn = ep.accept().await.unwrap().await.unwrap();
    let (mut send, mut recv) = conn.accept_bi().await.unwrap();
    let mut framer = VarintFrameReader::new();
    let mut chunk = [0u8; 4096];
    let mut frame = Vec::new();
    while !framer.next_frame_into(&mut frame).unwrap() {
        let n = recv.read(&mut chunk).await.unwrap().unwrap();
        framer.push(&chunk[..n]);
    }
    let Some(SfuRequest::Attach(att)) = SfuRequest::decode(&frame).unwrap() else {
        panic!("expected Attach");
    };
    assert_eq!(att.active_tracks.unwrap().len(), 1);

    // `Attached` is withheld until the first RTP packet is here.
    wait_for("RTP allowed after Attach", || client.can_send_rtp()).await;
    assert!(
        client.max_datagram_size().is_some(),
        "early link should report its datagram MTU before Attached"
    );
    let rtp = b"\x80\x60\x00\x01\x00\x00\x00\x01\x11\x22\x33\x44\xaa\xbb";
    assert!(client.send_rtp(rtp));
    assert!(!client.send_rtcp(b"\x80\xc9\x00\x01\x11\x22\x33\x44"));
    let dg = tokio::time::timeout(Duration::from_secs(2), conn.read_datagram())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_flow(&dg).unwrap(), (FLOW_RTP, &rtp[..]));
    assert_eq!(client.state(), ClientState::Connecting);

    let (mut out, mut tx) = (Vec::new(), Vec::new());
    attached_ev(7, 1, b"quic-res")
        .encode_frame_into(&mut out)
        .unwrap();
    write_varint_frame_into(&out, &mut tx).unwrap();
    send.write_all(&tx).await.unwrap();
    joining.await.unwrap().unwrap();
    assert!(client.can_send_rtp());
    client.leave(None).await.unwrap();
    assert!(!client.can_send_rtp());
}

#[tokio::test]
async fn leave_while_waiting_for_attached_blocks_early_rtp() {
    let (roots, scfg) = loopback_tls();
    let qscfg = quinn::crypto::rustls::QuicServerConfig::try_from(scfg).unwrap();
    let srv_cfg = quinn::ServerConfig::with_crypto(Arc::new(qscfg));
    let ep = quinn::Endpoint::server(srv_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = ep.local_addr().unwrap();

    struct QuicConnector(Arc<rustls::RootCertStore>);
    impl Connector for QuicConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            Box::pin(async move {
                let (link, media) = dial_quic(target, "localhost", &self.0).await?;
                Ok((link, Some(media)))
            })
        }
    }
    let mut cfg = ClientConfig::new(
        addr.to_string(),
        "default:early-leave",
        Arc::new(QuicConnector(roots)),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("q")));
    let client = Client::new(cfg);
    client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Audio,
            ..Default::default()
        }])
        .await
        .unwrap();
    let joining = tokio::spawn({
        let client = client.clone();
        async move { client.join().await }
    });

    let conn = ep.accept().await.unwrap().await.unwrap();
    let (_send, mut recv) = conn.accept_bi().await.unwrap();
    let mut framer = VarintFrameReader::new();
    let mut chunk = [0u8; 4096];
    let mut frame = Vec::new();
    while !framer.next_frame_into(&mut frame).unwrap() {
        let n = recv.read(&mut chunk).await.unwrap().unwrap();
        framer.push(&chunk[..n]);
    }
    wait_for("RTP allowed after Attach", || client.can_send_rtp()).await;

    client.leave(None).await.unwrap();
    let rtp = b"\x80\x60\x00\x01\x00\x00\x00\x01\x11\x22\x33\x44\xaa\xbb";
    assert!(!client.can_send_rtp());
    assert!(client.max_datagram_size().is_none());
    assert!(!client.send_rtp(rtp));
    let _ = joining.await;
}

#[tokio::test]
async fn loopback_quic_signal_and_flows_0_to_3() {
    let (roots, scfg) = loopback_tls();
    let qscfg = quinn::crypto::rustls::QuicServerConfig::try_from(scfg).unwrap();
    let srv_cfg = quinn::ServerConfig::with_crypto(Arc::new(qscfg));
    let ep = quinn::Endpoint::server(srv_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = ep.local_addr().unwrap();

    let (got_rtp_tx, mut got_rtp_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let (got_rtcp_tx, mut got_rtcp_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let (got_stats_tx, mut got_stats_rx) = mpsc::unbounded_channel::<(u64, bool)>();
    let srv_task = tokio::spawn(async move {
        let conn = ep.accept().await.unwrap().await.unwrap();
        let (mut send, mut recv) = conn.accept_bi().await.unwrap();
        let mut framer = VarintFrameReader::new();
        let mut chunk = [0u8; 4096];
        let mut frame = Vec::new();
        let mut out = Vec::new();
        let mut tx = Vec::new();

        // Read Attach.
        loop {
            let n = recv.read(&mut chunk).await.unwrap().unwrap();
            framer.push(&chunk[..n]);
            if framer.next_frame_into(&mut frame).unwrap() {
                break;
            }
        }
        assert!(matches!(
            SfuRequest::decode(&frame).unwrap().unwrap(),
            SfuRequest::Attach(_)
        ));
        attached_ev(7, 1, b"quic-res")
            .encode_frame_into(&mut out)
            .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        send.write_all(&tx).await.unwrap();

        // Echo Flow 0 & Flow 1 to client and read client Flows 0, 1, 2.
        let dg_conn = conn.clone();
        let dg_task = tokio::spawn(async move {
            while let Ok(d) = dg_conn.read_datagram().await {
                let (flow, body) = decode_flow(&d).unwrap();
                match flow {
                    FLOW_RTP => {
                        let _ = got_rtp_tx.send(body.to_vec());
                        let _ = dg_conn.send_datagram(d);
                    }
                    FLOW_RTCP => {
                        let _ = got_rtcp_tx.send(body.to_vec());
                        let _ = dg_conn.send_datagram(d);
                    }
                    FLOW_STATS => {
                        let (seq, is_final, _, _) = decode_stats_report(body).unwrap();
                        let _ = got_stats_tx.send((seq, is_final));
                    }
                    FLOW_EPHEMERAL => {
                        // Flow 3 carries `[name_len][name][data]` with no frame type.
                        decode_custom_event(body, false).unwrap();
                        let _ = dg_conn.send_datagram(d);
                    }
                    _ => {}
                }
            }
        });

        // Read Publish (client is Attached with sink installed), then send
        // Flow 3 unreliable CustomEvent datagrams.
        let mut saw_publish = false;
        while let Ok(Some(n)) = recv.read(&mut chunk).await {
            framer.push(&chunk[..n]);
            while framer.next_frame_into(&mut frame).unwrap() {
                match SfuRequest::decode(&frame).unwrap().unwrap() {
                    SfuRequest::Publish(_) => {
                        saw_publish = true;
                        for seq in [5u32, 6] {
                            let mut ev_raw = Vec::new();
                            let mut dg = Vec::new();
                            encode_custom_event_payload_into(
                                "call.telemetry",
                                format!("{seq}").as_bytes(),
                                false,
                                &mut ev_raw,
                            )
                            .unwrap();
                            encode_flow_into(FLOW_EPHEMERAL, &ev_raw, &mut dg).unwrap();
                            conn.send_datagram(Bytes::from(dg)).unwrap();
                        }
                    }
                    SfuRequest::CustomEvent(ev) => {
                        SfuEvent::CustomEvent(ev)
                            .encode_frame_into(&mut out)
                            .unwrap();
                        write_varint_frame_into(&out, &mut tx).unwrap();
                        send.write_all(&tx).await.unwrap();
                    }
                    SfuRequest::Close(Close {
                        code: CloseCode::Leave,
                    }) => {
                        assert!(saw_publish);
                        let _ = send.finish();
                        dg_task.abort();
                        return;
                    }
                    _ => {}
                }
            }
        }
    });

    struct QuicConnector(Arc<rustls::RootCertStore>);
    impl Connector for QuicConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            Box::pin(async move {
                let (link, media) = dial_quic(target, "localhost", &self.0).await?;
                Ok((link, Some(media)))
            })
        }
    }

    let listener = Arc::new(RecordingListener::default());
    let sink = Arc::new(LoopbackMediaSink::default());
    let mut cfg = ClientConfig::new(
        addr.to_string(),
        "default:quic-call",
        Arc::new(QuicConnector(roots)),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("q")));
    cfg.listener = Some(listener.clone());
    let client = Client::new(cfg);
    client.set_media_sink(Some(sink.clone()));
    client.join().await.unwrap();

    client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Audio,
            ..Default::default()
        }])
        .await
        .unwrap();

    // Valid >=12-byte RTP v2 header and >=8-byte RTCP v2 header.
    let rtp_pkt = b"\x80\x60\x00\x01\x00\x00\x00\x01\x11\x22\x33\x44\xaa\xbb";
    let rtcp_pkt = b"\x80\xc9\x00\x01\x11\x22\x33\x44";
    assert!(client.send_rtp(rtp_pkt));
    assert!(client.send_rtcp(rtcp_pkt));
    assert_eq!(got_rtp_rx.recv().await.unwrap(), rtp_pkt);
    assert_eq!(got_rtcp_rx.recv().await.unwrap(), rtcp_pkt);

    // Ephemeral Flow 3 uses a 1-slot latest-value-wins mailbox, so 5 may be superseded by 6.
    wait_for("flow 0/1 echo + flow 3 custom event", || {
        let evs = listener.custom_events.lock().unwrap();
        sink.rtp.lock().unwrap().len() == 1
            && sink.rtcp.lock().unwrap().len() == 1
            && evs
                .iter()
                .any(|e| e.name == "call.telemetry" && e.data == b"6")
    })
    .await;

    // Reliable + unreliable CustomEvent echo over QUIC.
    client.send_event("q.rel", b"hello").await.unwrap();
    assert!(client.send_unreliable_event("q.unrel", b"fast").unwrap());
    assert!(client.send_event("", b"bad").await.is_err());
    assert!(client
        .send_unreliable_event("big", &vec![0u8; 1101])
        .is_err());
    wait_for("QUIC reliable + unreliable CustomEvent echoed", || {
        let evs = listener.custom_events.lock().unwrap();
        evs.iter().any(|e| e.name == "q.rel" && e.data == b"hello")
            && evs.iter().any(|e| e.name == "q.unrel" && e.data == b"fast")
    })
    .await;

    let tr = [TrackRxStats {
        track_id: 1,
        source_epoch: 1,
        played_ms: 500,
        concealed_ms: 0,
        underruns: 0,
        buffer_ms: 40,
        packets_lost: 0,
        packets_recovered: 0,
    }];
    client
        .leave(Some((1, &tr, AudioHealthStats::default())))
        .await
        .unwrap();
    assert_eq!(got_stats_rx.recv().await.unwrap(), (1, true));
    tokio::time::timeout(Duration::from_secs(2), srv_task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn loopback_tcp_signal_alpn_and_varint() {
    let (roots, scfg) = loopback_tls();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(scfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let srv_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        assert_eq!(tls.get_ref().1.alpn_protocol(), Some(ALPN));
        let mut framer = VarintFrameReader::new();
        let mut buf = [0u8; 4096];
        let mut frame = Vec::new();
        let mut out = Vec::new();
        let mut tx = Vec::new();

        loop {
            let n = tls.read(&mut buf).await.unwrap();
            framer.push(&buf[..n]);
            if framer.next_frame_into(&mut frame).unwrap() {
                break;
            }
        }
        assert!(matches!(
            SfuRequest::decode(&frame).unwrap().unwrap(),
            SfuRequest::Attach(_)
        ));
        attached_ev(9, 2, b"tcp-res")
            .encode_frame_into(&mut out)
            .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        tls.write_all(&tx).await.unwrap();

        let n = tls.read(&mut buf).await.unwrap();
        framer.push(&buf[..n]);
        assert!(framer.next_frame_into(&mut frame).unwrap());
        assert!(matches!(
            SfuRequest::decode(&frame).unwrap().unwrap(),
            SfuRequest::Close(Close {
                code: CloseCode::Leave
            })
        ));
        let _ = tls.shutdown().await;
    });

    let mut link = dial_tcp(&addr.to_string(), "localhost", &roots)
        .await
        .unwrap();
    assert_eq!(link.transport, "tcp");
    let mut req_raw = Vec::new();
    SfuRequest::Attach(Default::default())
        .encode_frame_into(&mut req_raw)
        .unwrap();
    link.writer.write_frame(&req_raw).await.unwrap();

    let mut ev_raw = Vec::new();
    link.reader.read_frame(&mut ev_raw).await.unwrap();
    match SfuEvent::decode(&ev_raw).unwrap().unwrap() {
        SfuEvent::Attached(a) => assert_eq!(a.epoch, 9),
        other => panic!("expected Attached, got {other:?}"),
    }

    let mut close_raw = Vec::new();
    SfuRequest::Close(Close {
        code: CloseCode::Leave,
    })
    .encode_frame_into(&mut close_raw)
    .unwrap();
    link.writer.write_frame(&close_raw).await.unwrap();
    link.writer.close().await;
    tokio::time::timeout(Duration::from_secs(2), srv_task)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn qst1_encode_sanitizes_in_place() {
    let mut raw = Vec::new();
    let tr = TrackRxStats {
        track_id: 1,
        source_epoch: 1,
        played_ms: 100,
        concealed_ms: 200,
        underruns: 0,
        buffer_ms: 20,
        packets_lost: 0,
        packets_recovered: 0,
    };
    encode_stats_report(1, false, &[tr], AudioHealthStats::default(), &mut raw).unwrap();
    let (_, _, tracks, _) = decode_stats_report(&raw).unwrap();
    assert_eq!(tracks[0].concealed_ms, 100);
}

#[tokio::test]
async fn concurrent_join_while_reconnecting_rejected() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut srv1 = conn.push_link("sfu1:443");
    let mut srv2 = conn.push_link("sfu1:443");

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-reconn", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.reconnect_backoff = Duration::from_millis(80);
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        srv1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    srv1.send_event(&attached_ev(1, 0, b"res-1"));
    join_task.await.unwrap().unwrap();

    // Trigger retryable close so client enters Reconnecting (backoff delays second dial).
    srv1.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Unavailable,
    }));
    wait_for("entered reconnecting", || {
        client.state() == ClientState::Reconnecting
    })
    .await;

    // Public join() MUST reject when not Idle.
    assert!(matches!(client.join().await, Err(SignalError::Invalid(_))));

    // Existing reconnect finishes cleanly.
    let req2 = tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(req2, SfuRequest::Attach(_)));
    srv2.send_event(&attached_ev(1, 0, b"res-2"));
    wait_for("reconnected", || client.state() == ClientState::Attached).await;
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn cold_rejoin_same_epoch_wipes_stale_inbound_routes() {
    use media_signal::proto::InboundTrack;
    use media_signal::proto::InboundTracks;

    let conn = Arc::new(ScriptedConnector::new());
    let mut srv1 = conn.push_link("sfu1:443");
    let mut srv2 = conn.push_link("sfu1:443");

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-rejoin", conn);
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.reconnect_backoff = Duration::from_millis(10);
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        srv1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    srv1.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-old".into(),
        resume_token: b"r1".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        session_update: Some(SessionUpdate {
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 5,
                    track_id: 1,
                    ssrc: 7777,
                    ..Default::default()
                }],
                removed_receiver_ids: vec![],
            }),
            ..Default::default()
        }),
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();
    assert_eq!(client.resolve_ssrc(7777).unwrap().receiver_id, 1);

    // Cold rejoin in SAME epoch with a NEW session_id clears stale inbound binding.
    srv1.send_event(&SfuEvent::Close(Close {
        code: CloseCode::ResumeExpired,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    srv2.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-new".into(),
        resume_token: b"r2".to_vec(),
        self_participant_id: 2,
        epoch: 1,
        ..Default::default()
    }));
    srv2.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        ..Default::default()
    }));
    wait_for("cold rejoin attached and wiped inbound", || {
        client.state() == ClientState::Attached && client.resolve_ssrc(7777).is_none()
    })
    .await;
    assert!(client.inbound_tracks().is_empty());
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn cross_epoch_subscription_remap_by_session_id() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut old_srv = conn.push_link("sfu1:443");
    let mut new_srv = conn.push_link("wss://sfu2.example/signal/v2");

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-remap", conn);
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        old_srv.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    old_srv.send_event(&attached_ev(1, 1, b"r1"));
    old_srv.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        participants: vec![
            Participant {
                participant_id: 9,
                user_id: "bob".into(),
                session_id: "sess-bob".into(),
                ..Default::default()
            },
            Participant {
                participant_id: 10,
                user_id: "gone".into(),
                session_id: "sess-gone".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();
    wait_for("initial snapshot committed", || {
        client.snapshot().participants.len() == 2
    })
    .await;

    client
        .subscribe(vec![
            TrackSubscription {
                participant_id: 9,
                track_id: 2,
                ..Default::default()
            },
            TrackSubscription {
                participant_id: 10,
                track_id: 3,
                ..Default::default()
            },
        ])
        .await
        .unwrap();
    assert!(matches!(
        old_srv.req_rx.recv().await.unwrap(),
        SfuRequest::Subscribe(_)
    ));

    // Migrate to epoch 2 where participant_id 9 is someone else, sess-bob is now 42,
    // and sess-gone is absent.
    old_srv.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu2.example/signal/v2".into(),
        resume_token: b"mig-e2".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), new_srv.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    new_srv.send_event(&attached_ev(2, 1, b"r2"));
    new_srv.send_event(&SfuEvent::CallState(CallState {
        epoch: 2,
        version: 1,
        is_snapshot: true,
        participants: vec![
            Participant {
                participant_id: 9,
                user_id: "stranger".into(),
                session_id: "sess-stranger".into(),
                ..Default::default()
            },
            Participant {
                participant_id: 42,
                user_id: "bob".into(),
                session_id: "sess-bob".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    }));

    match tokio::time::timeout(Duration::from_secs(2), new_srv.req_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        SfuRequest::Subscribe(sub) => {
            assert_eq!(sub.subscriptions.len(), 1);
            assert_eq!(sub.subscriptions[0].participant_id, 42);
            assert_eq!(sub.subscriptions[0].track_id, 2);
        }
        other => panic!("expected remapped Subscribe, got {other:?}"),
    }
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn stalled_writer_invalidates_link_and_reconnects() {
    struct FailPublishWriter {
        tx: mpsc::UnboundedSender<SfuRequest>,
        fail_publish: AtomicBool,
    }
    impl ReliableWriter for FailPublishWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async move {
                let req = SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty"))?;
                if matches!(req, SfuRequest::Publish(_))
                    && self.fail_publish.swap(false, Ordering::AcqRel)
                {
                    return Err(SignalError::Timeout);
                }
                self.tx.send(req).map_err(|_| SignalError::Eof)
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async move {})
        }
    }

    let conn = Arc::new(ScriptedConnector::new());
    let (ev_tx1, ev_rx1) = mpsc::unbounded_channel();
    let (req_tx1, mut req_rx1) = mpsc::unbounded_channel();
    conn.push_custom_link(
        "sfu1:443",
        ReliableLink {
            transport: "mock",
            reader: Box::new(MockReader { rx: ev_rx1 }),
            writer: Box::new(FailPublishWriter {
                tx: req_tx1,
                fail_publish: AtomicBool::new(true),
            }),
        },
    );
    let mut srv2 = conn.push_link("sfu1:443");

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-stall", conn);
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.reconnect_backoff = Duration::from_millis(10);
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        req_rx1.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    let mut buf = Vec::new();
    attached_ev(1, 0, b"r1")
        .encode_frame_into(&mut buf)
        .unwrap();
    ev_tx1.send(Ok(buf)).unwrap();
    join_task.await.unwrap().unwrap();

    let res = client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Audio,
            ..Default::default()
        }])
        .await;
    assert_eq!(res, Err(SignalError::Timeout));

    // Link must be invalidated and reconnected automatically with active_tracks.
    let req2 = tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
        .await
        .unwrap()
        .unwrap();
    match req2 {
        SfuRequest::Attach(a) => assert_eq!(a.active_tracks.as_deref().map(<[_]>::len), Some(1)),
        other => panic!("expected reconnect Attach, got {other:?}"),
    }
    srv2.send_event(&attached_ev(1, 0, b"r2"));
    wait_for("reconnected after writer timeout", || {
        client.state() == ClientState::Attached
    })
    .await;
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn migrate_real_quic_sends_leave_before_close() {
    let (roots, scfg) = loopback_tls();
    let qscfg = quinn::crypto::rustls::QuicServerConfig::try_from(scfg).unwrap();
    let srv_cfg = quinn::ServerConfig::with_crypto(Arc::new(qscfg));
    let ep1 = quinn::Endpoint::server(srv_cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
    let addr1 = ep1.local_addr().unwrap();
    let ep2 = quinn::Endpoint::server(srv_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let addr2 = ep2.local_addr().unwrap();

    let (saw_leave_tx, saw_leave_rx) = tokio::sync::oneshot::channel::<bool>();
    let srv1 = tokio::spawn(async move {
        let conn = ep1.accept().await.unwrap().await.unwrap();
        let (mut send, mut recv) = conn.accept_bi().await.unwrap();
        let mut framer = VarintFrameReader::new();
        let mut chunk = [0u8; 4096];
        let mut frame = Vec::new();
        let mut out = Vec::new();
        let mut tx = Vec::new();

        loop {
            let n = recv.read(&mut chunk).await.unwrap().unwrap();
            framer.push(&chunk[..n]);
            if framer.next_frame_into(&mut frame).unwrap() {
                break;
            }
        }
        attached_ev(1, 1, b"q-r1")
            .encode_frame_into(&mut out)
            .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        send.write_all(&tx).await.unwrap();

        // Trigger migration to ep2.
        out.clear();
        tx.clear();
        SfuEvent::Migrate(Migrate {
            url: addr2.to_string(),
            resume_token: b"q-mig".to_vec(),
            deadline_ms: 5000,
            reason: GoAwayReason::Rebalance,
        })
        .encode_frame_into(&mut out)
        .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        send.write_all(&tx).await.unwrap();

        let mut saw_replaced = false;
        while let Ok(Some(n)) = recv.read(&mut chunk).await {
            framer.push(&chunk[..n]);
            while framer.next_frame_into(&mut frame).unwrap() {
                if matches!(
                    SfuRequest::decode(&frame).unwrap().unwrap(),
                    SfuRequest::Close(Close {
                        code: CloseCode::Replaced
                    })
                ) {
                    saw_replaced = true;
                }
            }
            if saw_replaced {
                break;
            }
        }
        let _ = send.finish();
        let _ = saw_leave_tx.send(saw_replaced);
    });

    let srv2 = tokio::spawn(async move {
        let conn = ep2.accept().await.unwrap().await.unwrap();
        let (mut send, mut recv) = conn.accept_bi().await.unwrap();
        let mut framer = VarintFrameReader::new();
        let mut chunk = [0u8; 4096];
        let mut frame = Vec::new();
        let mut out = Vec::new();
        let mut tx = Vec::new();
        loop {
            let n = recv.read(&mut chunk).await.unwrap().unwrap();
            framer.push(&chunk[..n]);
            if framer.next_frame_into(&mut frame).unwrap() {
                break;
            }
        }
        attached_ev(1, 1, b"q-r2")
            .encode_frame_into(&mut out)
            .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        send.write_all(&tx).await.unwrap();
        while let Ok(Some(n)) = recv.read(&mut chunk).await {
            framer.push(&chunk[..n]);
            while framer.next_frame_into(&mut frame).unwrap() {
                if matches!(
                    SfuRequest::decode(&frame).unwrap().unwrap(),
                    SfuRequest::Close(Close {
                        code: CloseCode::Leave
                    })
                ) {
                    let _ = send.finish();
                    return;
                }
            }
        }
    });

    struct QuicConnector(Arc<rustls::RootCertStore>);
    impl Connector for QuicConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            Box::pin(async move {
                let (link, media) = dial_quic(target, "localhost", &self.0).await?;
                Ok((link, Some(media)))
            })
        }
    }

    let mut cfg = ClientConfig::new(
        addr1.to_string(),
        "default:quic-mig",
        Arc::new(QuicConnector(roots)),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("qm")));
    let client = Client::new(cfg);
    client.join().await.unwrap();

    let saw_leave = tokio::time::timeout(Duration::from_secs(3), saw_leave_rx)
        .await
        .unwrap()
        .unwrap();
    assert!(
        saw_leave,
        "old QUIC peer must receive Close(LEAVE) before EOF"
    );
    client.leave(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), srv1)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), srv2)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn validation_rejects_bad_desired_state_and_live_seq_zero_or_policy() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut srv = conn.push_link("sfu1:443");
    let listener = Arc::new(RecordingListener::default());

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-val", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = Some(Arc::new(|target| target == "wss://allowed.example/v2"));
    let client = Client::new(cfg);

    // Oversized publish (> 16 tracks) rejected before connecting or storing.
    let too_many: Vec<Track> = (1..=17)
        .map(|id| Track {
            track_id: id,
            track_type: TrackType::Audio,
            ..Default::default()
        })
        .collect();
    assert!(matches!(
        client.publish(too_many).await,
        Err(SignalError::Invalid(_))
    ));
    // Oversized subscribe (> 256) rejected.
    let too_many_subs: Vec<TrackSubscription> = (1..=257)
        .map(|id| TrackSubscription {
            participant_id: id,
            track_id: 1,
            ..Default::default()
        })
        .collect();
    assert!(matches!(
        client.subscribe(too_many_subs).await,
        Err(SignalError::Invalid(_))
    ));

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    match srv.req_rx.recv().await.unwrap() {
        SfuRequest::Attach(a) => assert!(a.active_tracks.as_deref().unwrap_or_default().is_empty()),
        other => panic!("expected Attach, got {other:?}"),
    }
    srv.send_event(&attached_ev(1, 0, b"r1"));
    join_task.await.unwrap().unwrap();

    // Migrate to unauthorized host blocked by migrate_policy.
    srv.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://evil.example/v2".into(),
        resume_token: b"steal-me".to_vec(),
        deadline_ms: 1000,
        reason: GoAwayReason::Rebalance,
    }));

    // Oversized unreliable CustomEvent is rejected; valid event still delivers.
    assert!(client
        .send_unreliable_event("oversize", &vec![1u8; 1101])
        .is_err());
    srv.send_event(&SfuEvent::CustomEvent(CustomEvent {
        name: "after.bad.migrate".into(),
        data: b"ok".to_vec(),
    }));
    wait_for("event after rejected migrate", || {
        listener
            .custom_events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.name == "after.bad.migrate")
    })
    .await;
    assert_eq!(conn.seen_targets(), vec!["sfu1:443"]);
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn stress_concurrency_and_future_drop_storm() {
    use std::sync::atomic::AtomicUsize;

    struct StormConnector {
        active_ev: Mutex<Vec<mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>>>,
        created_writers: Arc<AtomicUsize>,
        dropped_writers: Arc<AtomicUsize>,
    }

    struct StormWriter {
        tx: mpsc::UnboundedSender<SfuRequest>,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for StormWriter {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::AcqRel);
        }
    }
    impl ReliableWriter for StormWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async move {
                let req = SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty"))?;
                self.tx.send(req).map_err(|_| SignalError::Eof)
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async move {})
        }
    }

    impl Connector for StormConnector {
        fn connect<'a>(
            &'a self,
            _target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            let created = Arc::clone(&self.created_writers);
            let dropped = Arc::clone(&self.dropped_writers);
            let (ev_tx, ev_rx) = mpsc::unbounded_channel();
            let (req_tx, mut req_rx) = mpsc::unbounded_channel();
            // Auto-answer Attach immediately so concurrent reconnects keep cycling cleanly.
            let ev_tx_reply = ev_tx.clone();
            tokio::spawn(async move {
                while let Some(req) = req_rx.recv().await {
                    if matches!(req, SfuRequest::Attach(_)) {
                        let mut buf = Vec::new();
                        attached_ev(1, 1, b"storm-res")
                            .encode_frame_into(&mut buf)
                            .unwrap();
                        let _ = ev_tx_reply.send(Ok(buf));
                    }
                }
            });
            self.active_ev.lock().unwrap().push(ev_tx);
            Box::pin(async move {
                created.fetch_add(1, Ordering::AcqRel);
                Ok((
                    ReliableLink {
                        transport: "storm",
                        reader: Box::new(MockReader { rx: ev_rx }),
                        writer: Box::new(StormWriter {
                            tx: req_tx,
                            dropped,
                        }),
                    },
                    None,
                ))
            })
        }
    }

    let created_writers = Arc::new(AtomicUsize::new(0));
    let dropped_writers = Arc::new(AtomicUsize::new(0));
    let conn = Arc::new(StormConnector {
        active_ev: Mutex::new(Vec::new()),
        created_writers: Arc::clone(&created_writers),
        dropped_writers: Arc::clone(&dropped_writers),
    });
    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new("sfu1:443", "default:call-storm", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("st")));
    cfg.listener = Some(listener.clone());
    let client = Client::new(cfg);
    client.join().await.unwrap();

    // Push initial state snapshot.
    if let Some(ev_tx) = conn.active_ev.lock().unwrap().first() {
        let mut raw = Vec::new();
        SfuEvent::CallState(CallState {
            epoch: 1,
            version: 1,
            is_snapshot: true,
            participants: (1..=10)
                .map(|id| Participant {
                    participant_id: id,
                    user_id: format!("u{id}"),
                    session_id: format!("s{id}"),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
        .encode_frame_into(&mut raw)
        .unwrap();
        let _ = ev_tx.send(Ok(raw));
    }

    // 16 concurrent tasks hammering publish, subscribe, send_rtp, resolve_ssrc, snapshot,
    // with random immediate future drops via short timeouts.
    let mut set = tokio::task::JoinSet::new();
    for worker in 0..16u32 {
        let c = client.clone();
        set.spawn(async move {
            for iter in 0..40u32 {
                match (worker + iter) % 5 {
                    0 => {
                        let f = c.publish(vec![Track {
                            track_id: (iter % 8) + 1,
                            track_type: TrackType::Audio,
                            ..Default::default()
                        }]);
                        if iter % 3 == 0 {
                            let _ = tokio::time::timeout(Duration::from_micros(50), f).await;
                        } else {
                            let _ = f.await;
                        }
                    }
                    1 => {
                        let f = c.subscribe(vec![TrackSubscription {
                            participant_id: (iter % 10) + 1,
                            track_id: 1,
                            ..Default::default()
                        }]);
                        if iter % 3 == 0 {
                            let _ = tokio::time::timeout(Duration::from_micros(50), f).await;
                        } else {
                            let _ = f.await;
                        }
                    }
                    2 => {
                        let _ = c.send_rtp(b"\x80\x60\x00\x01\x00\x00\x00\x01\x11\x22\x33\x44");
                    }
                    3 => {
                        let _ = c.resolve_ssrc(1000 + iter);
                    }
                    _ => {
                        let _ = c.snapshot();
                    }
                }
                tokio::task::yield_now().await;
            }
        });
    }

    // Stream deltas and CustomEvent ticks concurrently while storm runs.
    let ev_tx_opt = conn.active_ev.lock().unwrap().first().cloned();
    let feed = tokio::spawn(async move {
        if let Some(ev_tx) = ev_tx_opt {
            for v in 2..=30u32 {
                let mut raw = Vec::new();
                SfuEvent::CallState(CallState {
                    epoch: 1,
                    version: v,
                    participants: vec![Participant {
                        participant_id: (v % 10) + 1,
                        backstage: v % 2 == 0,
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .encode_frame_into(&mut raw)
                .unwrap();
                if ev_tx.send(Ok(raw)).is_err() {
                    break;
                }
                let mut raw_ce = Vec::new();
                SfuEvent::CustomEvent(CustomEvent {
                    name: "call.telemetry".into(),
                    data: format!("{v}").into_bytes(),
                })
                .encode_frame_into(&mut raw_ce)
                .unwrap();
                let _ = ev_tx.send(Ok(raw_ce));
                tokio::task::yield_now().await;
            }
        }
    });

    // Leave mid-storm and assert clean shutdown + zero task leaks/panics.
    tokio::task::yield_now().await;
    client.leave(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), feed)
        .await
        .unwrap()
        .unwrap();
    while let Some(res) = tokio::time::timeout(Duration::from_secs(3), set.join_next())
        .await
        .unwrap()
    {
        res.unwrap();
    }
    assert_eq!(client.state(), ClientState::Closed);
    assert_eq!(listener.close_count.load(Ordering::Acquire), 1);
    drop(client);
    let total_created = created_writers.load(Ordering::Acquire);
    assert!(total_created >= 1);
    wait_for("all writers dropped after leave + drop", || {
        dropped_writers.load(Ordering::Acquire) == total_created
    })
    .await;
}

#[tokio::test]
async fn stress_real_quic_backpressure_and_multi_hop_migration() {
    let (roots, scfg) = loopback_tls();
    let qscfg = quinn::crypto::rustls::QuicServerConfig::try_from(scfg).unwrap();
    let srv_cfg = quinn::ServerConfig::with_crypto(Arc::new(qscfg));

    let ep0 = quinn::Endpoint::server(srv_cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
    let ep1 = quinn::Endpoint::server(srv_cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
    let ep2 = quinn::Endpoint::server(srv_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let addr0 = ep0.local_addr().unwrap();
    let addr1 = ep1.local_addr().unwrap();
    let addr2 = ep2.local_addr().unwrap();

    let spawn_hop = |ep: quinn::Endpoint,
                     hop: u8,
                     next_url: Option<String>,
                     stats_out: tokio::sync::oneshot::Sender<bool>| {
        tokio::spawn(async move {
            let conn = ep.accept().await.unwrap().await.unwrap();
            let (mut send, mut recv) = conn.accept_bi().await.unwrap();
            let mut framer = VarintFrameReader::new();
            let mut chunk = [0u8; 4096];
            let mut frame = Vec::new();
            let mut out = Vec::new();
            let mut tx = Vec::new();

            loop {
                let n = recv.read(&mut chunk).await.unwrap().unwrap();
                framer.push(&chunk[..n]);
                if framer.next_frame_into(&mut frame).unwrap() {
                    break;
                }
            }
            attached_ev(1, 1, format!("hop-{hop}").as_bytes())
                .encode_frame_into(&mut out)
                .unwrap();
            write_varint_frame_into(&out, &mut tx).unwrap();
            send.write_all(&tx).await.unwrap();

            // Blast 20 Flow-3 unreliable CustomEvent datagrams (slow listener sleeps 5ms each) +
            // echo RTP packets back with hop tag.
            let dg_conn = conn.clone();
            let dg_task = tokio::spawn(async move {
                let base_seq = (hop as u32 + 1) * 100;
                for i in 0..20u32 {
                    let mut ev_raw = Vec::new();
                    let mut dg = Vec::new();
                    encode_custom_event_payload_into(
                        "call.telemetry",
                        &format!("{}", base_seq + i).into_bytes(),
                        false,
                        &mut ev_raw,
                    )
                    .unwrap();
                    encode_flow_into(FLOW_EPHEMERAL, &ev_raw, &mut dg).unwrap();
                    let _ = dg_conn.send_datagram(Bytes::from(dg));
                }
                while let Ok(d) = dg_conn.read_datagram().await {
                    if let Ok((FLOW_RTP, _)) = decode_flow(&d) {
                        let _ = dg_conn.send_datagram(d);
                    }
                }
            });

            let expected_close = if next_url.is_some() {
                CloseCode::Replaced
            } else {
                CloseCode::Leave
            };
            if let Some(url) = next_url {
                // Wait briefly for client to send one Publish before migrating.
                let _ = tokio::time::timeout(Duration::from_secs(2), async {
                    while let Ok(Some(n)) = recv.read(&mut chunk).await {
                        framer.push(&chunk[..n]);
                        if framer.next_frame_into(&mut frame).unwrap() {
                            break;
                        }
                    }
                })
                .await;
                out.clear();
                tx.clear();
                SfuEvent::Migrate(Migrate {
                    url,
                    resume_token: format!("mig-to-{}", hop + 1).into_bytes(),
                    deadline_ms: 5000,
                    reason: GoAwayReason::Rebalance,
                })
                .encode_frame_into(&mut out)
                .unwrap();
                write_varint_frame_into(&out, &mut tx).unwrap();
                send.write_all(&tx).await.unwrap();
            }

            let mut saw_expected = false;
            while let Ok(Some(n)) = recv.read(&mut chunk).await {
                framer.push(&chunk[..n]);
                while framer.next_frame_into(&mut frame).unwrap() {
                    if matches!(
                        SfuRequest::decode(&frame).unwrap().unwrap(),
                        SfuRequest::Close(Close { code }) if code == expected_close
                    ) {
                        saw_expected = true;
                    }
                }
                if saw_expected {
                    break;
                }
            }
            dg_task.abort();
            let _ = send.finish();
            let _ = stats_out.send(saw_expected);
        })
    };

    let (leave0_tx, leave0_rx) = tokio::sync::oneshot::channel();
    let (leave1_tx, leave1_rx) = tokio::sync::oneshot::channel();
    let (leave2_tx, leave2_rx) = tokio::sync::oneshot::channel();
    let h0 = spawn_hop(ep0, 0, Some(addr1.to_string()), leave0_tx);
    let h1 = spawn_hop(ep1, 1, Some(addr2.to_string()), leave1_tx);
    let h2 = spawn_hop(ep2, 2, None, leave2_tx);

    struct QuicConnector(Arc<rustls::RootCertStore>);
    impl Connector for QuicConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            Box::pin(async move {
                let (link, media) = dial_quic(target, "localhost", &self.0).await?;
                Ok((link, Some(media)))
            })
        }
    }

    struct SlowEventListener {
        attached_count: AtomicU32,
        events: Mutex<Vec<String>>,
    }
    impl Listener for SlowEventListener {
        fn on_attached(&self, _info: AttachedInfo) {
            self.attached_count.fetch_add(1, Ordering::AcqRel);
        }
        fn on_custom_event(&self, ev: CustomEvent) {
            // Simulate a slow ephemeral consumer (5ms blocking).
            std::thread::sleep(Duration::from_millis(5));
            self.events.lock().unwrap().push(ev.name);
        }
    }

    let listener = Arc::new(SlowEventListener {
        attached_count: AtomicU32::new(0),
        events: Mutex::new(Vec::new()),
    });
    let sink = Arc::new(LoopbackMediaSink::default());
    let mut cfg = ClientConfig::new(
        addr0.to_string(),
        "default:quic-stress",
        Arc::new(QuicConnector(roots)),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("qs")));
    cfg.listener = Some(listener.clone());
    let client = Client::new(cfg);
    client.set_media_sink(Some(sink.clone()));
    client.join().await.unwrap();

    // Trigger hop 0 -> hop 1.
    client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Audio,
            ..Default::default()
        }])
        .await
        .unwrap();
    wait_for("attached to hop 1", || {
        listener.attached_count.load(Ordering::Acquire) >= 2
    })
    .await;

    // Trigger hop 1 -> hop 2.
    client
        .publish(vec![Track {
            track_id: 2,
            track_type: TrackType::Audio,
            ..Default::default()
        }])
        .await
        .unwrap();
    wait_for("attached to hop 2", || {
        listener.attached_count.load(Ordering::Acquire) >= 3
    })
    .await;

    // Retired hops 0 & 1 must BOTH have received Close(LEAVE) cleanly before EOF.
    assert!(
        tokio::time::timeout(Duration::from_secs(3), leave0_rx)
            .await
            .unwrap()
            .unwrap(),
        "hop 0 must receive Close(LEAVE)"
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(3), leave1_rx)
            .await
            .unwrap()
            .unwrap(),
        "hop 1 must receive Close(LEAVE)"
    );

    // Send 10 valid RTP v2 packets on hop 2 and assert they echo promptly despite
    // the 5ms slow on_custom_event consumer (proving ephemeral offload works).
    let before = sink.rtp.lock().unwrap().len();
    for seq in 0u16..10 {
        let mut pkt = [0x80u8, 0x60, 0, 0, 0, 0, 0, 1, 0xde, 0xad, 0xbe, 0xef];
        pkt[2..4].copy_from_slice(&seq.to_be_bytes());
        assert!(client.send_rtp(&pkt));
    }
    wait_for("all 10 RTP packets echoed on hop 2", || {
        sink.rtp.lock().unwrap().len() >= before + 10
    })
    .await;
    assert!(listener
        .events
        .lock()
        .unwrap()
        .iter()
        .all(|n| n == "call.telemetry"));

    client.leave(None).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(3), leave2_rx)
            .await
            .unwrap()
            .unwrap(),
        "hop 2 must receive Close(LEAVE)"
    );
    tokio::time::timeout(Duration::from_secs(2), h0)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), h1)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), h2)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn migrate_source_eof_and_drain_do_not_abort_and_fallback_to_target() {
    // Part A: source SFU sends Drain mid-handover; healthy migration to SFU-B completes.
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    let mut sfu_b = conn.push_link("wss://sfu-b.example/signal/v2");

    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-src-loss", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"r1"));
    join_task.await.unwrap().unwrap();

    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::ShuttingDown,
    }));
    // Wait until SFU-B receives Attach, then kill SFU-A with Close(Drain) before SFU-B replies.
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Drain,
    }));
    // Now SFU-B replies Attached; handover MUST still succeed without aborting!
    sfu_b.send_event(&attached_ev(1, 0, b"r-b"));
    wait_for("handover completed despite source Drain", || {
        listener.attached.lock().unwrap().len() == 2 && client.state() == ClientState::Attached
    })
    .await;
    assert_eq!(listener.close_count.load(Ordering::Acquire), 0);

    // Part B: source EOF mid-handover when SFU-C also fails -> reconnects to SFU-C,
    // then falls back to cfg.url (sfu-a:443) after 2 primary failures.
    let mut sfu_c_fail1 = conn.push_link("wss://sfu-c.example/signal/v2");
    let mut sfu_c_fail2 = conn.push_link("wss://sfu-c.example/signal/v2");
    let mut sfu_c_fail3 = conn.push_link("wss://sfu-c.example/signal/v2");
    let mut entrypoint = conn.push_link("sfu-a:443");

    sfu_b.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-c.example/signal/v2".into(),
        resume_token: b"mig-c".to_vec(),
        deadline_ms: 100,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_c_fail1.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    // Source SFU-B drops with EOF while SFU-C rejects with Unavailable.
    sfu_b.drop_link();
    sfu_c_fail1.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Unavailable,
    }));
    // Reconnect tries SFU-C twice, then alternates to cfg.url (sfu-a:443).
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_c_fail2.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_c_fail2.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Unavailable,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_c_fail3.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_c_fail3.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Unavailable,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), entrypoint.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    entrypoint.send_event(&attached_ev(1, 0, b"r-ep"));
    wait_for("recovered on entrypoint cfg.url", || {
        listener.attached.lock().unwrap().len() == 3 && client.state() == ClientState::Attached
    })
    .await;
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn migrate_retries_transient_error_within_deadline() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    conn.push_err(
        "wss://sfu-b.example/signal/v2",
        SignalError::Unavailable("blip".into()),
    );
    let mut sfu_b = conn.push_link("wss://sfu-b.example/signal/v2");

    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-retry", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"r1"));
    join_task.await.unwrap().unwrap();

    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-retry".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_b.send_event(&attached_ev(1, 0, b"r2"));
    wait_for("retry attempt 2 succeeded", || {
        listener.attached.lock().unwrap().len() == 2 && client.state() == ClientState::Attached
    })
    .await;
    assert_eq!(
        conn.seen_targets(),
        vec![
            "sfu-a:443",
            "wss://sfu-b.example/signal/v2",
            "wss://sfu-b.example/signal/v2"
        ]
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn migrate_supersedes_in_flight_handover() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    let mut sfu_b = conn.push_link("wss://sfu-b.example/signal/v2");
    let mut sfu_c = conn.push_link("wss://sfu-c.example/signal/v2");

    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-super", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"r1"));
    join_task.await.unwrap().unwrap();

    // First Migrate to SFU-B stalls awaiting Attached.
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 5000,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));

    // Second Migrate to SFU-C supersedes SFU-B while still in Handover.
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-c.example/signal/v2".into(),
        resume_token: b"mig-c".to_vec(),
        deadline_ms: 5000,
        reason: GoAwayReason::ShuttingDown,
    }));
    match tokio::time::timeout(Duration::from_secs(2), sfu_c.req_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        SfuRequest::Attach(a) => match a.mode {
            Some(AttachMode::Resume(r)) => assert_eq!(r.token, b"mig-c"),
            other => panic!("expected Resume on superseding migrate, got {other:?}"),
        },
        other => panic!("expected Attach, got {other:?}"),
    }
    // Give SFU-B and SFU-C distinct session IDs so a stale B winning fails loudly.
    sfu_b.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-b-stale".into(),
        resume_token: b"r-b-stale".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    }));
    sfu_c.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-c-winner".into(),
        resume_token: b"r-c".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    }));
    wait_for("SFU-C installed", || {
        listener.attached.lock().unwrap().len() == 2 && client.state() == ClientState::Attached
    })
    .await;
    assert_eq!(
        listener.attached.lock().unwrap()[1].session_id,
        "sess-c-winner"
    );
    client
        .publish(vec![Track {
            track_id: 7,
            track_type: TrackType::Audio,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_c.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Publish(_)
    ));
    assert_eq!(
        conn.seen_targets(),
        vec![
            "sfu-a:443",
            "wss://sfu-b.example/signal/v2",
            "wss://sfu-c.example/signal/v2"
        ]
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn migrate_cross_sfu_resume_expired_falls_back_to_cold_join_and_sends_leave() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    let mut sfu_b_resume = conn.push_link("wss://sfu-b.example/signal/v2");
    let mut sfu_b_join = conn.push_link("wss://sfu-b.example/signal/v2");

    let tokens = Arc::new(FixedTokens::new("jwt"));
    let listener = Arc::new(RecordingListener::default());
    // Explicit migrate_policy approves the cross-host target so ResumeExpired falls back to cold Join.
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-resexp", conn);
    cfg.tokens = Some(tokens.clone());
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = Some(Arc::new(|target| target == "wss://sfu-b.example/signal/v2"));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-a".into(),
        resume_token: b"r-a".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();

    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-expired".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b_resume.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(a) if matches!(a.mode, Some(AttachMode::Resume(_)))
    ));
    sfu_b_resume.send_event(&SfuEvent::Close(Close {
        code: CloseCode::ResumeExpired,
    }));

    match tokio::time::timeout(Duration::from_secs(2), sfu_b_join.req_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        SfuRequest::Attach(a) => match a.mode {
            Some(AttachMode::Join(j)) => assert_eq!(j.token, b"jwt-2"),
            other => panic!("expected cold Join after ResumeExpired, got {other:?}"),
        },
        other => panic!("expected Attach, got {other:?}"),
    }
    // Different session_id ("sess-b" != "sess-a") -> old link receives Close(LEAVE).
    sfu_b_join.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-b".into(),
        resume_token: b"r-b".to_vec(),
        self_participant_id: 2,
        epoch: 1,
        ..Default::default()
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_a.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Close(Close {
            code: CloseCode::Leave
        })
    ));
    assert_eq!(tokens.calls.load(Ordering::Acquire), 2);
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn migrate_cross_host_resume_expired_without_policy_never_sends_fresh_jwt() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");

    let tokens = Arc::new(FixedTokens::new("jwt"));
    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-resexp-untrusted", conn.clone());
    cfg.tokens = Some(tokens.clone());
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = None;
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-a".into(),
        resume_token: b"r-a".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();
    assert_eq!(tokens.calls.load(Ordering::Acquire), 1);

    // Cross-host Migrate with migrate_policy = None MUST be blocked before dialing
    // (never connects to untrusted host and never requests/forwards a fresh JWT).
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://untrusted.example/signal/v2".into(),
        resume_token: b"mig-expired".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(client.state(), ClientState::Attached);
    assert_eq!(conn.seen_targets(), vec!["sfu-a:443"]);
    assert_eq!(
        tokens.calls.load(Ordering::Acquire),
        1,
        "token provider must NOT be called for untrusted cross-host target"
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn migrate_cross_host_resume_expired_source_lost_falls_back_to_entrypoint() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    let mut entry_rejoin = conn.push_link("sfu-a:443");

    let tokens = Arc::new(FixedTokens::new("jwt"));
    let mut cfg = ClientConfig::new(
        "sfu-a:443",
        "default:call-resexp-untrusted-drop",
        conn.clone(),
    );
    cfg.tokens = Some(tokens.clone());
    cfg.migrate_policy = None;
    cfg.reconnect_backoff = Duration::from_millis(10);
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-a".into(),
        resume_token: b"r-a".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();
    assert_eq!(tokens.calls.load(Ordering::Acquire), 1);

    // Cross-host Migrate without policy is blocked before dialing; dropping source
    // reconnects directly to cfg.url ("sfu-a:443").
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://untrusted.example/signal/v2".into(),
        resume_token: b"mig-expired".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(conn.seen_targets(), vec!["sfu-a:443"]);
    sfu_a.drop_link();

    // Reconnect stays on cfg.url ("sfu-a:443"), never dialing untrusted.example.
    match tokio::time::timeout(Duration::from_secs(2), entry_rejoin.req_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        SfuRequest::Attach(a) => match a.mode {
            Some(AttachMode::Resume(_)) | Some(AttachMode::Join(_)) => {}
            other => panic!("expected Attach on entrypoint, got {other:?}"),
        },
        other => panic!("expected Attach on entrypoint, got {other:?}"),
    }
    entry_rejoin.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-a2".into(),
        resume_token: b"r-a2".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    }));
    wait_for("reconnected to entrypoint", || {
        client.state() == ClientState::Attached
    })
    .await;
    assert_eq!(tokens.calls.load(Ordering::Acquire), 1);
    assert_eq!(conn.seen_targets(), vec!["sfu-a:443", "sfu-a:443"]);
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn reconnect_dead_active_url_alternates_to_entrypoint() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    let mut sfu_b = conn.push_link("wss://sfu-b.example/signal/v2");
    conn.push_err(
        "wss://sfu-b.example/signal/v2",
        SignalError::Unavailable("down 1".into()),
    );
    conn.push_err(
        "wss://sfu-b.example/signal/v2",
        SignalError::Unavailable("down 2".into()),
    );
    let mut entry = conn.push_link("sfu-a:443");

    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-ep", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.listener = Some(listener.clone());
    cfg.reconnect_backoff = Duration::from_millis(10);
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"r1"));
    join_task.await.unwrap().unwrap();

    // Migrate to SFU-B first so active_url != cfg.url.
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_b.send_event(&attached_ev(1, 0, b"r-b"));
    wait_for("attached to sfu-b", || {
        listener.attached.lock().unwrap().len() == 2
    })
    .await;

    // Kill SFU-B -> reconnect tries SFU-B twice, then heals via cfg.url (sfu-a:443).
    sfu_b.drop_link();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), entry.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    entry.send_event(&attached_ev(1, 0, b"r-healed"));
    wait_for("healed on entrypoint", || {
        listener.attached.lock().unwrap().len() == 3 && client.state() == ClientState::Attached
    })
    .await;
    assert_eq!(
        conn.seen_targets(),
        vec![
            "sfu-a:443",
            "wss://sfu-b.example/signal/v2",
            "wss://sfu-b.example/signal/v2",
            "wss://sfu-b.example/signal/v2",
            "sfu-a:443",
        ]
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn send_rtp_bytes_and_rtcp_bytes_zero_alloc_validation() {
    let (roots, scfg) = loopback_tls();
    let qscfg = quinn::crypto::rustls::QuicServerConfig::try_from(scfg).unwrap();
    let srv_cfg = quinn::ServerConfig::with_crypto(Arc::new(qscfg));
    let ep = quinn::Endpoint::server(srv_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = ep.local_addr().unwrap();

    let (got_rtp_tx, mut got_rtp_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let (got_rtcp_tx, mut got_rtcp_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let srv = tokio::spawn(async move {
        let conn = ep.accept().await.unwrap().await.unwrap();
        let (mut send, mut recv) = conn.accept_bi().await.unwrap();
        let mut framer = VarintFrameReader::new();
        let mut chunk = [0u8; 4096];
        let mut frame = Vec::new();
        let mut out = Vec::new();
        let mut tx = Vec::new();
        loop {
            let n = recv.read(&mut chunk).await.unwrap().unwrap();
            framer.push(&chunk[..n]);
            if framer.next_frame_into(&mut frame).unwrap() {
                break;
            }
        }
        attached_ev(1, 1, b"zb")
            .encode_frame_into(&mut out)
            .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        send.write_all(&tx).await.unwrap();

        let dg_conn = conn.clone();
        let dg_task = tokio::spawn(async move {
            while let Ok(d) = dg_conn.read_datagram().await {
                if let Ok((flow, body)) = decode_flow(&d) {
                    match flow {
                        FLOW_RTP => {
                            let _ = got_rtp_tx.send(body.to_vec());
                        }
                        FLOW_RTCP => {
                            let _ = got_rtcp_tx.send(body.to_vec());
                        }
                        _ => {}
                    }
                }
            }
        });
        while let Ok(Some(n)) = recv.read(&mut chunk).await {
            framer.push(&chunk[..n]);
            while framer.next_frame_into(&mut frame).unwrap() {
                if matches!(
                    SfuRequest::decode(&frame).unwrap().unwrap(),
                    SfuRequest::Close(Close {
                        code: CloseCode::Leave
                    })
                ) {
                    dg_task.abort();
                    let _ = send.finish();
                    return;
                }
            }
        }
    });

    struct QuicConnector(Arc<rustls::RootCertStore>);
    impl Connector for QuicConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            Box::pin(async move {
                let (link, media) = dial_quic(target, "localhost", &self.0).await?;
                Ok((link, Some(media)))
            })
        }
    }

    let mut cfg = ClientConfig::new(
        addr.to_string(),
        "default:zero-bytes",
        Arc::new(QuicConnector(roots)),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("zb")));
    let client = Client::new(cfg);
    client.join().await.unwrap();

    // Valid zero-alloc RTP (flow 0) and RTCP (flow 1).
    // Warm up internal quinn send queue once before measuring allocations.
    assert!(client.send_rtp_bytes(Bytes::from_static(
        b"\x00\x80\x60\x00\x01\x00\x00\x00\x01\x11\x22\x33\x44"
    )));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), got_rtp_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        b"\x80\x60\x00\x01\x00\x00\x00\x01\x11\x22\x33\x44"
    );

    // Valid large RTP/RTCP sends must perform zero payload-copy allocations.
    let mut big_rtp = vec![0u8; 513];
    big_rtp[0] = 0x00;
    big_rtp[1] = 0x80;
    big_rtp[2] = 0x60;
    let big_rtp_bytes = Bytes::from(big_rtp);
    let (ok_rtp, _cnt_rtp, max_rtp_alloc) = measure_allocs(|| client.send_rtp_bytes(big_rtp_bytes));
    assert!(ok_rtp);
    assert!(
        max_rtp_alloc < 512,
        "unexpected payload-sized allocation during send_rtp_bytes: {max_rtp_alloc}"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), got_rtp_rx.recv())
            .await
            .unwrap()
            .unwrap()
            .len(),
        512
    );

    let rtcp = Bytes::from_static(b"\x01\x80\xc9\x00\x01\x11\x22\x33\x44");
    let (ok_rtcp, _cnt_rtcp, max_rtcp_alloc) = measure_allocs(|| client.send_rtcp_bytes(rtcp));
    assert!(ok_rtcp);
    assert!(
        max_rtcp_alloc < 256,
        "unexpected allocation during send_rtcp_bytes: {max_rtcp_alloc}"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), got_rtcp_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        b"\x80\xc9\x00\x01\x11\x22\x33\x44"
    );

    // Wrong flow byte, empty payload, empty buffer, and oversized buffer all rejected
    // with ZERO heap allocations on the boolean failure paths.
    let mut huge = vec![0u8; 64 * 1024];
    huge[0] = 0x00;
    let huge_bytes = Bytes::from(huge);
    let (r1, a1, _) = measure_allocs(|| {
        client.send_rtp_bytes(Bytes::from_static(
            b"\x01\x80\x60\x00\x01\x00\x00\x00\x01\x11\x22\x33\x44",
        ))
    });
    let (r2, a2, _) = measure_allocs(|| {
        client.send_rtcp_bytes(Bytes::from_static(b"\x00\x80\xc9\x00\x01\x11\x22\x33\x44"))
    });
    let (r3, a3, _) = measure_allocs(|| client.send_rtp_bytes(Bytes::new()));
    let (r4, a4, _) = measure_allocs(|| client.send_rtp_bytes(Bytes::from_static(&[0x00])));
    let (r5, a5, _) = measure_allocs(|| client.send_rtcp_bytes(Bytes::from_static(&[0x01])));
    let (r6, a6, _) = measure_allocs(|| client.send_rtp_bytes(huge_bytes));
    assert!(!r1 && !r2 && !r3 && !r4 && !r5 && !r6);
    assert_eq!(
        (a1, a2, a3, a4, a5, a6),
        (0, 0, 0, 0, 0, 0),
        "failure paths must not allocate"
    );

    client.leave(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), srv)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn connection_state_changed_delta_callbacks_and_network_changed() {
    use media_signal::StateDelta;

    #[derive(Default)]
    struct ErgonomicListener {
        transitions: Mutex<Vec<(ClientState, ClientState)>>,
        saw_after_closed: AtomicBool,
        closed: AtomicBool,
        deltas: Mutex<Vec<StateDelta>>,
    }
    impl Listener for ErgonomicListener {
        fn wants_state_snapshots(&self) -> bool {
            false
        }
        fn wants_state_deltas(&self) -> bool {
            true
        }
        fn on_state_delta(&self, delta: StateDelta) {
            self.deltas.lock().unwrap().push(delta);
        }
        fn on_connection_state_changed(&self, from: ClientState, to: ClientState) {
            if self.closed.load(Ordering::Acquire) {
                self.saw_after_closed.store(true, Ordering::Release);
            }
            self.transitions.lock().unwrap().push((from, to));
        }
        fn on_closed(&self, _code: CloseCode) {
            self.closed.store(true, Ordering::Release);
        }
    }

    let conn = Arc::new(ScriptedConnector::new());
    let mut srv1 = conn.push_link("sfu1:443");
    let mut srv2 = conn.push_link("sfu1:443");
    let listener = Arc::new(ErgonomicListener::default());

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-erg", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.listener = Some(listener.clone());
    let client = Client::new(cfg);

    // network_changed() is a no-op while Idle.
    client.network_changed();
    assert_eq!(client.state(), ClientState::Idle);
    assert!(conn.seen_targets().is_empty());

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        srv1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    srv1.send_event(&attached_ev(1, 1, b"r1"));
    srv1.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 1,
            user_id: "u1".into(),
            session_id: "s1".into(),
            ..Default::default()
        }],
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();
    wait_for("initial delta received", || {
        listener.deltas.lock().unwrap().len() == 1
    })
    .await;
    assert!(listener.deltas.lock().unwrap()[0].is_snapshot);

    // network_changed() while Attached triggers make-before-break handover on active_url.
    client.network_changed();
    match tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        SfuRequest::Attach(a) => match a.mode {
            Some(AttachMode::Resume(r)) => assert_eq!(r.token, b"r1"),
            other => panic!("expected Resume on network_changed, got {other:?}"),
        },
        other => panic!("expected Attach on network_changed, got {other:?}"),
    }
    srv2.send_event(&attached_ev(1, 1, b"r2"));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), srv1.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Close(Close {
            code: CloseCode::Replaced
        })
    ));
    wait_for("back to Attached after network_changed", || {
        client.state() == ClientState::Attached
    })
    .await;

    client.leave(None).await.unwrap();
    // network_changed() is a no-op while Closed.
    client.network_changed();
    assert_eq!(conn.seen_targets(), vec!["sfu1:443", "sfu1:443"]);
    assert!(!listener.saw_after_closed.load(Ordering::Acquire));
    assert_eq!(
        *listener.transitions.lock().unwrap(),
        vec![
            (ClientState::Idle, ClientState::Connecting),
            (ClientState::Connecting, ClientState::Attached),
            (ClientState::Attached, ClientState::Handover),
            (ClientState::Handover, ClientState::Attached),
            (ClientState::Attached, ClientState::Closed),
        ]
    );
}

#[tokio::test]
async fn round3_source_replaced_non_tokio_network_changed_and_policy_no_deadlock() {
    struct StateObservingListener {
        client: Mutex<Option<Client>>,
        epochs_on_attach_transition: Mutex<Vec<u32>>,
        close_count: AtomicU32,
    }
    impl Listener for StateObservingListener {
        fn on_connection_state_changed(&self, _from: ClientState, to: ClientState) {
            if to == ClientState::Attached {
                if let Some(c) = self.client.lock().unwrap().as_ref() {
                    self.epochs_on_attach_transition
                        .lock()
                        .unwrap()
                        .push(c.snapshot().epoch);
                }
            }
        }
        fn on_closed(&self, _code: CloseCode) {
            self.close_count.fetch_add(1, Ordering::AcqRel);
        }
    }

    let conn = Arc::new(ScriptedConnector::new());
    let mut srv1 = conn.push_link("sfu1:443");
    let mut srv2 = conn.push_link("sfu1:443");
    let listener = Arc::new(StateObservingListener {
        client: Mutex::new(None),
        epochs_on_attach_transition: Mutex::new(Vec::new()),
        close_count: AtomicU32::new(0),
    });

    let client_slot: Arc<Mutex<Option<Client>>> = Arc::new(Mutex::new(None));
    let policy_slot = Arc::clone(&client_slot);
    let mut cfg = ClientConfig::new("sfu1:443", "default:call-r3a", conn);
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.listener = Some(listener.clone());
    // Policy calling client.state() MUST NOT deadlock (evaluated outside self.mu).
    cfg.migrate_policy = Some(Arc::new(move |_| {
        if let Some(c) = policy_slot.lock().unwrap().as_ref() {
            let _ = c.state();
        }
        true
    }));
    let client = Client::new(cfg);
    *listener.client.lock().unwrap() = Some(client.clone());
    *client_slot.lock().unwrap() = Some(client.clone());

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        srv1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    srv1.send_event(&attached_ev(5, 1, b"r1"));
    join_task.await.unwrap().unwrap();
    // Attached transition must observe committed epoch 5 (never 0).
    assert_eq!(
        *listener.epochs_on_attach_transition.lock().unwrap(),
        vec![5]
    );

    // Call network_changed() from a plain OS thread OUTSIDE Tokio runtime (must not panic).
    let c_thread = client.clone();
    std::thread::spawn(move || {
        c_thread.network_changed();
    })
    .join()
    .unwrap();

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    // Source SFU sends Replaced BEFORE target Attached arrives -> must preserve handover!
    srv1.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Replaced,
    }));
    srv2.send_event(&attached_ev(6, 1, b"r2"));
    wait_for("survived source Replaced during handover", || {
        client.state() == ClientState::Attached && client.snapshot().epoch == 6
    })
    .await;
    assert_eq!(listener.close_count.load(Ordering::Acquire), 0);
    assert_eq!(
        *listener.epochs_on_attach_transition.lock().unwrap(),
        vec![5, 6]
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn round3_staged_resync_zero_cursor_and_sfu_validation_parity() {
    use media_signal::proto::{Encoding, Layer};

    let conn = Arc::new(ScriptedConnector::new());
    let mut srv1 = conn.push_link("sfu1:443");
    let mut srv2 = conn.push_link("sfu1:443");

    let mut cfg = ClientConfig::new("sfu1:443", "default:call-r3b", conn);
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.reconnect_backoff = Duration::from_millis(10);
    let client = Client::new(cfg);

    // SFU structural validation parity: duplicate track_id, duplicate ssrc, pt > 127, rid > 16.
    assert!(client
        .publish(vec![
            Track {
                track_id: 1,
                track_type: TrackType::Audio,
                ..Default::default()
            },
            Track {
                track_id: 1,
                track_type: TrackType::Audio,
                ..Default::default()
            },
        ])
        .await
        .is_err());
    assert!(client
        .publish(vec![Track {
            track_id: 2,
            track_type: TrackType::Video,
            layers: vec![
                Layer {
                    ssrc: 1234,
                    ..Default::default()
                },
                Layer {
                    ssrc: 1234,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }])
        .await
        .is_err());
    assert!(client
        .publish(vec![Track {
            track_id: 3,
            track_type: TrackType::Audio,
            encodings: vec![Encoding {
                payload_type: 128,
                ..Default::default()
            }],
            ..Default::default()
        }])
        .await
        .is_err());
    assert!(client
        .publish(vec![Track {
            track_id: 4,
            track_type: TrackType::Video,
            layers: vec![Layer {
                rid: "abcdefghijklmnopq".into(), // 17 bytes
                ..Default::default()
            }],
            ..Default::default()
        }])
        .await
        .is_err());
    assert!(client
        .subscribe(vec![TrackSubscription {
            participant_id: 1,
            track_id: 1,
            rid: "abcdefghijklmnopq".into(),
            ..Default::default()
        }])
        .await
        .is_err());

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        srv1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    // Send a noncontiguous staged CallState before Attached -> triggers immediate resync!
    srv1.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        chunk_index: 2,
        more_chunks: false,
        ..Default::default()
    }));
    srv1.send_event(&attached_ev(1, 1, b"r1"));
    join_task.await.unwrap().unwrap();

    // Must immediately reconnect with sentinel Resume(0, 0).
    match tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        SfuRequest::Attach(a) => match a.mode {
            Some(AttachMode::Resume(r)) => assert_eq!((r.epoch, r.state_version), (0, 0)),
            other => panic!("expected Resume(0, 0) on resync, got {other:?}"),
        },
        other => panic!("expected Attach, got {other:?}"),
    }
    srv2.send_event(&attached_ev(1, 2, b"r2"));
    wait_for("resynced to srv2", || {
        client.state() == ClientState::Attached
    })
    .await;
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn round3_cross_host_unauth_blocks_fresh_jwt_and_client_closed_connector_rolls_back() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    conn.push_err("wss://sfu-a:443/signal/v2", SignalError::ClientClosed);
    let mut entry = conn.push_link("sfu-a:443");

    let tokens = Arc::new(FixedTokens::new("jwt"));
    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-r3c", conn.clone());
    cfg.tokens = Some(tokens.clone());
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = None;
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"r1"));
    join_task.await.unwrap().unwrap();

    // Connector returning ClientClosed while client is open MUST roll back to Attached.
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-a:443/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    wait_for("rolled back after spurious ClientClosed", || {
        conn.seen_targets().len() == 2 && client.state() == ClientState::Attached
    })
    .await;

    // Cross-host Migrate without policy MUST be blocked before dialing sfu-c;
    // after source death client reconnects directly to entrypoint (sfu-a:443).
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-c.example/signal/v2".into(),
        resume_token: b"mig-c".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        conn.seen_targets(),
        vec!["sfu-a:443", "wss://sfu-a:443/signal/v2"]
    );
    sfu_a.drop_link();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), entry.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    entry.send_event(&attached_ev(1, 0, b"r-ep"));
    wait_for(
        "healed on entrypoint after cross-host migrate blocked",
        || listener.attached.lock().unwrap().len() == 2 && client.state() == ClientState::Attached,
    )
    .await;
    assert_eq!(tokens.calls.load(Ordering::Acquire), 1);
    client.leave(None).await.unwrap();
}

// =============================================================================
// Handover, Migration & Subscription Edge-Case Tests
// =============================================================================

#[tokio::test]
async fn cross_host_unauth_retry_never_forwards_fresh_jwt_to_rejected_host() {
    // P1 #1: Cross-host Migrate to unapproved sfu-b without policy is blocked before
    // dialing; when source dies and entrypoint fails transiently, retries stay on entrypoint.
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("wss://entry.example/signal/v2");
    conn.push_err(
        "wss://entry.example/signal/v2",
        SignalError::Unavailable("ep blip".into()),
    );
    let mut entry2 = conn.push_link("wss://entry.example/signal/v2");

    let tokens = Arc::new(FixedTokens::new("jwt"));
    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new(
        "wss://entry.example/signal/v2",
        "default:call-r4-1",
        conn.clone(),
    );
    cfg.tokens = Some(tokens.clone());
    cfg.listener = Some(listener.clone());
    cfg.reconnect_backoff = Duration::from_millis(10);
    cfg.max_backoff = Duration::from_millis(20);
    let client = Client::new(cfg);

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"r1"));
    join.await.unwrap().unwrap();

    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(conn.seen_targets(), vec!["wss://entry.example/signal/v2"]);
    sfu_a.drop_link();

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), entry2.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    entry2.send_event(&attached_ev(1, 0, b"r2"));
    wait_for("attached on entrypoint retry", || {
        listener.attached.lock().unwrap().len() == 2 && client.state() == ClientState::Attached
    })
    .await;
    assert_eq!(
        conn.seen_targets(),
        vec![
            "wss://entry.example/signal/v2",
            "wss://entry.example/signal/v2",
            "wss://entry.example/signal/v2",
        ]
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn network_changed_uses_configured_entrypoint_trust_anchor() {
    // P1 #2: Without migrate_policy, cross-host Migrate entry -> sfu-b is blocked before
    // dialing so network_changed() only ever dials the configured entrypoint.
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("wss://entry.example/signal/v2");
    let mut entry_handover = conn.push_link("wss://entry.example/signal/v2");

    let tokens = Arc::new(FixedTokens::new("jwt"));
    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new(
        "wss://entry.example/signal/v2",
        "default:call-r4-2",
        conn.clone(),
    );
    cfg.tokens = Some(tokens.clone());
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = None;
    let client = Client::new(cfg);

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"r1"));
    join.await.unwrap().unwrap();

    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(conn.seen_targets(), vec!["wss://entry.example/signal/v2"]);

    client.network_changed();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), entry_handover.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(a) if matches!(a.mode, Some(AttachMode::Resume(_)))
    ));
    entry_handover.send_event(&attached_ev(1, 0, b"rep"));
    wait_for("healed on entry", || {
        listener.attached.lock().unwrap().len() == 2 && client.state() == ClientState::Attached
    })
    .await;
    assert_eq!(tokens.calls.load(Ordering::Acquire), 1);
    assert_eq!(
        conn.seen_targets(),
        vec![
            "wss://entry.example/signal/v2",
            "wss://entry.example/signal/v2",
        ]
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn superseded_migration_late_connect_does_not_bump_generation() {
    // P1 #3: Stalled connector for migration B completes AFTER migration C sent Attach;
    // B must NOT increment st.gen and wedge C in Handover.
    struct GatedBConnector {
        a: Mutex<Option<ReliableLink>>,
        b: Mutex<Option<ReliableLink>>,
        c: Mutex<Option<ReliableLink>>,
        b_started: Arc<tokio::sync::Notify>,
        b_release: Arc<tokio::sync::Notify>,
    }
    impl Connector for GatedBConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            Box::pin(async move {
                match target {
                    "wss://sfu-a.example/signal/v2" => {
                        Ok((self.a.lock().unwrap().take().unwrap(), None))
                    }
                    "wss://sfu-b.example/signal/v2" => {
                        self.b_started.notify_one();
                        self.b_release.notified().await;
                        Ok((self.b.lock().unwrap().take().unwrap(), None))
                    }
                    "wss://sfu-c.example/signal/v2" => {
                        Ok((self.c.lock().unwrap().take().unwrap(), None))
                    }
                    other => panic!("unexpected target {other}"),
                }
            })
        }
    }

    fn make_mock() -> (ReliableLink, MockServerConn) {
        let (ev_tx, ev_rx) = mpsc::unbounded_channel();
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let closed = Arc::new(AtomicBool::new(false));
        let link = ReliableLink {
            transport: "mock",
            reader: Box::new(MockReader { rx: ev_rx }),
            writer: Box::new(MockWriter {
                tx: req_tx,
                closed: Arc::clone(&closed),
            }),
        };
        (
            link,
            MockServerConn {
                req_rx,
                ev_tx,
                closed,
            },
        )
    }

    let (la, mut sfu_a) = make_mock();
    let (lb, _sfu_b) = make_mock();
    let (lc, mut sfu_c) = make_mock();
    let b_started = Arc::new(tokio::sync::Notify::new());
    let b_release = Arc::new(tokio::sync::Notify::new());
    let conn = Arc::new(GatedBConnector {
        a: Mutex::new(Some(la)),
        b: Mutex::new(Some(lb)),
        c: Mutex::new(Some(lc)),
        b_started: Arc::clone(&b_started),
        b_release: Arc::clone(&b_release),
    });

    let mut cfg = ClientConfig::new("wss://sfu-a.example/signal/v2", "default:call-r4-3", conn);
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"ra"));
    join.await.unwrap().unwrap();

    // Start migration B (blocked in connector).
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"rb".to_vec(),
        deadline_ms: 5000,
        reason: GoAwayReason::Rebalance,
    }));
    tokio::time::timeout(Duration::from_secs(2), b_started.notified())
        .await
        .unwrap();

    // Supersede with migration C; wait until C sends Attach.
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-c.example/signal/v2".into(),
        resume_token: b"rc".to_vec(),
        deadline_ms: 5000,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_c.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));

    // Release stalled B connector BEFORE replying Attached on C.
    b_release.notify_one();
    tokio::time::sleep(Duration::from_millis(20)).await;
    sfu_c.send_event(&attached_ev(1, 0, b"rc-ok"));
    wait_for("migration C attached despite late B connect", || {
        client.state() == ClientState::Attached
    })
    .await;
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn source_eof_in_handover_callback_and_reentrant_network_changed_fifo() {
    // P1 #5, P1 #6, P2 #15, P2 #19:
    // (a) Reentrant network_changed() inside initial State(Connecting, Attached) callback:
    //     join() returns Ok(()), client stays Attached on link 2, and State(Attached, Handover)
    //     + State(Handover, Attached) are delivered strictly BEFORE Attached(link 2).
    // (b) Source EOF inside State(Attached, Handover) callback preserves handover to B.
    struct ReentrantListener {
        client_slot: Mutex<Option<Client>>,
        log: Mutex<Vec<String>>,
        dropped_source_once: AtomicBool,
        reentered_once: AtomicBool,
        source_drop_tx: Mutex<Option<mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>>>,
    }
    impl Listener for ReentrantListener {
        fn on_connection_state_changed(&self, from: ClientState, to: ClientState) {
            self.log
                .lock()
                .unwrap()
                .push(format!("state:{from:?}->{to:?}"));
            if from == ClientState::Connecting
                && to == ClientState::Attached
                && !self.reentered_once.swap(true, Ordering::AcqRel)
            {
                if let Some(c) = self.client_slot.lock().unwrap().as_ref() {
                    c.network_changed();
                    // Give spawned fast handover a moment to finish while callback is active.
                    std::thread::sleep(Duration::from_millis(30));
                }
            }
            if from == ClientState::Attached
                && to == ClientState::Handover
                && !self.dropped_source_once.swap(true, Ordering::AcqRel)
                && self.reentered_once.load(Ordering::Acquire)
            {
                if let Some(tx) = self.source_drop_tx.lock().unwrap().take() {
                    let _ = tx.send(Err(SignalError::Eof));
                }
            }
        }
        fn on_attached(&self, info: AttachedInfo) {
            self.log
                .lock()
                .unwrap()
                .push(format!("attached:{}", info.session_id));
        }
    }

    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_1 = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu_2 = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu_3 = conn.push_link("wss://sfu-b.example/signal/v2");

    // Auto-answer link 2 Attach immediately so link 2 races inside the callback!
    let sfu_2_ev = sfu_2.ev_tx.clone();
    let sfu_2_responder = tokio::spawn(async move {
        if let Some(SfuRequest::Attach(_)) = sfu_2.req_rx.recv().await {
            let mut buf = Vec::new();
            SfuEvent::Attached(Attached {
                session_id: "sess-2".into(),
                resume_token: b"r2".to_vec(),
                self_participant_id: 1,
                epoch: 1,
                ..Default::default()
            })
            .encode_frame_into(&mut buf)
            .unwrap();
            let _ = sfu_2_ev.send(Ok(buf));
        }
    });

    let listener = Arc::new(ReentrantListener {
        client_slot: Mutex::new(None),
        log: Mutex::new(Vec::new()),
        dropped_source_once: AtomicBool::new(false),
        reentered_once: AtomicBool::new(false),
        source_drop_tx: Mutex::new(None),
    });
    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-r4-reent",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);
    *listener.client_slot.lock().unwrap() = Some(client.clone());

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    let mut raw1 = Vec::new();
    SfuEvent::Attached(Attached {
        session_id: "sess-1".into(),
        resume_token: b"r1".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    })
    .encode_frame_into(&mut raw1)
    .unwrap();
    sfu_1.ev_tx.send(Ok(raw1)).unwrap();

    // Must return Ok(()) even though link 2 superseded link 1 during join()'s callback!
    join.await.unwrap().unwrap();
    sfu_2_responder.await.unwrap();
    wait_for("attached on link 2", || {
        listener
            .log
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "attached:sess-2")
    })
    .await;

    let log = listener.log.lock().unwrap().clone();
    let idx_handover = log
        .iter()
        .position(|e| e == "state:Attached->Handover")
        .expect("missing Attached->Handover");
    let idx_back = log
        .iter()
        .position(|e| e == "state:Handover->Attached")
        .expect("missing Handover->Attached");
    let idx_att2 = log
        .iter()
        .position(|e| e == "attached:sess-2")
        .expect("missing attached:sess-2");
    assert!(
        idx_handover < idx_back && idx_back < idx_att2,
        "attached:sess-2 overtook state transitions: {log:?}"
    );

    // Part (b): Drop source inside State(Attached, Handover) callback during Migrate to sfu-b.
    *listener.source_drop_tx.lock().unwrap() = Some(sfu_2.ev_tx.clone());
    listener.dropped_source_once.store(false, Ordering::Release);
    sfu_2
        .ev_tx
        .send(Ok({
            let mut b = Vec::new();
            SfuEvent::Migrate(Migrate {
                url: "wss://sfu-b.example/signal/v2".into(),
                resume_token: b"rb".to_vec(),
                deadline_ms: 2000,
                reason: GoAwayReason::Rebalance,
            })
            .encode_frame_into(&mut b)
            .unwrap();
            b
        }))
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_3.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_3.send_event(&attached_ev(1, 0, b"rb-ok"));
    wait_for("migrated to sfu-b despite EOF in handover callback", || {
        client.state() == ClientState::Attached
            && listener
                .log
                .lock()
                .unwrap()
                .iter()
                .any(|e| e == "attached:sess-1-0")
    })
    .await;
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn join_cancel_during_reconcile_recovers_link() {
    // P1 #7: Cancelling join() while reconcile_desired flushes Publish must arm
    // WriteCancelGuard and trigger recovery instead of staying Attached with broken writer.
    struct StalledPublishWriter {
        tx: mpsc::UnboundedSender<SfuRequest>,
        publish_started: Arc<tokio::sync::Notify>,
        gate: Arc<tokio::sync::Notify>,
    }
    impl ReliableWriter for StalledPublishWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async move {
                let req = SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty"))?;
                if matches!(req, SfuRequest::Publish(_)) {
                    self.publish_started.notify_one();
                    self.gate.notified().await;
                }
                let _ = self.tx.send(req);
                Ok(())
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    let conn = Arc::new(ScriptedConnector::new());
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    let (req_tx, mut req_rx) = mpsc::unbounded_channel();
    let publish_started = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::new(tokio::sync::Notify::new());
    conn.push_custom_link(
        "wss://sfu-a.example/signal/v2",
        ReliableLink {
            transport: "mock",
            reader: Box::new(MockReader { rx: ev_rx }),
            writer: Box::new(StalledPublishWriter {
                tx: req_tx,
                publish_started: Arc::clone(&publish_started),
                gate: Arc::clone(&gate),
            }),
        },
    );
    let mut sfu_recover = conn.push_link("wss://sfu-a.example/signal/v2");

    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-r4-7",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    let client = Client::new(cfg);

    // Queue desired publish before join() so reconcile_desired runs on join().
    client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Audio,
            ..Default::default()
        }])
        .await
        .unwrap();

    // Drop join_fut while reconcile_desired's Publish write is stalled -> WriteCancelGuard fires!
    {
        let join_fut = client.join();
        tokio::pin!(join_fut);
        let c_pub = client.clone();
        let send_att = tokio::spawn(async move {
            assert!(matches!(
                req_rx.recv().await.unwrap(),
                SfuRequest::Attach(_)
            ));
            // Mutate desired tracks AFTER Attach was encoded so tracks_rev > attached_tracks_rev
            // and reconcile_desired must flush Publish on the newly installed link.
            c_pub
                .publish(vec![Track {
                    track_id: 2,
                    track_type: TrackType::Audio,
                    ..Default::default()
                }])
                .await
                .unwrap();
            let mut buf = Vec::new();
            attached_ev(1, 0, b"r1")
                .encode_frame_into(&mut buf)
                .unwrap();
            ev_tx.send(Ok(buf)).unwrap();
        });
        tokio::select! {
            _ = &mut join_fut => panic!("join unexpectedly completed while publish stalled"),
            _ = publish_started.notified() => {}
        }
        send_att.await.unwrap();
    }

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_recover.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(a) if matches!(a.mode, Some(AttachMode::Resume(_)))
    ));
    sfu_recover.send_event(&attached_ev(1, 0, b"r2"));
    wait_for("recovered after cancelled reconcile_desired", || {
        client.state() == ClientState::Attached
    })
    .await;
    gate.notify_one();
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn subscribe_gap_preservation_and_pre_snapshot_backfill() {
    // P1 #8 & P2 #14:
    // 1) subscribe() BEFORE epoch-1 snapshot backfills session_id once snapshot arrives.
    // 2) Reconnect into epoch-2 (before epoch-2 snapshot), call subscribe([pid=10]) again:
    //    must preserve stable session_id, defer sending stale pid=10, and remap to pid=42
    //    once epoch-2 snapshot arrives!
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu1 = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu2 = conn.push_link("wss://sfu-a.example/signal/v2");

    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-r4-sub",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    let client = Client::new(cfg);

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu1.send_event(&attached_ev(1, 0, b"r1"));
    join.await.unwrap().unwrap();

    // Pre-snapshot subscribe in epoch 1 (no participant 10 in store yet).
    client
        .subscribe(vec![TrackSubscription {
            participant_id: 10,
            track_id: 1,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        sfu1.req_rx.recv().await.unwrap(),
        SfuRequest::Subscribe(subs)
            if subs.subscriptions.len() == 1 && subs.subscriptions[0].participant_id == 10
    ));

    // Epoch-1 snapshot materializes participant 10 with sess-bob -> backfills session_id!
    sfu1.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 10,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            ..Default::default()
        }],
        ..Default::default()
    }));
    wait_for("epoch 1 snapshot committed", || {
        client.snapshot().version == 1
    })
    .await;

    // Drop link 1 and attach into epoch 2 WITHOUT snapshot yet.
    sfu1.drop_link();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu2.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu2.send_event(&attached_ev(2, 0, b"r2"));
    wait_for("attached epoch 2", || {
        client.snapshot().epoch == 2 && client.state() == ClientState::Attached
    })
    .await;

    // Calling subscribe([pid=10]) during new-epoch pre-snapshot gap MUST defer & keep sess-bob.
    client
        .subscribe(vec![TrackSubscription {
            participant_id: 10,
            track_id: 1,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(60), sfu2.req_rx.recv())
            .await
            .is_err(),
        "must not send stale epoch-1 participant_id during epoch-2 pre-snapshot gap"
    );

    // Epoch-2 snapshot moves sess-bob to pid=42 -> remapped Subscribe(pid=42) sent!
    sfu2.send_event(&SfuEvent::CallState(CallState {
        epoch: 2,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 42,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            ..Default::default()
        }],
        ..Default::default()
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu2.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Subscribe(subs)
            if subs.subscriptions.len() == 1 && subs.subscriptions[0].participant_id == 42
    ));
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn staged_epoch_mismatch_target_token_publish_parity_and_deadline() {
    // P1 #12, P2 #13, P2 #17, P2 #19 combined check.
    use media_signal::proto::{Encoding, Layer};

    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu1 = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu2 = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu_b1 = conn.push_link("wss://sfu-b.example/signal/v2");
    let mut sfu_b2 = conn.push_link("wss://sfu-b.example/signal/v2");

    let policy_sleep = Arc::new(AtomicBool::new(false));
    let policy_sleep_c = Arc::clone(&policy_sleep);
    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-r4-misc",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    cfg.reconnect_backoff = Duration::from_millis(10);
    cfg.max_backoff = Duration::from_millis(20);
    cfg.migrate_policy = Some(Arc::new(move |_| {
        if policy_sleep_c.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(40));
        }
        true
    }));
    let client = Client::new(cfg);

    // P2 #17: PT collisions, dup layer RID, and >3584 byte aggregate track budget rejected.
    assert!(client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Video,
            encodings: vec![Encoding {
                payload_type: 96,
                rtx_payload_type: 96,
                ..Default::default()
            }],
            ..Default::default()
        }])
        .await
        .is_err());
    assert!(client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Video,
            encodings: vec![Encoding {
                payload_type: 96,
                red_payload_type: 96,
                ..Default::default()
            }],
            ..Default::default()
        }])
        .await
        .is_err());
    assert!(client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Video,
            encodings: vec![
                Encoding {
                    payload_type: 96,
                    ..Default::default()
                },
                Encoding {
                    payload_type: 96,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }])
        .await
        .is_err());
    assert!(client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Video,
            layers: vec![
                Layer {
                    rid: "h".into(),
                    ssrc: 10,
                    ..Default::default()
                },
                Layer {
                    rid: "h".into(),
                    ssrc: 11,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }])
        .await
        .is_err());
    let big_tracks: Vec<Track> = (1..=16u32)
        .map(|id| Track {
            track_id: id,
            track_type: TrackType::Video,
            encodings: vec![Encoding {
                payload_type: 96,
                fmtp: "x".repeat(250),
                ..Default::default()
            }],
            ..Default::default()
        })
        .collect();
    assert!(client.publish(big_tracks).await.is_err());

    // P1 #12: Staged epoch-1 snapshot before Attached(epoch=2) MUST NOT roll back epoch 2.
    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu1.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 9,
        is_snapshot: true,
        ..Default::default()
    }));
    sfu1.send_event(&attached_ev(2, 0, b"r-ep2"));
    join.await.unwrap().unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu2.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(a) if matches!(&a.mode, Some(AttachMode::Resume(r)) if (r.epoch, r.state_version) == (0, 0))
    ));
    assert_eq!(client.snapshot().epoch, 2);
    sfu2.send_event(&attached_ev(2, 0, b"r-ep2-ok"));
    wait_for("resynced at epoch 2", || {
        client.state() == ClientState::Attached
    })
    .await;

    // P2 #19: Policy callback exceeding deadline_ms prevents starting migration.
    policy_sleep.store(true, Ordering::Release);
    sfu2.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"expired-tok".to_vec(),
        deadline_ms: 10,
        reason: GoAwayReason::Rebalance,
    }));
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(conn.seen_targets().len(), 2);
    policy_sleep.store(false, Ordering::Release);

    // P2 #13: Source EOF + target deadline expiry preserves Migrate.resume_token on target reconnect.
    sfu2.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"tok-b-explicit".to_vec(),
        deadline_ms: 80,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b1.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(a) if matches!(&a.mode, Some(AttachMode::Resume(r)) if r.token == b"tok-b-explicit")
    ));
    sfu2.drop_link();
    // Leave sfu_b1 unanswered until deadline expires, then drop it.
    tokio::time::sleep(Duration::from_millis(120)).await;
    sfu_b1.drop_link();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b2.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(a) if matches!(&a.mode, Some(AttachMode::Resume(r)) if r.token == b"tok-b-explicit")
    ));
    sfu_b2.send_event(&attached_ev(2, 0, b"rb-ok"));
    wait_for("reconnected to sfu-b with explicit migrate token", || {
        client.state() == ClientState::Attached
    })
    .await;
    client.leave(None).await.unwrap();
}

// =============================================================================
// 1-RTT Atomic Attach.subscribe Integration Tests
// =============================================================================

#[tokio::test]
async fn attach_subscribe_cross_sfu_1rtt_zero_followup_subscribe() {
    use media_signal::proto::{InboundTrack, InboundTracks, TrackList};

    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu_b = conn.push_link("wss://sfu-b.example/signal/v2");

    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-att-sub-1rtt",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    // Validation accepts session_id + track_type without numeric IDs, and enforces bounds.
    assert!(client
        .subscribe(vec![TrackSubscription {
            session_id: "x".repeat(257),
            track_type: TrackType::Video,
            ..Default::default()
        }])
        .await
        .is_err());
    assert!(client
        .subscribe(vec![TrackSubscription {
            participant_id: 0,
            session_id: String::new(),
            track_id: 1,
            ..Default::default()
        }])
        .await
        .is_err());
    assert!(client
        .subscribe(vec![TrackSubscription {
            session_id: "sess-bob".into(),
            track_type: TrackType::Unspecified,
            track_id: 0,
            ..Default::default()
        }])
        .await
        .is_err());

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(a) if a.subscribe.is_none()
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"ra"));
    join.await.unwrap().unwrap();

    // Publish Video OUT.
    client
        .publish(vec![Track {
            track_id: 1,
            track_type: TrackType::Video,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Publish(_)
    ));

    // Snapshot with Bob (pid=10, track_id=2, Video).
    sfu_a.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 10,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 2,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));
    wait_for("sfu_a snapshot", || client.snapshot().version == 1).await;

    // Subscribe to Bob by epoch-local (10, 2); client captures session_id + track_type=Video.
    client
        .subscribe(vec![TrackSubscription {
            participant_id: 10,
            track_id: 2,
            rid: "h".into(),
            width: 1280,
            height: 720,
            max_fps: 30,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Subscribe(sub)
            if sub.subscriptions.len() == 1
                && sub.subscriptions[0].participant_id == 10
                && sub.subscriptions[0].track_id == 2
                && sub.subscriptions[0].session_id.is_empty()
                && sub.subscriptions[0].track_type == TrackType::Unspecified
    ));

    // Migrate to SFU-B: Attach must carry BOTH active_tracks (Video OUT) and subscribe (Video IN)
    // with participant_id == 0, session_id == "sess-bob", track_type == Video.
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    match tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        SfuRequest::Attach(a) => {
            let active = a.active_tracks.as_deref().unwrap();
            assert_eq!(active.len(), 1);
            assert_eq!(active[0].track_type, TrackType::Video);
            let sub = a.subscribe.expect("expected Attach.subscribe");
            assert_eq!(sub.subscriptions.len(), 1);
            let s = &sub.subscriptions[0];
            assert_eq!(s.participant_id, 0);
            assert_eq!(s.session_id, "sess-bob");
            assert_eq!(s.track_type, TrackType::Video);
            assert_eq!(s.track_id, 2);
            assert_eq!(s.rid, "h");
            assert_eq!((s.width, s.height, s.max_fps), (1280, 720, 30));
        }
        other => panic!("expected Attach, got {other:?}"),
    }

    // SFU-B already bound (42, 2) atomically in Attached.session_update.inbound_tracks.
    sfu_b.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-b".into(),
        resume_token: b"rb".to_vec(),
        self_participant_id: 1,
        epoch: 2,
        session_update: Some(SessionUpdate {
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 42,
                    track_id: 2,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }));
    sfu_b.send_event(&SfuEvent::CallState(CallState {
        epoch: 2,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 42,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 2,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));
    wait_for("sfu_b snapshot committed", || {
        client.snapshot().epoch == 2 && client.snapshot().version == 1
    })
    .await;

    // True 1-RTT: 0 follow-up Subscribe frames sent on SFU-B.
    assert!(
        tokio::time::timeout(Duration::from_millis(80), sfu_b.req_rx.recv())
            .await
            .is_err(),
        "expected 0 follow-up Subscribe requests after atomic Attach.subscribe"
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn attach_subscribe_old_sfu_ignores_field_sends_followup_subscribe() {
    use media_signal::proto::TrackList;

    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu_b = conn.push_link("wss://sfu-b.example/signal/v2");

    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-att-sub-old",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"ra"));
    join.await.unwrap().unwrap();

    sfu_a.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 10,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 2,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));
    wait_for("sfu_a snapshot", || client.snapshot().version == 1).await;

    client
        .subscribe(vec![TrackSubscription {
            participant_id: 10,
            track_id: 2,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Subscribe(_)
    ));

    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(a) if a.subscribe.is_some()
    ));

    // Old SFU ignores Attach.subscribe -> no inbound_tracks in Attached.
    sfu_b.send_event(&attached_ev(2, 0, b"rb"));
    sfu_b.send_event(&SfuEvent::CallState(CallState {
        epoch: 2,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 42,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 2,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));

    // Client detects missing binding and sends compact post-snapshot Subscribe(42, 2).
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Subscribe(sub)
            if sub.subscriptions.len() == 1
                && sub.subscriptions[0].participant_id == 42
                && sub.subscriptions[0].track_id == 2
                && sub.subscriptions[0].session_id.is_empty()
                && sub.subscriptions[0].track_type == TrackType::Unspecified
    ));
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn attach_subscribe_bridged_publisher_track_type_fallback_1rtt() {
    use media_signal::proto::{InboundTrack, InboundTracks, TrackList};

    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu_b = conn.push_link("wss://sfu-b.example/signal/v2");

    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-att-sub-bridge",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"ra"));
    join.await.unwrap().unwrap();

    sfu_a.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 10,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 2,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));
    wait_for("sfu_a snapshot", || client.snapshot().version == 1).await;

    client
        .subscribe(vec![TrackSubscription {
            participant_id: 10,
            track_id: 2,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Subscribe(_)
    ));

    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    match tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        SfuRequest::Attach(a) => {
            let s = &a.subscribe.unwrap().subscriptions[0];
            assert_eq!(s.participant_id, 0);
            assert_eq!(s.session_id, "sess-bob");
            assert_eq!(s.track_type, TrackType::Video);
        }
        other => panic!("expected Attach, got {other:?}"),
    }

    // Bridged publisher arrives on SFU-B with NEW track_id == 9 (same session_id + TrackType::Video).
    sfu_b.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-b".into(),
        resume_token: b"rb".to_vec(),
        self_participant_id: 1,
        epoch: 2,
        session_update: Some(SessionUpdate {
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 7,
                    participant_id: 42,
                    track_id: 9,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }));
    sfu_b.send_event(&SfuEvent::CallState(CallState {
        epoch: 2,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 42,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 9,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));
    wait_for("sfu_b bridged snapshot committed", || {
        client.snapshot().epoch == 2 && client.snapshot().version == 1
    })
    .await;

    // Resolved (42, 9) via track_type fallback matches inbound_tracks -> 0 follow-up Subscribe!
    assert!(
        tokio::time::timeout(Duration::from_millis(80), sfu_b.req_rx.recv())
            .await
            .is_err(),
        "expected 0 follow-up Subscribe requests after track_type fallback match"
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn attach_subscribe_concurrent_update_while_attach_in_flight_reconciles() {
    use media_signal::proto::{InboundTrack, InboundTracks, TrackList};

    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu_b = conn.push_link("wss://sfu-b.example/signal/v2");

    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-att-sub-race",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&attached_ev(1, 0, b"ra"));
    join.await.unwrap().unwrap();

    sfu_a.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        participants: vec![
            Participant {
                participant_id: 10,
                user_id: "bob".into(),
                session_id: "sess-bob".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 2,
                        track_type: TrackType::Video,
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
            Participant {
                participant_id: 11,
                user_id: "carol".into(),
                session_id: "sess-carol".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 3,
                        track_type: TrackType::Video,
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
        ],
        ..Default::default()
    }));
    wait_for("sfu_a snapshot", || client.snapshot().version == 1).await;

    client
        .subscribe(vec![TrackSubscription {
            participant_id: 10,
            track_id: 2,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Subscribe(_)
    ));

    // Start migration to SFU-B; wait until Attach (with Bob only) is on the wire.
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(a)
            if matches!(a.subscribe, Some(ref s) if s.subscriptions.len() == 1 && s.subscriptions[0].session_id == "sess-bob")
    ));

    // Concurrently update subscribe() to Carol while Attach is STILL in flight!
    client
        .subscribe(vec![TrackSubscription {
            participant_id: 11,
            track_id: 3,
            ..Default::default()
        }])
        .await
        .unwrap();
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Subscribe(s) if s.subscriptions.len() == 1 && s.subscriptions[0].participant_id == 11
    ));

    // Now SFU-B replies Attached (with Bob bound from stale Attach) + staged epoch-2 snapshot.
    sfu_b.send_event(&SfuEvent::CallState(CallState {
        epoch: 2,
        version: 1,
        is_snapshot: true,
        participants: vec![
            Participant {
                participant_id: 42,
                user_id: "bob".into(),
                session_id: "sess-bob".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 2,
                        track_type: TrackType::Video,
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
            Participant {
                participant_id: 55,
                user_id: "carol".into(),
                session_id: "sess-carol".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 3,
                        track_type: TrackType::Video,
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
        ],
        ..Default::default()
    }));
    sfu_b.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-b".into(),
        resume_token: b"rb".to_vec(),
        self_participant_id: 1,
        epoch: 2,
        session_update: Some(SessionUpdate {
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 42,
                    track_id: 2,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }));

    // Client reconciles Carol (pid=55, track_id=3) on SFU-B!
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Subscribe(sub)
            if sub.subscriptions.len() == 1
                && sub.subscriptions[0].participant_id == 55
                && sub.subscriptions[0].track_id == 3
                && sub.subscriptions[0].session_id.is_empty()
    ));
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn late_arriving_publisher_preserves_session_id_intent_and_migrates_1rtt() {
    use media_signal::proto::{InboundTrack, InboundTracks, TrackList};

    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut sfu_b = conn.push_link("wss://sfu-b.example/signal/v2");

    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-late-pub",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);

    // 1. Declare subscription by stable session_id + track_type before join.
    client
        .subscribe(vec![TrackSubscription {
            session_id: "sess-bob".into(),
            track_type: TrackType::Video,
            rid: "h".into(),
            ..Default::default()
        }])
        .await
        .unwrap();

    // 2. Join successfully; Attach carries the stable intent.
    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    match sfu_a.req_rx.recv().await.unwrap() {
        SfuRequest::Attach(a) => {
            let sub = a.subscribe.expect("expected pre-join Attach.subscribe");
            assert_eq!(sub.subscriptions.len(), 1);
            assert_eq!(sub.subscriptions[0].participant_id, 0);
            assert_eq!(sub.subscriptions[0].session_id, "sess-bob");
            assert_eq!(sub.subscriptions[0].track_type, TrackType::Video);
        }
        other => panic!("expected Attach, got {other:?}"),
    }
    sfu_a.send_event(&attached_ev(1, 0, b"ra"));
    join.await.unwrap().unwrap();

    // 3. Receive snapshot without Bob. Intent must survive unresolved.
    sfu_a.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 1,
        is_snapshot: true,
        participants: vec![],
        ..Default::default()
    }));
    wait_for("empty snapshot committed", || {
        client.snapshot().epoch == 1 && client.snapshot().version == 1
    })
    .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), sfu_a.req_rx.recv())
            .await
            .is_err(),
        "must not emit spurious Subscribe while publisher is absent"
    );

    // 4. Receive delta introducing Bob; client resolves intent and sends Subscribe.
    sfu_a.send_event(&SfuEvent::CallState(CallState {
        epoch: 1,
        version: 2,
        is_snapshot: false,
        participants: vec![Participant {
            participant_id: 10,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 2,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_a.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Subscribe(sub)
            if sub.subscriptions.len() == 1
                && sub.subscriptions[0].participant_id == 10
                && sub.subscriptions[0].track_id == 2
                && sub.subscriptions[0].rid == "h"
                && sub.subscriptions[0].session_id.is_empty()
                && sub.subscriptions[0].track_type == TrackType::Unspecified
    ));

    // 5. Migrate to SFU-B; Attach.subscribe still carries Bob's intent and binds in 1-RTT.
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b.example/signal/v2".into(),
        resume_token: b"mig-b".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    match tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        SfuRequest::Attach(a) => {
            let sub = a
                .subscribe
                .expect("expected Attach.subscribe on migration after late publisher");
            assert_eq!(sub.subscriptions.len(), 1);
            let s = &sub.subscriptions[0];
            assert_eq!(s.participant_id, 0);
            assert_eq!(s.session_id, "sess-bob");
            assert_eq!(s.track_type, TrackType::Video);
            assert_eq!(s.track_id, 2);
            assert_eq!(s.rid, "h");
        }
        other => panic!("expected Attach, got {other:?}"),
    }
    sfu_b.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-b".into(),
        resume_token: b"rb".to_vec(),
        self_participant_id: 1,
        epoch: 2,
        session_update: Some(SessionUpdate {
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 42,
                    track_id: 7,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }));
    sfu_b.send_event(&SfuEvent::CallState(CallState {
        epoch: 2,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id: 42,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 7,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        }],
        ..Default::default()
    }));
    wait_for("sfu_b snapshot committed", || {
        client.snapshot().epoch == 2 && client.snapshot().version == 1
    })
    .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(80), sfu_b.req_rx.recv())
            .await
            .is_err(),
        "expected 0 follow-up Subscribe frames after 1-RTT Attach.subscribe"
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn client_attached_info_reexport_committed_gen_and_late_sink_notify() {
    use media_signal::client::AttachedInfo as ClientAttachedInfo;
    use media_signal::transport::MediaSink;

    struct GenRecorder {
        gens: Mutex<Vec<u32>>,
    }
    impl MediaSink for GenRecorder {
        fn on_generation_changed(&self, generation: u32) {
            self.gens.lock().unwrap().push(generation);
        }
    }

    let _assert_reexport: fn(ClientAttachedInfo) -> u32 = |i| i.generation;

    let conn = Arc::new(ScriptedConnector::new());
    let mut srv1 = conn.push_link("wss://sfu-a.example/signal/v2");
    let mut srv2 = conn.push_link("wss://sfu-a.example/signal/v2");

    let mut cfg = ClientConfig::new(
        "wss://sfu-a.example/signal/v2",
        "default:call-gen",
        conn.clone(),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("jwt")));
    let client = Client::new(cfg);

    let join = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        srv1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    srv1.send_event(&attached_ev(1, 0, b"r1"));
    join.await.unwrap().unwrap();
    let g1 = client.generation();
    assert!(g1 > 0);

    // Late-installed sink immediately receives active committed generation.
    let sink = Arc::new(GenRecorder {
        gens: Mutex::new(Vec::new()),
    });
    client.set_media_sink(Some(sink.clone()));
    assert_eq!(*sink.gens.lock().unwrap(), vec![g1]);

    // Failed handover must NOT advance Client::generation().
    client.network_changed();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    srv2.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Forbidden,
    }));
    wait_for("handover aborted back to Attached", || {
        client.state() == ClientState::Attached
    })
    .await;
    assert_eq!(client.generation(), g1);

    client.leave(None).await.unwrap();
}

// -----------------------------------------------------------------------------
// Real loopback TLS/TCP and WSS media tunneling tests
// -----------------------------------------------------------------------------

struct TcpOnlyConnector(Arc<rustls::RootCertStore>);
impl Connector for TcpOnlyConnector {
    fn connect<'a>(
        &'a self,
        target: &'a str,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>> {
        let roots = self.0.clone();
        Box::pin(async move {
            let link = dial_tcp(target, "localhost", &roots).await?;
            Ok((link, None))
        })
    }
}

struct WsOnlyConnector(Arc<rustls::RootCertStore>);
impl Connector for WsOnlyConnector {
    fn connect<'a>(
        &'a self,
        target: &'a str,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>> {
        let roots = self.0.clone();
        Box::pin(async move {
            let link = media_signal::transport::dial_ws(target, &roots).await?;
            Ok((link, None))
        })
    }
}

struct GenMediaSink {
    rtp: Mutex<Vec<(u32, Vec<u8>)>>,
    rtcp: Mutex<Vec<(u32, Vec<u8>)>>,
    stats: Mutex<Vec<(u64, bool)>>,
    gens: Mutex<Vec<u32>>,
}

impl GenMediaSink {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            rtp: Mutex::new(Vec::new()),
            rtcp: Mutex::new(Vec::new()),
            stats: Mutex::new(Vec::new()),
            gens: Mutex::new(Vec::new()),
        })
    }
}

impl MediaSink for GenMediaSink {
    fn on_rtp_with_gen(&self, generation: u32, pkt: &[u8]) {
        self.rtp.lock().unwrap().push((generation, pkt.to_vec()));
    }
    fn on_rtcp_with_gen(&self, generation: u32, pkt: &[u8]) {
        self.rtcp.lock().unwrap().push((generation, pkt.to_vec()));
    }
    fn on_generation_changed(&self, generation: u32) {
        self.gens.lock().unwrap().push(generation);
    }
    fn on_stats(
        &self,
        seq: u64,
        is_final: bool,
        _tracks: &[TrackRxStats],
        _health: AudioHealthStats,
    ) {
        self.stats.lock().unwrap().push((seq, is_final));
    }
}

struct TunnelMediaListener {
    attached_media_capable: Mutex<Vec<bool>>,
    custom_events: Mutex<Vec<CustomEvent>>,
}

impl TunnelMediaListener {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            attached_media_capable: Mutex::new(Vec::new()),
            custom_events: Mutex::new(Vec::new()),
        })
    }
}

impl Listener for TunnelMediaListener {
    fn on_attached(&self, info: AttachedInfo) {
        self.attached_media_capable
            .lock()
            .unwrap()
            .push(info.media_capable);
    }
    fn on_custom_event(&self, ev: CustomEvent) {
        self.custom_events.lock().unwrap().push(ev);
    }
}

async fn ws_server_handshake<S: AsyncReadExt + AsyncWriteExt + Unpin>(stream: &mut S) {
    let mut req = Vec::with_capacity(512);
    let mut buf = [0u8; 512];
    loop {
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0, "unexpected EOF during WS handshake");
        req.extend_from_slice(&buf[..n]);
        if req.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let text = String::from_utf8_lossy(&req);
    let key = text
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("sec-websocket-key")
                .then(|| v.trim().to_string())
        })
        .expect("missing Sec-WebSocket-Key");
    let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(key.as_bytes());
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    stream.write_all(resp.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
}

async fn ws_read_binary_msg<S: AsyncReadExt + Unpin>(stream: &mut S) -> Option<Vec<u8>> {
    loop {
        let mut hdr = [0u8; 2];
        if stream.read_exact(&mut hdr).await.is_err() {
            return None;
        }
        let opcode = hdr[0] & 0x0f;
        let masked = (hdr[1] & 0x80) != 0;
        let mut len = (hdr[1] & 0x7f) as usize;
        if len == 126 {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext).await.unwrap();
            len = u16::from_be_bytes(ext) as usize;
        } else if len == 127 {
            let mut ext = [0u8; 8];
            stream.read_exact(&mut ext).await.unwrap();
            len = u64::from_be_bytes(ext) as usize;
        }
        let mut mask = [0u8; 4];
        if masked {
            stream.read_exact(&mut mask).await.unwrap();
        }
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload).await.unwrap();
        if masked {
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= mask[i & 3];
            }
        }
        match opcode {
            0x02 => return Some(payload),
            0x08 => return None,
            _ => continue,
        }
    }
}

async fn ws_write_binary_msg<S: AsyncWriteExt + Unpin>(stream: &mut S, payload: &[u8]) {
    let mut frame = Vec::with_capacity(payload.len() + 10);
    frame.push(0x82); // FIN + binary
    if payload.len() < 126 {
        frame.push(payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        frame.push(126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    frame.extend_from_slice(payload);
    stream.write_all(&frame).await.unwrap();
    stream.flush().await.unwrap();
}

#[tokio::test]
async fn loopback_tls_tcp_media_tunnel_bidirectional_and_reserved_ignored() {
    let (roots, scfg) = loopback_tls();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(scfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let tx_rtp = vec![
        0x80u8, 96, 0x00, 0x10, 0, 0, 0, 160, 0xaa, 0xbb, 0xcc, 0xdd, 1, 2, 3, 4,
    ];
    let tx_rtcp = vec![0x80u8, 200, 0x00, 0x01, 0xaa, 0xbb, 0xcc, 0xdd];
    let rx_rtp = vec![
        0x80u8, 96, 0x00, 0x20, 0, 0, 1, 64, 0x11, 0x22, 0x33, 0x44, 5, 6, 7, 8,
    ];
    let rx_rtcp = vec![0x80u8, 201, 0x00, 0x01, 0x11, 0x22, 0x33, 0x44];
    let srv_rtp = rx_rtp.clone();
    let srv_rtcp = rx_rtcp.clone();
    let media_done = Arc::new(tokio::sync::Notify::new());
    let srv_media_done = Arc::clone(&media_done);

    let srv_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        let mut framer = VarintFrameReader::new();
        let mut buf = [0u8; 4096];
        let mut frame = Vec::new();
        let mut out = Vec::new();
        let mut tx = Vec::new();

        // Read Attach.
        loop {
            let n = tls.read(&mut buf).await.unwrap();
            framer.push(&buf[..n]);
            if framer.next_frame_into(&mut frame).unwrap() {
                break;
            }
        }
        assert!(matches!(
            SfuRequest::decode(&frame).unwrap().unwrap(),
            SfuRequest::Attach(_)
        ));
        attached_ev(3, 1, b"tcp-tun")
            .encode_frame_into(&mut out)
            .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        tls.write_all(&tx).await.unwrap();

        // Send reserved 0x04..=0x07, RTP, RTCP, QST1, and CustomEvent.
        for rsv in 0x04u8..=0x07 {
            write_varint_frame_into(&[rsv, 0x99], &mut tx).unwrap();
            tls.write_all(&tx).await.unwrap();
        }
        let mut raw = vec![FLOW_RTP as u8];
        raw.extend_from_slice(&srv_rtp);
        write_varint_frame_into(&raw, &mut tx).unwrap();
        tls.write_all(&tx).await.unwrap();
        raw.clear();
        raw.push(FLOW_RTCP as u8);
        raw.extend_from_slice(&srv_rtcp);
        write_varint_frame_into(&raw, &mut tx).unwrap();
        tls.write_all(&tx).await.unwrap();
        raw.clear();
        raw.push(FLOW_STATS as u8);
        encode_stats_report(5, false, &[], AudioHealthStats::default(), &mut raw).unwrap();
        write_varint_frame_into(&raw, &mut tx).unwrap();
        tls.write_all(&tx).await.unwrap();
        SfuEvent::CustomEvent(CustomEvent {
            name: "tcp.init".into(),
            data: b"77".to_vec(),
        })
        .encode_frame_into(&mut out)
        .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        tls.write_all(&tx).await.unwrap();

        // Receive RTP (x2 + 1400B), RTCP (x2), QST1, and Close(Leave).
        let (mut got_rtp, mut got_1400, mut got_rtcp, mut got_stats, mut got_close) =
            (0usize, false, 0usize, false, false);
        while !got_close {
            let n = tls.read(&mut buf).await.unwrap();
            assert!(n > 0);
            framer.push(&buf[..n]);
            while framer.next_frame_into(&mut frame).unwrap() {
                match frame[0] {
                    f if f == FLOW_RTP as u8 => {
                        if frame.len() - 1 == 1400 {
                            got_1400 = true;
                        } else {
                            got_rtp += 1;
                        }
                    }
                    f if f == FLOW_RTCP as u8 => got_rtcp += 1,
                    f if f == FLOW_STATS as u8 => {
                        let (seq, is_final, _, _) = decode_stats_report(&frame[1..]).unwrap();
                        assert_eq!((seq, is_final), (11, true));
                        got_stats = true;
                    }
                    f if f == FLOW_EPHEMERAL as u8 => {
                        decode_custom_event(&frame[1..], false).unwrap();
                        write_varint_frame_into(&frame, &mut tx).unwrap();
                        tls.write_all(&tx).await.unwrap();
                    }
                    _ => match SfuRequest::decode(&frame).unwrap().unwrap() {
                        SfuRequest::CustomEvent(ev) => {
                            SfuEvent::CustomEvent(ev)
                                .encode_frame_into(&mut out)
                                .unwrap();
                            write_varint_frame_into(&out, &mut tx).unwrap();
                            tls.write_all(&tx).await.unwrap();
                        }
                        SfuRequest::Close(Close {
                            code: CloseCode::Leave,
                        }) => got_close = true,
                        _ => {}
                    },
                }
                if got_rtp == 2 && got_1400 && got_rtcp == 2 && got_stats {
                    srv_media_done.notify_one();
                }
            }
        }
        assert!(got_rtp == 2 && got_1400 && got_rtcp == 2 && got_stats);
        let _ = tls.shutdown().await;
    });

    let listener_cb = TunnelMediaListener::new();
    let mut cfg = ClientConfig::new(
        addr.to_string(),
        "default:tcp-tun",
        Arc::new(TcpOnlyConnector(roots)),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.listener = Some(listener_cb.clone());
    let client = Client::new(cfg);
    let sink = GenMediaSink::new();
    client.set_media_sink(Some(sink.clone()));
    client.join().await.unwrap();

    assert!(client.media_capable());
    assert_eq!(client.max_datagram_size(), Some(1400));
    let g1 = client.generation();
    assert!(g1 > 0);
    assert_eq!(
        *listener_cb.attached_media_capable.lock().unwrap(),
        vec![true]
    );

    wait_for("inbound TCP tunneled media and CustomEvent", || {
        sink.rtp.lock().unwrap().len() == 1
            && sink.rtcp.lock().unwrap().len() == 1
            && sink.stats.lock().unwrap().len() == 1
            && listener_cb
                .custom_events
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.name == "tcp.init")
    })
    .await;
    assert_eq!(sink.rtp.lock().unwrap()[0], (g1, rx_rtp));
    assert_eq!(sink.rtcp.lock().unwrap()[0], (g1, rx_rtcp));
    assert_eq!(sink.stats.lock().unwrap()[0], (5, false));

    assert!(client.send_rtp(&tx_rtp));
    assert!(client.send_rtp(&vec![0x80u8; 1400]));
    assert!(!client.send_rtp(&vec![0x80u8; 1401]));
    let mut rtp_prefixed = Vec::with_capacity(1 + tx_rtp.len());
    rtp_prefixed.push(FLOW_RTP as u8);
    rtp_prefixed.extend_from_slice(&tx_rtp);
    assert!(client.send_rtp_bytes(Bytes::from(rtp_prefixed)));
    assert!(client.send_rtcp(&tx_rtcp));
    let mut rtcp_prefixed = Vec::with_capacity(1 + tx_rtcp.len());
    rtcp_prefixed.push(FLOW_RTCP as u8);
    rtcp_prefixed.extend_from_slice(&tx_rtcp);
    assert!(client.send_rtcp_bytes(Bytes::from(rtcp_prefixed)));
    client
        .send_stats(11, true, &[], AudioHealthStats::default())
        .unwrap();
    // Wait until server receives queued media before sending higher-priority Close(Leave).
    tokio::time::timeout(Duration::from_secs(2), media_done.notified())
        .await
        .unwrap();

    client.send_event("t.rel", b"ok").await.unwrap();
    assert!(client.send_unreliable_event("t.unrel", b"eph").unwrap());
    wait_for("TCP reliable + unreliable CustomEvent echoed", || {
        let evs = listener_cb.custom_events.lock().unwrap();
        evs.iter().any(|e| e.name == "t.rel" && e.data == b"ok")
            && evs.iter().any(|e| e.name == "t.unrel" && e.data == b"eph")
    })
    .await;

    client.leave(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), srv_task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn loopback_wss_media_tunnel_bidirectional_and_reserved_ignored() {
    let (roots, mut scfg) = loopback_tls();
    scfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(scfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let tx_rtp = vec![
        0x80u8, 96, 0x00, 0x03, 0, 0, 0, 160, 0xca, 0xfe, 0xba, 0xbe, 9, 8, 7, 6,
    ];
    let tx_rtcp = vec![0x80u8, 200, 0x00, 0x01, 0xca, 0xfe, 0xba, 0xbe];
    let rx_rtp = vec![
        0x80u8, 96, 0x00, 0x04, 0, 0, 1, 64, 0xde, 0xad, 0xbe, 0xef, 4, 3, 2, 1,
    ];
    let rx_rtcp = vec![0x80u8, 201, 0x00, 0x01, 0xde, 0xad, 0xbe, 0xef];
    let srv_rtp = rx_rtp.clone();
    let srv_rtcp = rx_rtcp.clone();
    let media_done = Arc::new(tokio::sync::Notify::new());
    let srv_media_done = Arc::clone(&media_done);

    let srv_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        ws_server_handshake(&mut tls).await;

        let req_msg = ws_read_binary_msg(&mut tls).await.unwrap();
        assert!(matches!(
            SfuRequest::decode(&req_msg).unwrap().unwrap(),
            SfuRequest::Attach(_)
        ));
        let mut out = Vec::new();
        attached_ev(4, 1, b"wss-tun")
            .encode_frame_into(&mut out)
            .unwrap();
        ws_write_binary_msg(&mut tls, &out).await;

        for rsv in 0x04u8..=0x07 {
            ws_write_binary_msg(&mut tls, &[rsv, 0x01, 0x02]).await;
        }
        let mut raw = vec![FLOW_RTP as u8];
        raw.extend_from_slice(&srv_rtp);
        ws_write_binary_msg(&mut tls, &raw).await;
        raw.clear();
        raw.push(FLOW_RTCP as u8);
        raw.extend_from_slice(&srv_rtcp);
        ws_write_binary_msg(&mut tls, &raw).await;
        raw.clear();
        raw.push(FLOW_STATS as u8);
        encode_stats_report(8, false, &[], AudioHealthStats::default(), &mut raw).unwrap();
        ws_write_binary_msg(&mut tls, &raw).await;
        SfuEvent::CustomEvent(CustomEvent {
            name: "ws.init".into(),
            data: b"88".to_vec(),
        })
        .encode_frame_into(&mut out)
        .unwrap();
        ws_write_binary_msg(&mut tls, &out).await;

        let (mut got_rtp, mut got_rtcp, mut got_stats) = (false, false, false);
        while let Some(msg) = ws_read_binary_msg(&mut tls).await {
            match msg[0] {
                f if f == FLOW_RTP as u8 => got_rtp = true,
                f if f == FLOW_RTCP as u8 => got_rtcp = true,
                f if f == FLOW_STATS as u8 => {
                    let (seq, is_final, _, _) = decode_stats_report(&msg[1..]).unwrap();
                    assert_eq!((seq, is_final), (12, false));
                    got_stats = true;
                }
                f if f == FLOW_EPHEMERAL as u8 => {
                    decode_custom_event(&msg[1..], false).unwrap();
                    ws_write_binary_msg(&mut tls, &msg).await;
                }
                _ => match SfuRequest::decode(&msg).unwrap().unwrap() {
                    SfuRequest::CustomEvent(ev) => {
                        SfuEvent::CustomEvent(ev)
                            .encode_frame_into(&mut out)
                            .unwrap();
                        ws_write_binary_msg(&mut tls, &out).await;
                    }
                    SfuRequest::Close(Close {
                        code: CloseCode::Leave,
                    }) => break,
                    _ => {}
                },
            }
            if got_rtp && got_rtcp && got_stats {
                srv_media_done.notify_one();
            }
        }
        assert!(got_rtp && got_rtcp && got_stats);
    });

    let listener_cb = TunnelMediaListener::new();
    let url = format!("wss://localhost:{}/signal/v2", addr.port());
    let mut cfg = ClientConfig::new(url, "default:wss-tun", Arc::new(WsOnlyConnector(roots)));
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.listener = Some(listener_cb.clone());
    let client = Client::new(cfg);
    let sink = GenMediaSink::new();
    client.set_media_sink(Some(sink.clone()));
    client.join().await.unwrap();

    assert!(client.media_capable());
    assert_eq!(client.max_datagram_size(), Some(1400));
    let g1 = client.generation();
    assert_eq!(
        *listener_cb.attached_media_capable.lock().unwrap(),
        vec![true]
    );

    wait_for("inbound WSS tunneled media and CustomEvent", || {
        sink.rtp.lock().unwrap().len() == 1
            && sink.rtcp.lock().unwrap().len() == 1
            && sink.stats.lock().unwrap().len() == 1
            && listener_cb
                .custom_events
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.name == "ws.init")
    })
    .await;
    assert_eq!(sink.rtp.lock().unwrap()[0], (g1, rx_rtp));
    assert_eq!(sink.rtcp.lock().unwrap()[0], (g1, rx_rtcp));
    assert_eq!(sink.stats.lock().unwrap()[0], (8, false));

    assert!(client.send_rtp(&tx_rtp));
    assert!(client.send_rtcp(&tx_rtcp));
    client
        .send_stats(12, false, &[], AudioHealthStats::default())
        .unwrap();
    // Wait until server receives queued media before sending higher-priority Close(Leave).
    tokio::time::timeout(Duration::from_secs(2), media_done.notified())
        .await
        .unwrap();

    client.send_event("w.rel", b"ok").await.unwrap();
    assert!(client.send_unreliable_event("w.unrel", b"eph").unwrap());
    wait_for("WSS reliable + unreliable CustomEvent echoed", || {
        let evs = listener_cb.custom_events.lock().unwrap();
        evs.iter().any(|e| e.name == "w.rel" && e.data == b"ok")
            && evs.iter().any(|e| e.name == "w.unrel" && e.data == b"eph")
    })
    .await;

    client.leave(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), srv_task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn loopback_tcp_to_wss_handover_generation_fencing() {
    let (roots, mut scfg_ws) = loopback_tls();
    let mut scfg_tcp = scfg_ws.clone();
    scfg_tcp.alpn_protocols = vec![ALPN.to_vec()];
    scfg_ws.alpn_protocols = vec![b"http/1.1".to_vec()];

    let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap();
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_url = format!("wss://localhost:{}/signal/v2", ws_addr.port());

    let tcp_acc = tokio_rustls::TlsAcceptor::from(Arc::new(scfg_tcp));
    let ws_acc = tokio_rustls::TlsAcceptor::from(Arc::new(scfg_ws));
    let mig_url = ws_url.clone();

    let tcp_srv = tokio::spawn(async move {
        let (tcp, _) = tcp_listener.accept().await.unwrap();
        let mut tls = tcp_acc.accept(tcp).await.unwrap();
        let mut framer = VarintFrameReader::new();
        let mut buf = [0u8; 4096];
        let mut frame = Vec::new();
        let mut out = Vec::new();
        let mut tx = Vec::new();

        loop {
            let n = tls.read(&mut buf).await.unwrap();
            framer.push(&buf[..n]);
            if framer.next_frame_into(&mut frame).unwrap() {
                break;
            }
        }
        attached_ev(1, 0, b"r1")
            .encode_frame_into(&mut out)
            .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        tls.write_all(&tx).await.unwrap();

        // Send gen-1 RTP then Migrate to WSS.
        let mut rtp1 = vec![FLOW_RTP as u8, 0x80, 96, 0, 1, 0, 0, 0, 160, 1, 2, 3, 4];
        write_varint_frame_into(&rtp1, &mut tx).unwrap();
        tls.write_all(&tx).await.unwrap();
        rtp1[4] = 2;
        SfuEvent::Migrate(Migrate {
            url: mig_url,
            resume_token: b"m1".to_vec(),
            deadline_ms: 5_000,
            reason: GoAwayReason::Rebalance,
        })
        .encode_frame_into(&mut out)
        .unwrap();
        write_varint_frame_into(&out, &mut tx).unwrap();
        tls.write_all(&tx).await.unwrap();

        // Wait for graceful Close on retired TCP link.
        let mut saw_close = false;
        while let Ok(n) = tls.read(&mut buf).await {
            if n == 0 {
                break;
            }
            framer.push(&buf[..n]);
            while framer.next_frame_into(&mut frame).unwrap() {
                if frame[0] >= 0x08
                    && matches!(
                        SfuRequest::decode(&frame).unwrap().unwrap(),
                        SfuRequest::Close(_)
                    )
                {
                    saw_close = true;
                }
            }
            if saw_close {
                break;
            }
        }
        assert!(saw_close);
    });

    let ws_srv = tokio::spawn(async move {
        let (tcp, _) = ws_listener.accept().await.unwrap();
        let mut tls = ws_acc.accept(tcp).await.unwrap();
        ws_server_handshake(&mut tls).await;
        let req = ws_read_binary_msg(&mut tls).await.unwrap();
        assert!(matches!(
            SfuRequest::decode(&req).unwrap().unwrap(),
            SfuRequest::Attach(_)
        ));
        let mut out = Vec::new();
        attached_ev(2, 0, b"r2")
            .encode_frame_into(&mut out)
            .unwrap();
        ws_write_binary_msg(&mut tls, &out).await;
        let rtp2 = vec![FLOW_RTP as u8, 0x80, 96, 0, 9, 0, 0, 1, 64, 5, 6, 7, 8];
        ws_write_binary_msg(&mut tls, &rtp2).await;
        while let Some(msg) = ws_read_binary_msg(&mut tls).await {
            if msg[0] >= 0x08
                && matches!(
                    SfuRequest::decode(&msg).unwrap().unwrap(),
                    SfuRequest::Close(Close {
                        code: CloseCode::Leave
                    })
                )
            {
                break;
            }
        }
    });

    struct DualConnector(Arc<rustls::RootCertStore>);
    impl Connector for DualConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            let roots = self.0.clone();
            Box::pin(async move {
                let link = if target.starts_with("wss://") {
                    media_signal::transport::dial_ws(target, &roots).await?
                } else {
                    dial_tcp(target, "localhost", &roots).await?
                };
                Ok((link, None))
            })
        }
    }

    let mut cfg = ClientConfig::new(
        // The same host as the WSS target, or the migration is refused.
        format!("localhost:{}", tcp_addr.port()),
        "default:tcp-to-wss",
        Arc::new(DualConnector(roots)),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    let client = Client::new(cfg);
    let sink = GenMediaSink::new();
    client.set_media_sink(Some(sink.clone()));
    client.join().await.unwrap();
    let g1 = client.generation();
    assert!(client.media_capable());
    assert_eq!(client.max_datagram_size(), Some(1400));

    wait_for("handover to WSS and gen-2 RTP", || {
        client.generation() > g1 && sink.rtp.lock().unwrap().iter().any(|(g, _)| *g > g1)
    })
    .await;
    let g2 = client.generation();
    assert!(client.media_capable());
    assert_eq!(client.max_datagram_size(), Some(1400));
    assert!(sink.gens.lock().unwrap().contains(&g1));
    assert!(sink.gens.lock().unwrap().contains(&g2));
    assert!(sink
        .rtp
        .lock()
        .unwrap()
        .iter()
        .any(|(g, p)| *g == g2 && p[3] == 9));

    client.leave(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), tcp_srv)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), ws_srv)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn leave_flushes_final_qst1_before_close_on_tcp_tunnel() {
    use media_protocol::framing::{decode_stats_report, AudioHealthStats, TrackRxStats};
    use media_signal::FLOW_STATS;

    let (tx_frames, mut rx_frames) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    let (srv_tx, srv_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();

    struct ChanReader(tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>);
    impl ReliableReader for ChanReader {
        fn read_frame<'a>(
            &'a mut self,
            dst: &'a mut Vec<u8>,
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async move {
                match self.0.recv().await {
                    Some(b) => {
                        dst.clear();
                        dst.extend_from_slice(&b);
                        Ok(())
                    }
                    None => Err(SignalError::Closed(CloseCode::Unavailable)),
                }
            })
        }
    }

    struct ChanWriter(tokio::sync::mpsc::UnboundedSender<Vec<u8>>);
    impl ReliableWriter for ChanWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            let v = frame.to_vec();
            let tx = self.0.clone();
            Box::pin(async move {
                tx.send(v)
                    .map_err(|_| SignalError::Closed(CloseCode::Unavailable))
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    struct ChanTcpConnector {
        reader: std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>>>,
        writer: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    }
    impl Connector for ChanTcpConnector {
        fn connect<'a>(
            &'a self,
            _target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            let r = self.reader.lock().unwrap().take().unwrap();
            let w = self.writer.clone();
            Box::pin(async move {
                Ok((
                    ReliableLink {
                        transport: "tcp",
                        reader: Box::new(ChanReader(r)),
                        writer: Box::new(ChanWriter(w)),
                    },
                    None,
                ))
            })
        }
    }

    let srv = tokio::spawn(async move {
        let mut events = Vec::<&'static str>::new();
        let mut out = Vec::new();
        while let Some(frame) = rx_frames.recv().await {
            if frame[0] == FLOW_STATS as u8 {
                let (seq, is_final, tracks, _) = decode_stats_report(&frame[1..]).unwrap();
                assert_eq!((seq, is_final, tracks.len()), (42, true, 1));
                assert_eq!(tracks[0].played_ms, 1234);
                events.push("final_stats");
            } else if frame[0] >= 0x08 {
                match SfuRequest::decode(&frame).unwrap().unwrap() {
                    SfuRequest::Attach(_) => {
                        attached_ev(1, 0, b"r1")
                            .encode_frame_into(&mut out)
                            .unwrap();
                        srv_tx.send(out.clone()).unwrap();
                    }
                    SfuRequest::Close(Close {
                        code: CloseCode::Leave,
                    }) => {
                        events.push("close_leave");
                        break;
                    }
                    _ => {}
                }
            }
        }
        events
    });

    let mut cfg = ClientConfig::new(
        "127.0.0.1:4433",
        "default:tcp-final-qst1",
        Arc::new(ChanTcpConnector {
            reader: std::sync::Mutex::new(Some(srv_rx)),
            writer: tx_frames,
        }),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    let client = Client::new(cfg);
    client.join().await.unwrap();

    // Flood the bounded media queue right before leave to prove final QST1 isn't dropped/reordered.
    let pkt = [0x80u8, 111, 0, 1, 0, 0, 0, 0, 0x12, 0x34, 0x56, 0x78, 0xaa];
    for _ in 0..80 {
        let _ = client.send_rtp(&pkt);
    }

    let stats_tracks = [TrackRxStats {
        track_id: 7,
        source_epoch: 1,
        played_ms: 1234,
        concealed_ms: 0,
        underruns: 0,
        buffer_ms: 40,
        packets_lost: 0,
        packets_recovered: 0,
    }];
    let health = AudioHealthStats {
        max_glitch_ms: 0,
        uplink_drops: 0,
    };
    client
        .leave(Some((42, &stats_tracks, health)))
        .await
        .unwrap();

    let events = tokio::time::timeout(Duration::from_secs(2), srv)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(events, vec!["final_stats", "close_leave"]);
}

#[tokio::test]
async fn stress_tunnel_media_backpressure_never_starves_signaling() {
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;

    struct GateWriter {
        tx: mpsc::UnboundedSender<Vec<u8>>,
        hold_media: Arc<AtomicBool>,
        entered_hold: Arc<Notify>,
        release_hold: Arc<Notify>,
        holding: bool,
    }
    impl ReliableWriter for GateWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            let v = frame.to_vec();
            let tx = self.tx.clone();
            let should_hold = !self.holding
                && !v.is_empty()
                && v[0] < 0x08
                && self.hold_media.swap(false, Ordering::AcqRel);
            if should_hold {
                self.holding = true;
            }
            let entered = Arc::clone(&self.entered_hold);
            let release = Arc::clone(&self.release_hold);
            Box::pin(async move {
                if should_hold {
                    entered.notify_waiters();
                    release.notified().await;
                }
                tx.send(v)
                    .map_err(|_| SignalError::Closed(CloseCode::Unavailable))
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    struct GateConnector {
        reader: Mutex<Option<mpsc::UnboundedReceiver<Vec<u8>>>>,
        writer: mpsc::UnboundedSender<Vec<u8>>,
        hold_media: Arc<AtomicBool>,
        entered_hold: Arc<Notify>,
        release_hold: Arc<Notify>,
    }
    impl Connector for GateConnector {
        fn connect<'a>(
            &'a self,
            _target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            let rx = self.reader.lock().unwrap().take().unwrap();
            let w = GateWriter {
                tx: self.writer.clone(),
                hold_media: Arc::clone(&self.hold_media),
                entered_hold: Arc::clone(&self.entered_hold),
                release_hold: Arc::clone(&self.release_hold),
                holding: false,
            };
            Box::pin(async move {
                Ok((
                    ReliableLink {
                        transport: "tcp",
                        reader: Box::new(MockReader {
                            rx: {
                                let (ev_tx, ev_rx) = mpsc::unbounded_channel();
                                tokio::spawn(async move {
                                    let mut rx = rx;
                                    while let Some(b) = rx.recv().await {
                                        if ev_tx.send(Ok(b)).is_err() {
                                            break;
                                        }
                                    }
                                });
                                ev_rx
                            },
                        }),
                        writer: Box::new(w),
                    },
                    None,
                ))
            })
        }
    }

    let (cli_tx, mut cli_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let (srv_tx, srv_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let hold_media = Arc::new(AtomicBool::new(true));
    let entered_hold = Arc::new(Notify::new());
    let release_hold = Arc::new(Notify::new());

    let srv = tokio::spawn(async move {
        let mut out = Vec::new();
        let mut order = Vec::<&'static str>::new();
        let mut media_after_gate = 0usize;
        let mut saw_sig_after_first_media = false;
        let mut first_media_seen = false;
        while let Some(frame) = cli_rx.recv().await {
            if frame[0] < 0x08 {
                if !first_media_seen {
                    first_media_seen = true;
                } else if !saw_sig_after_first_media {
                    media_after_gate += 1;
                }
                continue;
            }
            match SfuRequest::decode(&frame).unwrap().unwrap() {
                SfuRequest::Attach(_) => {
                    attached_ev(1, 1, b"bp-tok")
                        .encode_frame_into(&mut out)
                        .unwrap();
                    srv_tx.send(out.clone()).unwrap();
                }
                SfuRequest::Publish(_) => {
                    saw_sig_after_first_media = true;
                    order.push("publish");
                }
                SfuRequest::CustomEvent(ev) => {
                    saw_sig_after_first_media = true;
                    assert_eq!(ev.name, "chat.ping");
                    assert_eq!(ev.data, b"hi");
                    order.push("custom_event");
                }
                SfuRequest::Close(Close {
                    code: CloseCode::Leave,
                }) => {
                    order.push("leave");
                    break;
                }
                _ => {}
            }
        }
        (order, media_after_gate)
    });

    let mut cfg = ClientConfig::new(
        "127.0.0.1:4433",
        "default:tcp-backpressure",
        Arc::new(GateConnector {
            reader: Mutex::new(Some(srv_rx)),
            writer: cli_tx,
            hold_media,
            entered_hold: Arc::clone(&entered_hold),
            release_hold: Arc::clone(&release_hold),
        }),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("bp")));
    let client = Client::new(cfg);
    client.join().await.unwrap();

    // Send first RTP packet and wait until the writer task holds on it.
    let pkt = [0x80u8, 111, 0, 1, 0, 0, 0, 0, 0x11, 0x22, 0x33, 0x44, 0x55];
    assert!(client.send_rtp(&pkt));
    tokio::time::timeout(Duration::from_secs(2), entered_hold.notified())
        .await
        .unwrap();

    // Saturate the bounded cap-64 media queue; RTP evicts oldest queued RTP non-blockingly.
    for _ in 0..100 {
        assert!(
            client.send_rtp(&pkt),
            "bounded media queue must evict oldest RTP non-blockingly"
        );
    }

    // Also try unreliable custom events under full queue (must never block or panic).
    let _ = client.send_unreliable_event("meter", b"1");

    // Queue reliable signaling while all 64 media slots remain full.
    let c_pub = client.clone();
    let pub_task = tokio::spawn(async move {
        c_pub
            .publish(vec![Track {
                track_id: 1,
                track_type: TrackType::Audio,
                ..Default::default()
            }])
            .await
    });
    let c_ev = client.clone();
    let ev_task = tokio::spawn(async move { c_ev.send_event("chat.ping", b"hi").await });
    // Yield so both signaling commands enter sig_rx before releasing the writer gate.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    // Release the single held media frame; biased select must drain signaling immediately.
    release_hold.notify_waiters();
    tokio::time::timeout(Duration::from_secs(2), pub_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), ev_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    client.leave(None).await.unwrap();
    let (order, media_after_gate) = tokio::time::timeout(Duration::from_secs(2), srv)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        media_after_gate, 0,
        "queued media bypassed biased signaling"
    );
    assert_eq!(order.len(), 3);
    assert!(order.contains(&"publish"));
    assert!(order.contains(&"custom_event"));
    assert_eq!(order.last(), Some(&"leave"));
}

#[tokio::test]
async fn stress_tunnel_concurrent_ops_and_future_drop_storm() {
    use std::sync::atomic::AtomicUsize;

    struct TcpStormConnector {
        created: Arc<AtomicUsize>,
        dropped: Arc<AtomicUsize>,
    }
    struct TcpStormWriter {
        tx: mpsc::UnboundedSender<SfuRequest>,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for TcpStormWriter {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::AcqRel);
        }
    }
    impl ReliableWriter for TcpStormWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            let v = frame.to_vec();
            let tx = self.tx.clone();
            Box::pin(async move {
                if v.is_empty() || v[0] < 0x08 {
                    return Ok(());
                }
                if let Some(req) = SfuRequest::decode(&v)? {
                    let _ = tx.send(req);
                }
                Ok(())
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }
    impl Connector for TcpStormConnector {
        fn connect<'a>(
            &'a self,
            _target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            let created = Arc::clone(&self.created);
            let dropped = Arc::clone(&self.dropped);
            let (ev_tx, ev_rx) = mpsc::unbounded_channel();
            let (req_tx, mut req_rx) = mpsc::unbounded_channel();
            tokio::spawn(async move {
                while let Some(req) = req_rx.recv().await {
                    if matches!(req, SfuRequest::Attach(_)) {
                        let mut buf = Vec::new();
                        attached_ev(1, 1, b"tcp-storm")
                            .encode_frame_into(&mut buf)
                            .unwrap();
                        if ev_tx.send(Ok(buf)).is_err() {
                            break;
                        }
                    }
                }
            });
            Box::pin(async move {
                created.fetch_add(1, Ordering::AcqRel);
                Ok((
                    ReliableLink {
                        transport: "tcp",
                        reader: Box::new(MockReader { rx: ev_rx }),
                        writer: Box::new(TcpStormWriter {
                            tx: req_tx,
                            dropped,
                        }),
                    },
                    None,
                ))
            })
        }
    }

    let created = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new(
        "sfu1:443",
        "default:tcp-storm",
        Arc::new(TcpStormConnector {
            created: Arc::clone(&created),
            dropped: Arc::clone(&dropped),
        }),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("ts")));
    cfg.listener = Some(listener.clone());
    let client = Client::new(cfg);
    client.join().await.unwrap();

    let mut set = tokio::task::JoinSet::new();
    for worker in 0..12u32 {
        let c = client.clone();
        set.spawn(async move {
            let rtp = [0x80u8, 111, 0, 1, 0, 0, 0, 1, 0xaa, 0xbb, 0xcc, 0xdd];
            for iter in 0..35u32 {
                match (worker + iter) % 7 {
                    0 => {
                        let f = c.publish(vec![Track {
                            track_id: (iter % 4) + 1,
                            track_type: TrackType::Audio,
                            ..Default::default()
                        }]);
                        if iter % 2 == 0 {
                            let _ = tokio::time::timeout(Duration::from_micros(50), f).await;
                        } else {
                            let _ = f.await;
                        }
                    }
                    1 => {
                        let f = c.subscribe(vec![TrackSubscription {
                            participant_id: (iter % 6) + 1,
                            track_id: 1,
                            ..Default::default()
                        }]);
                        if iter % 2 == 0 {
                            let _ = tokio::time::timeout(Duration::from_micros(50), f).await;
                        } else {
                            let _ = f.await;
                        }
                    }
                    2 => {
                        let f = c.send_event("ev.reliable", b"payload");
                        if iter % 2 == 0 {
                            let _ = tokio::time::timeout(Duration::from_micros(50), f).await;
                        } else {
                            let _ = f.await;
                        }
                    }
                    3 => {
                        let _ = c.send_unreliable_event("ev.fast", b"u");
                    }
                    4 => {
                        let _ = c.send_rtp(&rtp);
                    }
                    5 => {
                        c.network_changed();
                    }
                    _ => {
                        let _ = c.snapshot();
                    }
                }
                tokio::task::yield_now().await;
            }
        });
    }

    tokio::task::yield_now().await;
    client.leave(None).await.unwrap();
    while let Some(res) = tokio::time::timeout(Duration::from_secs(5), set.join_next())
        .await
        .unwrap()
    {
        res.unwrap();
    }
    assert_eq!(client.state(), ClientState::Closed);
    assert_eq!(listener.close_count.load(Ordering::Acquire), 1);
    drop(client);
    let total_created = created.load(Ordering::Acquire);
    assert!(total_created >= 1);
    wait_for("all tcp storm writers dropped", || {
        dropped.load(Ordering::Acquire) == total_created
    })
    .await;
}

#[tokio::test]
async fn stress_rapid_migration_under_unreliable_event_and_rtp_traffic() {
    use std::sync::atomic::AtomicUsize;

    struct HopConnector {
        created: Arc<AtomicUsize>,
        dropped: Arc<AtomicUsize>,
        hops: Mutex<Vec<mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>>>,
    }
    struct HopWriter {
        tx: mpsc::UnboundedSender<SfuRequest>,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for HopWriter {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::AcqRel);
        }
    }
    impl ReliableWriter for HopWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            let v = frame.to_vec();
            let tx = self.tx.clone();
            Box::pin(async move {
                if v.is_empty() || v[0] < 0x08 {
                    return Ok(());
                }
                if let Some(req) = SfuRequest::decode(&v)? {
                    let _ = tx.send(req);
                }
                Ok(())
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }
    impl Connector for HopConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            let created = Arc::clone(&self.created);
            let dropped = Arc::clone(&self.dropped);
            let hop_idx = self.hops.lock().unwrap().len() as u32;
            let (ev_tx, ev_rx) = mpsc::unbounded_channel();
            let (req_tx, mut req_rx) = mpsc::unbounded_channel();
            self.hops.lock().unwrap().push(ev_tx.clone());
            let target_s = target.to_string();
            tokio::spawn(async move {
                while let Some(req) = req_rx.recv().await {
                    if matches!(req, SfuRequest::Attach(_)) {
                        let mut buf = Vec::new();
                        attached_ev(
                            hop_idx + 1,
                            1,
                            format!("hop-{hop_idx}-{target_s}").as_bytes(),
                        )
                        .encode_frame_into(&mut buf)
                        .unwrap();
                        if ev_tx.send(Ok(buf)).is_err() {
                            break;
                        }
                    }
                }
            });
            Box::pin(async move {
                created.fetch_add(1, Ordering::AcqRel);
                Ok((
                    ReliableLink {
                        transport: "tcp",
                        reader: Box::new(MockReader { rx: ev_rx }),
                        writer: Box::new(HopWriter {
                            tx: req_tx,
                            dropped,
                        }),
                    },
                    None,
                ))
            })
        }
    }

    let created = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let conn = Arc::new(HopConnector {
        created: Arc::clone(&created),
        dropped: Arc::clone(&dropped),
        hops: Mutex::new(Vec::new()),
    });
    struct HopListener {
        attached_gens: Mutex<Vec<u32>>,
        custom_events: Mutex<Vec<CustomEvent>>,
    }
    impl Listener for HopListener {
        fn on_attached(&self, info: AttachedInfo) {
            self.attached_gens.lock().unwrap().push(info.generation);
        }
        fn on_custom_event(&self, ev: CustomEvent) {
            self.custom_events.lock().unwrap().push(ev);
        }
    }

    let sink = GenMediaSink::new();
    let listener = Arc::new(HopListener {
        attached_gens: Mutex::new(Vec::new()),
        custom_events: Mutex::new(Vec::new()),
    });
    let mut cfg = ClientConfig::new("sfu0:443", "default:rapid-mig", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("rm")));
    cfg.listener = Some(listener.clone());
    cfg.migrate_policy = Some(Arc::new(|_| true));
    let client = Client::new(cfg);
    client.set_media_sink(Some(sink.clone()));
    client.join().await.unwrap();

    let push_rtp = |hop: usize, marker: u8| {
        if let Some(tx) = conn.hops.lock().unwrap().get(hop) {
            let mut frame = vec![
                FLOW_RTP as u8,
                0x80,
                111,
                0,
                marker,
                0,
                0,
                0,
                1,
                0,
                0,
                0,
                1,
                marker,
            ];
            frame.extend_from_slice(b"pcm");
            let _ = tx.send(Ok(frame));
        }
    };
    let push_custom = |hop: usize, name: &str| {
        if let Some(tx) = conn.hops.lock().unwrap().get(hop) {
            let mut ev_raw = Vec::new();
            encode_custom_event_payload_into(name, &[hop as u8], false, &mut ev_raw).unwrap();
            let mut frame = Vec::with_capacity(1 + ev_raw.len());
            frame.push(FLOW_EPHEMERAL as u8);
            frame.extend_from_slice(&ev_raw);
            let _ = tx.send(Ok(frame));
        }
    };

    for hop in 1..=4usize {
        // Send outbound traffic right across the migration boundary.
        let _ = client.send_unreliable_event("tick", &[hop as u8]);
        let _ = client.send_rtp(&[0x80, 111, 0, hop as u8, 0, 0, 0, 1, 1, 2, 3, 4]);
        push_rtp(hop - 1, hop as u8);
        push_custom(hop - 1, "old_hop");

        // Trigger SFU migration to the next host.
        if let Some(tx) = conn.hops.lock().unwrap().get(hop - 1) {
            let mut raw = Vec::new();
            SfuEvent::Migrate(Migrate {
                url: format!("wss://sfu{hop}.example/signal/v2"),
                resume_token: format!("tok-{hop}").into_bytes(),
                deadline_ms: 5_000,
                reason: GoAwayReason::Rebalance,
            })
            .encode_frame_into(&mut raw)
            .unwrap();
            let _ = tx.send(Ok(raw));
        }
        wait_for("hop migration attached", || {
            conn.hops.lock().unwrap().len() > hop
                && listener.attached_gens.lock().unwrap().len() > hop
        })
        .await;

        // Inject a late RTP packet on the previous hop; its generation must stay older.
        push_rtp(hop - 1, 0xf0 + hop as u8);
        push_rtp(hop, 0x80 + hop as u8);
        push_custom(hop, "new_hop");
    }

    wait_for("new_hop custom events received", || {
        listener
            .custom_events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.name == "new_hop")
            .count()
            == 4
    })
    .await;

    let attached_gens = listener.attached_gens.lock().unwrap().clone();
    assert_eq!(attached_gens.len(), 5);
    assert!(
        attached_gens.windows(2).all(|w| w[0] < w[1]),
        "attached generations must be strictly monotonic: {attached_gens:?}"
    );
    let sink_gens = sink.gens.lock().unwrap().clone();
    assert!(
        sink_gens.windows(2).all(|w| w[0] <= w[1]),
        "sink generations must be monotonic: {sink_gens:?}"
    );
    let latest_gen = *attached_gens.last().unwrap();
    for (g, pkt) in sink.rtp.lock().unwrap().iter() {
        if let Some(&marker) = pkt.get(3) {
            if (0xf1..=0xf4).contains(&marker) {
                assert!(
                    *g < latest_gen,
                    "stale hop packet marker={marker:#x} leaked onto latest gen {latest_gen}"
                );
            }
        }
    }

    client.leave(None).await.unwrap();
    drop(client);
    let total_created = created.load(Ordering::Acquire);
    assert_eq!(total_created, 5);
    wait_for("all hop writers dropped", || {
        dropped.load(Ordering::Acquire) == total_created
    })
    .await;
}

#[tokio::test]
async fn leave_with_final_stats_times_out_when_tx_mutex_is_held() {
    use tokio::sync::Notify;

    struct StallWriter {
        tx: mpsc::UnboundedSender<Vec<u8>>,
        stall_next: Arc<std::sync::atomic::AtomicBool>,
        entered_stall: Arc<Notify>,
        release_stall: Arc<Notify>,
    }
    impl ReliableWriter for StallWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            let data = frame.to_vec();
            let stall = self.stall_next.swap(false, Ordering::AcqRel);
            let entered = Arc::clone(&self.entered_stall);
            let release = Arc::clone(&self.release_stall);
            let tx = self.tx.clone();
            Box::pin(async move {
                if stall {
                    entered.notify_one();
                    release.notified().await;
                    return Ok(());
                }
                let _ = tx.send(data);
                Ok(())
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }
    struct ChanReader(mpsc::UnboundedReceiver<Vec<u8>>);
    impl ReliableReader for ChanReader {
        fn read_frame<'a>(
            &'a mut self,
            dst: &'a mut Vec<u8>,
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async move {
                match self.0.recv().await {
                    Some(b) => {
                        dst.clear();
                        dst.extend_from_slice(&b);
                        Ok(())
                    }
                    None => Err(SignalError::Closed(CloseCode::Unavailable)),
                }
            })
        }
    }
    struct StallConnector {
        reader: std::sync::Mutex<Option<mpsc::UnboundedReceiver<Vec<u8>>>>,
        writer: mpsc::UnboundedSender<Vec<u8>>,
        stall_next: Arc<std::sync::atomic::AtomicBool>,
        entered_stall: Arc<Notify>,
        release_stall: Arc<Notify>,
    }
    impl Connector for StallConnector {
        fn connect<'a>(
            &'a self,
            _target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            let r = self.reader.lock().unwrap().take().unwrap();
            let w = self.writer.clone();
            let stall_next = Arc::clone(&self.stall_next);
            let entered_stall = Arc::clone(&self.entered_stall);
            let release_stall = Arc::clone(&self.release_stall);
            Box::pin(async move {
                Ok((
                    ReliableLink {
                        transport: "tcp",
                        reader: Box::new(ChanReader(r)),
                        writer: Box::new(StallWriter {
                            tx: w,
                            stall_next,
                            entered_stall,
                            release_stall,
                        }),
                    },
                    None,
                ))
            })
        }
    }

    let (srv_tx, srv_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let (tx_frames, mut rx_frames) = mpsc::unbounded_channel::<Vec<u8>>();
    let stall_next = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entered_stall = Arc::new(Notify::new());
    let release_stall = Arc::new(Notify::new());

    let srv = tokio::spawn(async move {
        let mut out = Vec::new();
        while let Some(frame) = rx_frames.recv().await {
            if frame[0] >= 0x08 {
                if let Ok(Some(SfuRequest::Attach(_))) = SfuRequest::decode(&frame) {
                    attached_ev(1, 0, b"r1")
                        .encode_frame_into(&mut out)
                        .unwrap();
                    let _ = srv_tx.send(out.clone());
                }
            }
        }
    });

    let mut cfg = ClientConfig::new(
        "127.0.0.1:4433",
        "default:r1-stalled-tx",
        Arc::new(StallConnector {
            reader: std::sync::Mutex::new(Some(srv_rx)),
            writer: tx_frames,
            stall_next: Arc::clone(&stall_next),
            entered_stall: Arc::clone(&entered_stall),
            release_stall: Arc::clone(&release_stall),
        }),
    );
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    let client = Client::new(cfg);
    client.join().await.unwrap();

    // Hold l.tx via a concurrent publish() stalled inside write_frame.
    stall_next.store(true, Ordering::Release);
    let pub_client = client.clone();
    let pub_task = tokio::spawn(async move {
        let _ = pub_client.publish(vec![]).await;
    });
    tokio::time::timeout(Duration::from_secs(2), entered_stall.notified())
        .await
        .expect("publish must acquire l.tx and stall in write_frame");

    let stats_tracks = [TrackRxStats {
        track_id: 7,
        source_epoch: 1,
        played_ms: 100,
        ..Default::default()
    }];
    let start = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_millis(750),
        client.leave(Some((1, &stats_tracks, AudioHealthStats::default()))),
    )
    .await
    .expect("leave(Some(final_stats)) must respect drain_deadline even while l.tx is held")
    .unwrap();
    assert!(start.elapsed() < Duration::from_millis(750));

    release_stall.notify_waiters();
    let _ = pub_task.await;
    srv.abort();
}

#[tokio::test]
async fn join_retries_drain_unavailable_and_transport_error_but_call_full_is_terminal() {
    // 1. Initial join retries Drain, Unavailable, and transient transport error, then succeeds.
    let conn = Arc::new(ScriptedConnector::new());
    let mut drain_srv = conn.push_link("sfu-retry:443");
    let mut unavail_srv = conn.push_link("sfu-retry:443");
    conn.push_err("sfu-retry:443", SignalError::Unavailable("blip".into()));
    let mut ok_srv = conn.push_link("sfu-retry:443");

    let mut cfg = ClientConfig::new("sfu-retry:443", "default:join-retry", conn.clone());
    cfg.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg.reconnect_backoff = Duration::from_millis(5);
    cfg.max_backoff = Duration::from_millis(20);
    cfg.max_retries = 4;
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        drain_srv.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    drain_srv.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Drain,
    }));
    assert!(matches!(
        unavail_srv.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    unavail_srv.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Unavailable,
    }));
    assert!(matches!(
        ok_srv.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    ok_srv.send_event(&attached_ev(1, 0, b"r-ok"));
    join_task.await.unwrap().unwrap();
    assert_eq!(client.state(), ClientState::Attached);
    assert_eq!(conn.seen_targets().len(), 4);
    client.leave(None).await.unwrap();

    // 2. max_retries bounds retries on repeated Unavailable rejections.
    let conn_cap = Arc::new(ScriptedConnector::new());
    let mut u1 = conn_cap.push_link("sfu-cap:443");
    let mut u2 = conn_cap.push_link("sfu-cap:443");
    let mut cfg_cap = ClientConfig::new("sfu-cap:443", "default:join-cap", conn_cap.clone());
    cfg_cap.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg_cap.reconnect_backoff = Duration::from_millis(5);
    cfg_cap.max_backoff = Duration::from_millis(10);
    cfg_cap.max_retries = 1;
    let client_cap = Client::new(cfg_cap);
    let cap_task = tokio::spawn({
        let c = client_cap.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        u1.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    u1.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Unavailable,
    }));
    assert!(matches!(
        u2.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    u2.send_event(&SfuEvent::Close(Close {
        code: CloseCode::Unavailable,
    }));
    let err = cap_task.await.unwrap().unwrap_err();
    assert_eq!(err, SignalError::Closed(CloseCode::Unavailable));
    assert_eq!(client_cap.state(), ClientState::Closed);
    assert_eq!(conn_cap.seen_targets().len(), 2);

    // 3. CallFull on initial join is immediately terminal (no retries).
    let conn_full = Arc::new(ScriptedConnector::new());
    let mut full_srv = conn_full.push_link("sfu-full:443");
    let listener = Arc::new(RecordingListener::default());
    let mut cfg_full = ClientConfig::new("sfu-full:443", "default:join-full", conn_full.clone());
    cfg_full.tokens = Some(Arc::new(FixedTokens::new("tok")));
    cfg_full.listener = Some(listener.clone());
    cfg_full.reconnect_backoff = Duration::from_millis(5);
    cfg_full.max_retries = 5;
    let client_full = Client::new(cfg_full);
    let full_task = tokio::spawn({
        let c = client_full.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        full_srv.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    full_srv.send_event(&SfuEvent::Close(Close {
        code: CloseCode::CallFull,
    }));
    let err = full_task.await.unwrap().unwrap_err();
    assert_eq!(err, SignalError::Closed(CloseCode::CallFull));
    assert_eq!(client_full.state(), ClientState::Closed);
    assert_eq!(conn_full.seen_targets().len(), 1);
    assert_eq!(*listener.closed.lock().unwrap(), vec![CloseCode::CallFull]);
}

#[tokio::test]
async fn migrate_policy_rejecting_active_target_refuses_fresh_jwt_on_reconnect() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    let mut sfu_b = conn.push_link("wss://sfu-b:443/signal/v2");
    let mut entry_rejoin = conn.push_link("sfu-a:443");

    let tokens = Arc::new(FixedTokens::new("jwt"));
    let listener = Arc::new(RecordingListener::default());
    let allow_b = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let allow_b_cb = allow_b.clone();
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-policy-revoke", conn.clone());
    cfg.tokens = Some(tokens.clone());
    cfg.listener = Some(listener.clone());
    cfg.reconnect_backoff = Duration::from_millis(10);
    cfg.migrate_policy = Some(Arc::new(move |target| {
        target == "wss://sfu-b:443/signal/v2" && allow_b_cb.load(Ordering::Acquire)
    }));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-a".into(),
        resume_token: b"r-a".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();

    // Migrate to sfu-b while policy permits it.
    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-b:443/signal/v2".into(),
        resume_token: b"r-mig".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_b.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_b.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-b".into(),
        resume_token: b"r-b".to_vec(),
        self_participant_id: 1,
        epoch: 2,
        ..Default::default()
    }));
    tokio::time::timeout(Duration::from_secs(2), async {
        while listener.attached.lock().unwrap().len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let _calls_before = tokens.calls.load(Ordering::Acquire);

    // Revoke policy for sfu-b, then fail sfu-b with ResumeExpired.
    // Reconnect must fall back to entrypoint sfu-a rather than sending a fresh JWT to sfu-b.
    allow_b.store(false, Ordering::Release);
    sfu_b.send_event(&SfuEvent::Close(Close {
        code: CloseCode::ResumeExpired,
    }));
    let req = tokio::time::timeout(Duration::from_secs(2), entry_rejoin.req_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(req, SfuRequest::Attach(_)));
    assert_eq!(
        conn.seen_targets(),
        vec!["sfu-a:443", "wss://sfu-b:443/signal/v2", "sfu-a:443"]
    );
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn migrate_policy_returning_false_on_same_host_refuses_fresh_jwt() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    let mut sfu_a_alt = conn.push_link("wss://sfu-a:8443/signal/v2");
    let mut entry_rejoin = conn.push_link("sfu-a:443");
    let tokens = Arc::new(FixedTokens::new("jwt"));
    let listener = Arc::new(RecordingListener::default());
    let allow_alt = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let allow_alt_cb = allow_alt.clone();
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-same-host-deny", conn.clone());
    cfg.tokens = Some(tokens.clone());
    cfg.listener = Some(listener.clone());
    cfg.reconnect_backoff = Duration::from_millis(10);
    // Explicit false for a distinct same-host target must override same_host() fallback.
    cfg.migrate_policy = Some(Arc::new(move |target| {
        target == "wss://sfu-a:8443/signal/v2" && allow_alt_cb.load(Ordering::Acquire)
    }));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-a".into(),
        resume_token: b"r-a".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();

    sfu_a.send_event(&SfuEvent::Migrate(Migrate {
        url: "wss://sfu-a:8443/signal/v2".into(),
        resume_token: b"r-mig".to_vec(),
        deadline_ms: 2000,
        reason: GoAwayReason::Rebalance,
    }));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), sfu_a_alt.req_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a_alt.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-a-alt".into(),
        resume_token: b"r-alt".to_vec(),
        self_participant_id: 1,
        epoch: 2,
        ..Default::default()
    }));
    tokio::time::timeout(Duration::from_secs(2), async {
        while listener.attached.lock().unwrap().len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let calls_before = tokens.calls.load(Ordering::Acquire);

    allow_alt.store(false, Ordering::Release);
    sfu_a_alt.send_event(&SfuEvent::Close(Close {
        code: CloseCode::ResumeExpired,
    }));
    let req = tokio::time::timeout(Duration::from_secs(2), entry_rejoin.req_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(req, SfuRequest::Attach(_)));
    assert_eq!(
        conn.seen_targets(),
        vec!["sfu-a:443", "wss://sfu-a:8443/signal/v2", "sfu-a:443"],
        "must fall back to entrypoint rather than sending a fresh JWT to a policy-denied same-host target"
    );
    let _ = calls_before;
    client.leave(None).await.unwrap();
}

#[tokio::test]
async fn resume_expired_on_configured_url_allows_fresh_jwt_even_if_policy_rejects_it() {
    let conn = Arc::new(ScriptedConnector::new());
    let mut sfu_a = conn.push_link("sfu-a:443");
    let mut sfu_a_retry = conn.push_link("sfu-a:443");
    let tokens = Arc::new(FixedTokens::new("jwt"));
    let listener = Arc::new(RecordingListener::default());
    let mut cfg = ClientConfig::new("sfu-a:443", "default:call-cfg-url-allow", conn.clone());
    cfg.tokens = Some(tokens.clone());
    cfg.listener = Some(listener.clone());
    cfg.reconnect_backoff = Duration::from_millis(10);
    // Policy only allows another target, never cfg.url.
    cfg.migrate_policy = Some(Arc::new(|target| target == "wss://sfu-b:443/signal/v2"));
    let client = Client::new(cfg);

    let join_task = tokio::spawn({
        let c = client.clone();
        async move { c.join().await }
    });
    assert!(matches!(
        sfu_a.req_rx.recv().await.unwrap(),
        SfuRequest::Attach(_)
    ));
    sfu_a.send_event(&SfuEvent::Attached(Attached {
        session_id: "sess-a".into(),
        resume_token: b"r-a".to_vec(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    }));
    join_task.await.unwrap().unwrap();
    let calls_before = tokens.calls.load(Ordering::Acquire);

    sfu_a.send_event(&SfuEvent::Close(Close {
        code: CloseCode::ResumeExpired,
    }));
    let req = tokio::time::timeout(Duration::from_secs(2), sfu_a_retry.req_rx.recv())
        .await
        .unwrap()
        .unwrap();
    match req {
        SfuRequest::Attach(att) => match att.mode {
            Some(AttachMode::Join(j)) => assert_eq!(j.token, b"jwt-2"),
            other => panic!("expected fresh join attach mode, got {other:?}"),
        },
        other => panic!("expected join attach, got {other:?}"),
    }
    assert!(
        tokens.calls.load(Ordering::Acquire) > calls_before,
        "must fetch a fresh JWT on ResumeExpired for configured url"
    );
    client.leave(None).await.unwrap();
}

fn loopback_tls_with_ip() -> (Arc<rustls::RootCertStore>, rustls::ServerConfig) {
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut scfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key.into())
        .unwrap();
    scfg.alpn_protocols = vec![ALPN.to_vec()];
    (Arc::new(roots), scfg)
}

async fn bind_shared_loopback_port() -> (tokio::net::UdpSocket, TcpListener, u16) {
    for _ in 0..16 {
        let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = udp.local_addr().unwrap().port();
        if let Ok(tcp) = TcpListener::bind(("127.0.0.1", port)).await {
            return (udp, tcp, port);
        }
    }
    panic!("failed to bind matching UDP and TCP loopback port");
}

#[tokio::test]
async fn default_connector_prefers_quic_over_tcp_on_initial_packet_loss() {
    use media_signal::transport::DefaultConnector;

    let (roots, scfg) = loopback_tls_with_ip();
    let qscfg = quinn::crypto::rustls::QuicServerConfig::try_from(scfg.clone()).unwrap();
    let srv_cfg = quinn::ServerConfig::with_crypto(Arc::new(qscfg));
    let ep = quinn::Endpoint::server(srv_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
    let quic_backend = ep.local_addr().unwrap();

    let (front_udp, tcp_listener, port) = bind_shared_loopback_port().await;
    let front_udp = Arc::new(front_udp);
    let tcp_acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(scfg));
    let tcp_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = tcp_listener.accept().await {
            let acceptor = tcp_acceptor.clone();
            tokio::spawn(async move {
                if let Ok(mut tls) = acceptor.accept(tcp).await {
                    let mut buf = [0u8; 64];
                    let _ = tls.read(&mut buf).await;
                }
            });
        }
    });

    let quic_task = tokio::spawn(async move {
        if let Some(incoming) = ep.accept().await {
            if let Ok(conn) = incoming.await {
                if let Ok((_send, _recv)) = conn.accept_bi().await {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    });

    // Drop the first two client-to-server UDP packets and delay subsequent packets by 20 ms
    // so QUIC recovers on PTO #2 (~675 ms) after TCP finishes TLS (~605 ms), exercising
    // both the stagger and the preference hold end-to-end.
    let proxy_task = tokio::spawn({
        let front = Arc::clone(&front_udp);
        async move {
            let back = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
            let mut client_addr: Option<std::net::SocketAddr> = None;
            let mut c2s_seen = 0usize;
            let mut buf_c = [0u8; 2048];
            let mut buf_s = [0u8; 2048];
            loop {
                tokio::select! {
                    res = front.recv_from(&mut buf_c) => {
                        let Ok((n, src)) = res else { break; };
                        client_addr = Some(src);
                        c2s_seen += 1;
                        if c2s_seen <= 2 {
                            continue;
                        }
                        let pkt = buf_c[..n].to_vec();
                        let b = Arc::clone(&back);
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            let _ = b.send_to(&pkt, quic_backend).await;
                        });
                    }
                    res = back.recv_from(&mut buf_s) => {
                        let Ok((n, _)) = res else { break; };
                        if let Some(dst) = client_addr {
                            let pkt = buf_s[..n].to_vec();
                            let f = Arc::clone(&front);
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_millis(20)).await;
                                let _ = f.send_to(&pkt, dst).await;
                            });
                        }
                    }
                }
            }
        }
    });

    let connector = DefaultConnector::new(roots);
    let target = format!("127.0.0.1:{port}");
    let (mut link, media) =
        tokio::time::timeout(Duration::from_secs(4), connector.connect(&target))
            .await
            .expect("connect timed out")
            .expect("connect failed");

    let transport = link.transport;
    link.writer.close().await;
    proxy_task.abort();
    tcp_task.abort();
    quic_task.abort();

    assert_eq!(
        transport, "quic",
        "single initial packet loss must still connect over QUIC instead of falling back to TCP"
    );
    assert!(media.is_some());
}

#[tokio::test]
async fn default_connector_falls_back_to_tcp_when_udp_blackholed() {
    use media_signal::transport::DefaultConnector;

    let (roots, scfg) = loopback_tls_with_ip();
    let (_blackhole_udp, tcp_listener, port) = bind_shared_loopback_port().await;
    let tcp_acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(scfg));
    let tcp_task = tokio::spawn(async move {
        if let Ok((tcp, _)) = tcp_listener.accept().await {
            if let Ok(mut tls) = tcp_acceptor.accept(tcp).await {
                let mut buf = [0u8; 64];
                let _ = tls.read(&mut buf).await;
            }
        }
    });

    let connector = DefaultConnector::new(roots);
    let target = format!("127.0.0.1:{port}");
    let start = tokio::time::Instant::now();
    let (mut link, media) =
        tokio::time::timeout(Duration::from_millis(3000), connector.connect(&target))
            .await
            .expect("blackholed UDP must fall back to TCP within 3s")
            .expect("TCP fallback failed");
    let elapsed = start.elapsed();

    let transport = link.transport;
    link.writer.close().await;
    tcp_task.abort();

    assert_eq!(transport, "tcp");
    assert!(media.is_none());
    assert!(
        elapsed < Duration::from_millis(3000),
        "TCP fallback took too long: {elapsed:?}"
    );
}
