//! Signal v2 (`stream.video.sfu.signal.v2`) Android host powered by [`media_signal::Client`].
//!
//! Reuses `media_signal` directly for Tokio + Quinn + Rustls + WebSocket + Happy Eyeballs +
//! make-before-break migration + 1-RTT `Attach.subscribe` + media Flows 0..3 (QUIC datagrams
//! or TLS/TCP & WSS tunneling) + `QST1` stats. Adds lock-free `rtrb` 48 kHz mono float PCM rings,
//! plain `libopus` 20 ms encode/decode (neural features stay off), RFC 3550 RTP packetization/
//! playout via `media_base`, periodic `QST1` reporting on Flow 2, and a poll-only JSON event queue
//! + request-ID token broker so JNI never attaches threads or calls back into Java.
//!
//! Security: TLS verification is always strict (explicit `ca_pem`, Android platform trust roots
//! passed as PEM from Kotlin, or OS PEM root store / Android CA cert directories). Fails closed
//! when no roots are available or when the SFU reports `e2ee_enabled = true`. Never logs JWTs,
//! resume tokens, secrets, or PCM audio.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::codec::{roots_from_pem, OpusCodec};
pub use media_base::jitter::PlayoutDelay;
use media_base::{FRAME_SAMPLES, SAMPLE_RATE};
use media_protocol::{DEFAULT_PAYLOAD_TYPE, OPUS_FMTP, RED_PAYLOAD_TYPE, RTX_PAYLOAD_TYPE};
use media_signal::transport::{BoxFuture, Connector, DefaultConnector, MediaSink};
use media_signal::{
    is_valid_migrate_url, parse_connector_target, validate_custom_event, validate_publish_tracks,
    validate_subscriptions, AttachedInfo, AudioHealthStats, CallGrants, CallSnapshot,
    Client as SigClient, ClientConfig as SigClientConfig, ClientState, CloseCode, CodecId,
    CustomEvent, Encoding, InboundTracks, Layer, Listener, ParticipantView, PublishOption,
    RemoteMute, ResolvedMediaRoute, SessionUpdate, SignalError, StateDelta, TokenProvider, Track,
    TrackRxStats, TrackSubscription, TrackType, WS_PATH,
};
use tokio::sync::{mpsc, oneshot, Notify};

/// Ring capacity in samples (400 ms each way at 48 kHz).
const RING: usize = 48_000 * 2 / 5;
/// Render samples kept ahead of the output audio thread (10 ms = half frame).
const RENDER_AHEAD: usize = FRAME_SAMPLES / 2;
/// Standard dynamic Opus RTP payload type (RFC 7587, matching WebRTC).
const OPUS_PT: u8 = DEFAULT_PAYLOAD_TYPE;
/// Default Opus bitrate matching WebRTC VOIP when config leaves bitrate <= 0.
const DEFAULT_BITRATE: i32 = 32_000;
/// 20 ms frame period in milliseconds.
const FRAME_MS: u64 = 20;
/// Periodic QST1 stats reporting interval on Flow 2.
const STATS_INTERVAL_MS: u64 = 1_000;
/// Wire limit for tracks per QST1 report (`media_protocol::MAX_STATS_TRACKS`).
const MAX_STATS_TRACKS: usize = 16;
/// Wire limit for serialized QST1 frame size (`media_protocol::MAX_STATS_FRAME`).
const MAX_STATS_FRAME: usize = 600;
/// Bounded inbound RTP queue capacity between the transport receive loop and host thread.
const INBOUND_RTP_CAP: usize = 256;
/// Bounded inbound RTCP queue capacity between the transport receive loop and host thread.
const INBOUND_RTCP_CAP: usize = 64;
/// Maximum age of a queued inbound RTP packet before dropping as stale.
const MAX_RTP_AGE: Duration = Duration::from_millis(500);
/// Maximum capture frames encoded and sent per 10 ms host tick.
const MAX_CAPTURE_FRAMES_PER_TICK: usize = 4;
/// Maximum capture backlog kept before dropping stale microphone audio (160 ms).
const MAX_CAPTURE_BACKLOG_SAMPLES: usize = 8 * FRAME_SAMPLES;
/// Maximum queued reliable events before dropping stale `state_delta` frames.
const MAX_RELIABLE_EVENTS: usize = 512;
/// Maximum single CA certificate file read from Android CA directories.
const MAX_CA_FILE_BYTES: u64 = 256 * 1024;
/// Maximum total PEM bytes accumulated from Android CA directories.
const MAX_CA_DIR_BYTES: usize = 8 * 1024 * 1024;
/// Synchronous timeout for control commands dispatched to the host loop.
const CTL_TIMEOUT: Duration = Duration::from_secs(5);
/// Timeout waiting for Kotlin/app `supply_token` before failing the attach attempt.
const DEFAULT_TOKEN_TIMEOUT: Duration = Duration::from_secs(10);

/// Typed error returned by [`Host`] control operations so JNI can map
/// invalid input to `IllegalArgumentException` and operational failures to
/// `IllegalStateException`.
#[derive(Debug, Clone)]
pub enum HostError {
    /// Invalid caller input (malformed JSON, schema violation, invalid config).
    InvalidArgument(String),
    /// Operational or lifecycle failure (timeout, client closed, transport error).
    State(String),
}

impl std::fmt::Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidArgument(msg) | Self::State(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for HostError {}

impl From<SignalError> for HostError {
    fn from(e: SignalError) -> Self {
        match e {
            SignalError::Invalid(m) => Self::InvalidArgument(m.into()),
            other => Self::State(other.to_string()),
        }
    }
}

/// Android updatable Conscrypt and legacy system CA certificate directories.
const ANDROID_CA_DIRS: &[&str] = &[
    "/apex/com.android.conscrypt/cacerts",
    "/system/etc/security/cacerts",
];

/// Configuration for [`Host`].
#[derive(Clone)]
pub struct HostConfig {
    pub url: String,
    pub call_cid: String,
    pub unified_session_id: String,
    /// Optional initial join JWT (consumed on first token request; never logged).
    pub initial_token: Option<String>,
    /// Explicit pinned CA certificate(s) in PEM format (or platform roots exported from Kotlin).
    /// When empty, falls back strictly to OS PEM CA bundle files and Android CA directories;
    /// fails closed if none are found. Never skips TLS verification.
    pub ca_pem: Vec<u8>,
    pub include_metadata: bool,
    /// Unsupported on Android; setting `true` fails closed during construction.
    pub e2ee: bool,
    /// Publish a default Opus audio track on join and send uplink RTP from the capture ring.
    pub publish_audio: bool,
    /// Opus encoder bitrate in bps (`<= 0` uses 32_000).
    pub bitrate: i32,
    /// Enable RFC 2198 RED (`PT 63`, 2 redundant frames `n-2, n-1`, matching WebRTC) on uplink audio over QUIC.
    pub red: bool,
    /// Enable RFC 4588 RTX (`PT 112`, separate `rtx_ssrc`) retransmission on uplink audio.
    pub rtx: bool,
    /// Enable Opus discontinuous transmission (DTX) on the default published audio track.
    pub dtx: bool,
    /// Playout delay range for remote audio. An agent can afford a longer one than a person
    /// (README, "Jitter buffer"). Out-of-range values are clamped.
    pub playout_delay: PlayoutDelay,
    /// Maximum reconnect/join retry attempts (`0` means unlimited until `leave()` or terminal close).
    pub max_retries: usize,
    /// Allow `Migrate` to target a different host than the configured entrypoint (default `false`).
    /// Plaintext `ws://` downgrades remain blocked regardless of this setting.
    pub allow_cross_host_migrate: bool,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            call_cid: String::new(),
            unified_session_id: String::new(),
            initial_token: None,
            ca_pem: Vec::new(),
            include_metadata: false,
            e2ee: false,
            publish_audio: true,
            bitrate: DEFAULT_BITRATE,
            red: true,
            rtx: true,
            dtx: true,
            playout_delay: PlayoutDelay::DEFAULT,
            max_retries: 0,
            allow_cross_host_migrate: false,
        }
    }
}

mod json;
mod mini_json;
mod pipeline;
mod queues;
#[cfg(test)]
mod tests;

use json::*;
use mini_json::{JsonObj, JsonVal, JsonWriter};
use pipeline::*;
use queues::*;

/// Cryptographically strong random bytes backed by `rustls`'s already-linked `ring` CSPRNG.
/// Falls back to `RandomState` only if OS randomness fails, avoiding panics.
fn random_bytes<const N: usize>() -> [u8; N] {
    let mut buf = [0u8; N];
    #[allow(deprecated)]
    if rustls::crypto::ring::default_provider()
        .secure_random
        .fill(&mut buf)
        .is_err()
    {
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        for chunk in buf.chunks_mut(8) {
            let v = RandomState::new().build_hasher().finish().to_ne_bytes();
            chunk.copy_from_slice(&v[..chunk.len()]);
        }
    }
    buf
}

pub(super) fn random_u16() -> u16 {
    u16::from_ne_bytes(random_bytes::<2>())
}

pub(super) fn random_u32() -> u32 {
    u32::from_ne_bytes(random_bytes::<4>())
}

#[cfg(test)]
pub(super) fn random_u64() -> u64 {
    u64::from_ne_bytes(random_bytes::<8>())
}

// -----------------------------------------------------------------------------
// Host control commands + Host
// -----------------------------------------------------------------------------

/// The host-thread end of a blocking control call; see [`Host::request`].
struct CtlRequest {
    _permit: tokio::sync::OwnedSemaphorePermit,
    reply: std_mpsc::SyncSender<Result<(), HostError>>,
    cancelled: Arc<AtomicBool>,
    cancel: Arc<Notify>,
    deadline: Instant,
}

impl CtlRequest {
    fn expired(&self) -> bool {
        self.cancelled.load(Ordering::Acquire) || Instant::now() >= self.deadline
    }

    /// Run `fut` until it finishes, or `None` once the caller gave up.
    async fn run<T>(&self, fut: impl std::future::Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            _ = self.cancel.notified() => None,
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(self.deadline)) => None,
            r = fut => Some(r),
        }
    }

    fn finish(&self, res: Result<(), HostError>) {
        let _ = self.reply.try_send(res);
    }

    /// Answer with the outcome of [`Self::run`].
    fn finish_run(&self, what: &str, outcome: Option<Result<(), SignalError>>) {
        self.finish(match outcome {
            Some(res) => res.map_err(HostError::from),
            None => Err(HostError::State(format!("{what} timed out"))),
        });
    }
}

enum Ctl {
    Preconnect,
    Join,
    Publish {
        tracks: Vec<Track>,
        req: CtlRequest,
    },
    PublishCommitted {
        seq: u64,
        tracks: Vec<Track>,
    },
    Subscribe {
        subs: Vec<TrackSubscription>,
        req: CtlRequest,
    },
    SendEvent {
        name: String,
        data: Vec<u8>,
        req: CtlRequest,
    },
    Mute(bool),
    EvictMuted(String),
    SetSoftwareAec {
        enabled: bool,
        delay_ms: i32,
    },
    SetAudioLevelInterval(u32),
}

struct DoneSignal {
    done: Mutex<bool>,
    cv: Condvar,
}

impl DoneSignal {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            done: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn mark_done(&self) {
        if let Ok(mut d) = self.done.lock() {
            *d = true;
            self.cv.notify_all();
        }
    }

    fn wait(&self) {
        let Ok(mut d) = self.done.lock() else {
            return;
        };
        while !*d {
            match self.cv.wait(d) {
                Ok(next) => d = next,
                Err(_) => return,
            }
        }
    }
}

struct ShutdownGuard {
    events: Arc<EventQueue>,
    tokens: Arc<TokenBroker>,
    rtp_q: Arc<InboundRtpQueue>,
    rtcp_q: Arc<InboundRtcpQueue>,
    done: Arc<DoneSignal>,
    thread_panic_closed: Arc<AtomicBool>,
}

impl Drop for ShutdownGuard {
    fn drop(&mut self) {
        if std::thread::panicking() && !self.thread_panic_closed.swap(true, Ordering::AcqRel) {
            self.events.push_reliable(
                EventPriority::Critical,
                JsonWriter::object_string(|o| {
                    o.field_str("type", "error");
                    o.field_str("code", "internal_error");
                    o.field_str("message", "host worker panicked");
                }),
            );
            self.events.push_reliable(
                EventPriority::Critical,
                JsonWriter::object_string(|o| {
                    o.field_str("type", "closed");
                    o.field_str("code", "internal_error");
                }),
            );
        }
        self.tokens.close();
        self.rtp_q.close();
        self.rtcp_q.close();
        self.events.close();
        self.done.mark_done();
    }
}

fn run_host_runtime<F: FnOnce(&tokio::runtime::Runtime)>(
    rt: tokio::runtime::Runtime,
    timeout: Duration,
    f: F,
) -> std::thread::Result<()> {
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&rt)));
    rt.shutdown_timeout(timeout);
    res
}

/// Thread-safe Signal v2 client host with lock-free PCM rings, plain Opus codec,
/// RTP packetization/playout, periodic QST1 stats, and a poll-only JSON event queue.
pub struct Host {
    client: SigClient,
    ctl: mpsc::Sender<Ctl>,
    shutdown: Arc<Notify>,
    requests: Arc<tokio::sync::Semaphore>,
    events: Arc<EventQueue>,
    tokens: Arc<TokenBroker>,
    media_blocked: Arc<AtomicBool>,
    capture_muted: Arc<AtomicBool>,
    mute_lock: Mutex<()>,
    muted_participants: Arc<Mutex<HashSet<String>>>,
    has_muted_participants: Arc<AtomicBool>,
    has_snapshot: Arc<AtomicBool>,
    self_participant_id: Arc<AtomicU32>,
    self_session_id: Arc<Mutex<String>>,
    participant_identities: Arc<Mutex<ParticipantIdentityCache>>,
    capture: Endpoint<rtrb::Producer<f32>>,
    capture_notify: Arc<Notify>,
    capture_dropped_samples: Arc<AtomicU64>,
    render: Endpoint<rtrb::Consumer<f32>>,
    render_notify: Arc<Notify>,
    thread: Mutex<Option<JoinHandle<()>>>,
    done: Arc<DoneSignal>,
    left: AtomicBool,
    overflow_once: AtomicBool,
    closed_once: Arc<AtomicBool>,
    call_cid: String,
    unified_session_id: String,
    codecs: Vec<CodecId>,
    local_ssrc: u32,
    local_rtx_ssrc: u32,
    #[cfg(test)]
    active_pub_ssrc: Arc<AtomicU32>,
}

fn enqueue_ctl(
    ctl: &mpsc::Sender<Ctl>,
    overflow_once: &AtomicBool,
    closed_once: &AtomicBool,
    events: &EventQueue,
    shutdown: &Notify,
    command: Ctl,
) {
    if let Err(mpsc::error::TrySendError::Full(_)) = ctl.try_send(command) {
        if !overflow_once.swap(true, Ordering::AcqRel) {
            events.push_reliable(
                EventPriority::Critical,
                JsonWriter::object_string(|o| {
                    o.field_str("type", "error");
                    o.field_str("code", "control_overflow");
                    o.field_str("message", "control queue full");
                }),
            );
            if !closed_once.swap(true, Ordering::AcqRel) {
                events.push_reliable(
                    EventPriority::Critical,
                    JsonWriter::object_string(|o| {
                        o.field_str("type", "closed");
                        o.field_str("code", "control_overflow");
                    }),
                );
            }
            shutdown.notify_one();
        }
    }
}

impl Host {
    /// Start the host thread using strict TLS verification (`ca_pem`, OS PEM root bundles,
    /// or Android CA certificate directories). Fails closed if no roots are available or if
    /// `cfg.e2ee` is `true`.
    pub fn new(cfg: HostConfig) -> anyhow::Result<Self> {
        if cfg.e2ee {
            anyhow::bail!("e2ee is not supported by the Android audio host");
        }
        parse_connector_target(&cfg.url, WS_PATH)
            .map_err(|e| anyhow::anyhow!("invalid url: {e}"))?;
        if cfg.call_cid.trim().is_empty() {
            anyhow::bail!("call_cid is required");
        }
        let connector = default_connector(&cfg.ca_pem)?;
        Self::new_with_connector(cfg, connector)
    }

    pub(crate) fn new_with_connector(
        cfg: HostConfig,
        connector: Arc<dyn Connector>,
    ) -> anyhow::Result<Self> {
        if cfg.e2ee {
            anyhow::bail!("e2ee is not supported by the Android audio host");
        }
        parse_connector_target(&cfg.url, WS_PATH)
            .map_err(|e| anyhow::anyhow!("invalid url: {e}"))?;
        if cfg.call_cid.trim().is_empty() {
            anyhow::bail!("call_cid is required");
        }
        let bitrate = if cfg.bitrate > 0 {
            cfg.bitrate
        } else {
            DEFAULT_BITRATE
        };
        let codec = OpusCodec::new(bitrate)?;
        let local_ssrc: u32 = random_u32().max(1);
        let local_rtx_ssrc: u32 = if cfg.rtx {
            alloc_distinct_rtx_ssrc(local_ssrc)
        } else {
            0
        };
        let events = EventQueue::new();
        let tokens = TokenBroker::new(cfg.initial_token, Arc::clone(&events));
        let media_blocked = Arc::new(AtomicBool::new(false));
        let transport_is_quic = Arc::new(AtomicBool::new(false));
        let capture_muted = Arc::new(AtomicBool::new(false));
        let muted_participants = Arc::new(Mutex::new(HashSet::new()));
        let has_muted_participants = Arc::new(AtomicBool::new(false));
        let inbound_dirty = Arc::new(AtomicBool::new(false));
        let inbound_auth_gen = Arc::new(AtomicU64::new(0));
        let has_snapshot = Arc::new(AtomicBool::new(false));
        let self_participant_id = Arc::new(AtomicU32::new(0));
        let self_session_id = Arc::new(Mutex::new(String::new()));
        let participant_identities = Arc::new(Mutex::new(ParticipantIdentityCache::default()));
        let closed_once = Arc::new(AtomicBool::new(false));
        let done = DoneSignal::new();

        let (ctl_tx, ctl_rx) = mpsc::channel(256);
        let shutdown = Arc::new(Notify::new());
        let listener = Arc::new(HostListener {
            events: Arc::clone(&events),
            shutdown: shutdown.clone(),
            media_blocked: Arc::clone(&media_blocked),
            transport_is_quic: Arc::clone(&transport_is_quic),
            inbound_dirty: Arc::clone(&inbound_dirty),
            inbound_auth_gen: Arc::clone(&inbound_auth_gen),
            has_snapshot: Arc::clone(&has_snapshot),
            last_epoch: AtomicU32::new(0),
            last_generation: AtomicU32::new(0),
            last_session: Mutex::new(String::new()),
            self_participant_id: Arc::clone(&self_participant_id),
            self_session_id: Arc::clone(&self_session_id),
            participant_identities: Arc::clone(&participant_identities),
            closed_once: Arc::clone(&closed_once),
        });
        let codecs = if cfg.publish_audio {
            vec![CodecId::Opus]
        } else {
            Vec::new()
        };
        let mut sig_cfg = SigClientConfig::new(cfg.url, cfg.call_cid.clone(), connector);
        sig_cfg.unified_session_id = cfg.unified_session_id.clone();
        sig_cfg.codecs = codecs.clone();
        sig_cfg.include_metadata = cfg.include_metadata;
        sig_cfg.e2ee = false;
        sig_cfg.tokens = Some(Arc::new(TokenProviderBroker(Arc::clone(&tokens))));
        sig_cfg.listener = Some(listener);
        sig_cfg.token_timeout = DEFAULT_TOKEN_TIMEOUT;
        sig_cfg.max_retries = cfg.max_retries;
        if cfg.allow_cross_host_migrate {
            let entry_url = sig_cfg.url.clone();
            sig_cfg.migrate_policy = Some(Arc::new(move |target| {
                is_valid_migrate_url(&entry_url, target)
            }));
        }

        let client = SigClient::new(sig_cfg);
        let rtp_q = InboundRtpQueue::new(Arc::clone(&inbound_dirty));
        let rtcp_q = InboundRtcpQueue::new();
        client.set_media_sink(Some(Arc::new(HostMediaSink {
            queue: Arc::clone(&rtp_q),
            rtcp_queue: Arc::clone(&rtcp_q),
        })));

        let (cap_tx, cap_rx) = rtrb::RingBuffer::new(RING);
        let (ren_tx, ren_rx) = rtrb::RingBuffer::new(RING);
        let capture_notify = Arc::new(Notify::new());
        let render_notify = Arc::new(Notify::new());
        let capture_dropped_samples = Arc::new(AtomicU64::new(0));
        let mut audio = AudioPipeline::new(
            codec,
            local_ssrc,
            cfg.publish_audio,
            Arc::clone(&media_blocked),
            Arc::clone(&capture_dropped_samples),
        );
        audio.configure_red_rtx(local_rtx_ssrc, cfg.red, cfg.rtx, transport_is_quic);
        audio.set_dtx(cfg.dtx);
        audio.set_playout_delay(cfg.playout_delay);
        audio.set_base_bitrate(bitrate as u32);
        audio.set_inbound_auth_gen(inbound_auth_gen);
        audio.set_muted_participants_store(
            Arc::clone(&muted_participants),
            Arc::clone(&has_muted_participants),
        );
        #[cfg(test)]
        let active_pub_ssrc = Arc::clone(&audio.active_pub_ssrc);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;

        let ev_q = Arc::clone(&events);
        let ev_q_loop = Arc::clone(&events);
        let tok_b = Arc::clone(&tokens);
        let done_sig = Arc::clone(&done);
        let client_for_loop = client.clone();
        let publish_audio = cfg.publish_audio;
        let pub_red = cfg.red;
        let pub_rtx = cfg.rtx;
        let pub_dtx = cfg.dtx;
        let shutdown_loop = shutdown.clone();
        let ctl_for_loop = ctl_tx.clone();
        let cap_notify_loop = Arc::clone(&capture_notify);
        let ren_notify_loop = Arc::clone(&render_notify);
        let closed_once_loop = Arc::clone(&closed_once);
        let thread = std::thread::Builder::new()
            .name("piccolo-host".into())
            .spawn(move || {
                let _guard = ShutdownGuard {
                    events: Arc::clone(&ev_q),
                    tokens: Arc::clone(&tok_b),
                    rtp_q: Arc::clone(&rtp_q),
                    rtcp_q: Arc::clone(&rtcp_q),
                    done: Arc::clone(&done_sig),
                    thread_panic_closed: Arc::clone(&closed_once_loop),
                };
                let res = run_host_runtime(rt, RT_SHUTDOWN_TIMEOUT, |rt| {
                    rt.block_on(host_loop(
                        client_for_loop,
                        audio,
                        local_ssrc,
                        local_rtx_ssrc,
                        publish_audio,
                        pub_red,
                        pub_rtx,
                        pub_dtx,
                        shutdown_loop,
                        ctl_for_loop,
                        ctl_rx,
                        rtp_q,
                        rtcp_q,
                        inbound_dirty,
                        cap_rx,
                        cap_notify_loop,
                        ren_tx,
                        ren_notify_loop,
                        ev_q_loop,
                    ));
                });
                if res.is_err() && !closed_once_loop.swap(true, Ordering::AcqRel) {
                    ev_q.push_reliable(
                        EventPriority::Critical,
                        JsonWriter::object_string(|o| {
                            o.field_str("type", "error");
                            o.field_str("code", "internal_error");
                            o.field_str("message", "host worker panicked");
                        }),
                    );
                    ev_q.push_reliable(
                        EventPriority::Critical,
                        JsonWriter::object_string(|o| {
                            o.field_str("type", "closed");
                            o.field_str("code", "internal_error");
                        }),
                    );
                }
            })?;

        Ok(Self {
            client,
            ctl: ctl_tx,
            shutdown,
            requests: Arc::new(tokio::sync::Semaphore::new(64)),
            events,
            tokens,
            media_blocked,
            capture_muted,
            mute_lock: Mutex::new(()),
            muted_participants,
            has_muted_participants,
            has_snapshot,
            self_participant_id,
            self_session_id,
            participant_identities,
            capture: Endpoint::new(cap_tx),
            capture_notify,
            capture_dropped_samples,
            render: Endpoint::new(ren_rx),
            render_notify,
            thread: Mutex::new(Some(thread)),
            done,
            left: AtomicBool::new(false),
            overflow_once: AtomicBool::new(false),
            closed_once,
            call_cid: cfg.call_cid,
            unified_session_id: cfg.unified_session_id,
            codecs,
            local_ssrc,
            local_rtx_ssrc,
            #[cfg(test)]
            active_pub_ssrc,
        })
    }

    /// Returns `true` when the active signaling link supports media flows (`RTP`, `RTCP`, `QST1`)
    /// over QUIC datagrams or TLS/TCP/WSS tunneling, and media has not been blocked by an
    /// unsupported E2EE requirement.
    pub fn media_capable(&self) -> bool {
        !self.media_blocked.load(Ordering::Acquire) && self.client.media_capable()
    }

    // A lost mute or join would leave the caller and host in different states.
    fn enqueue(&self, command: Ctl) {
        enqueue_ctl(
            &self.ctl,
            &self.overflow_once,
            &self.closed_once,
            &self.events,
            &self.shutdown,
            command,
        );
    }

    /// Warm the transport connection while idle so [`Self::join`] skips handshake RTT.
    /// Non-blocking; failures are ignored because `join()` dials fresh automatically.
    pub fn preconnect(&self) {
        self.enqueue(Ctl::Preconnect);
    }

    /// Start connecting (`Attach(Join)`). Non-blocking; observe progress via [`Self::poll_event`].
    pub fn join(&self) {
        self.enqueue(Ctl::Join);
    }

    /// Supply a fresh join JWT in response to a `token_required` event carrying `request_id`.
    /// Passing `request_id == 0` pre-seeds the token before `join()`. Stale or unknown IDs are ignored.
    pub fn supply_token(&self, request_id: u64, jwt: String) {
        self.tokens.supply(request_id, jwt);
    }

    /// Declaratively replace desired uplink tracks from a strict JSON array of track descriptors.
    /// Validation errors never disturb previously committed or default audio publication.
    pub fn publish_json(&self, tracks_json: &str) -> anyhow::Result<()> {
        self.publish_json_timeout(tracks_json, CTL_TIMEOUT)
    }

    pub(crate) fn publish_json_timeout(
        &self,
        tracks_json: &str,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let tracks = parse_tracks_json(tracks_json)
            .map_err(|e| HostError::InvalidArgument(format!("{e:#}")))?;
        validate_publish_tracks(
            &tracks,
            &self.call_cid,
            &self.unified_session_id,
            &self.codecs,
        )
        .map_err(|e| HostError::InvalidArgument(e.to_string()))?;
        Ok(self.request("publish", timeout, |req| Ctl::Publish { tracks, req })?)
    }

    /// Declaratively replace desired subscriptions from a strict JSON array of descriptors.
    /// Numeric-only subscriptions (without `session_id`) are rejected before the first snapshot.
    pub fn subscribe_json(&self, subs_json: &str) -> anyhow::Result<()> {
        self.subscribe_json_timeout(subs_json, CTL_TIMEOUT)
    }

    pub(crate) fn subscribe_json_timeout(
        &self,
        subs_json: &str,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let subs = parse_subscriptions_json(subs_json)
            .map_err(|e| HostError::InvalidArgument(format!("{e:#}")))?;
        validate_subscriptions(&subs).map_err(|e| HostError::InvalidArgument(e.to_string()))?;
        if !self.has_snapshot.load(Ordering::Acquire)
            && subs.iter().any(|s| s.session_id.is_empty())
        {
            return Err(HostError::InvalidArgument(
                "numeric-only subscription requires an active call snapshot; specify session_id before join"
                    .into(),
            )
            .into());
        }
        Ok(self.request("subscribe", timeout, |req| Ctl::Subscribe { subs, req })?)
    }

    /// Hand a control request to the host thread and wait up to `timeout` for its answer.
    fn request(
        &self,
        what: &str,
        timeout: Duration,
        ctl: impl FnOnce(CtlRequest) -> Ctl,
    ) -> Result<(), HostError> {
        let permit = self
            .requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| HostError::State("too many pending requests".into()))?;
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel = Arc::new(Notify::new());
        let (reply, rx) = std_mpsc::sync_channel(1);
        let closed = || HostError::State("host closed".into());
        self.ctl
            .try_send(ctl(CtlRequest {
                _permit: permit,
                reply,
                cancelled: Arc::clone(&cancelled),
                cancel: Arc::clone(&cancel),
                deadline: Instant::now() + timeout,
            }))
            .map_err(|err| match err {
                mpsc::error::TrySendError::Closed(_) => closed(),
                mpsc::error::TrySendError::Full(_) => HostError::State("control queue full".into()),
            })?;
        match rx.recv_timeout(timeout) {
            Ok(res) => res,
            Err(std_mpsc::RecvTimeoutError::Timeout) => {
                cancelled.store(true, Ordering::Release);
                cancel.notify_one();
                Err(HostError::State(format!("{what} timed out")))
            }
            Err(std_mpsc::RecvTimeoutError::Disconnected) => Err(closed()),
        }
    }

    /// Send a reliable `CustomEvent` on the ordered signaling stream.
    pub fn send_event(&self, name: &str, data: &[u8]) -> Result<(), HostError> {
        if !validate_custom_event(name, data, true) {
            return Err(HostError::InvalidArgument("invalid custom event".into()));
        }
        self.request("send_event", CTL_TIMEOUT, |req| Ctl::SendEvent {
            name: name.to_owned(),
            data: data.to_vec(),
            req,
        })
    }

    /// Send an unreliable `CustomEvent` on `FLOW_EPHEMERAL`. Returns `Ok(false)` if dropped.
    pub fn send_unreliable_event(&self, name: &str, data: &[u8]) -> Result<bool, HostError> {
        if !validate_custom_event(name, data, false) {
            return Err(HostError::InvalidArgument("invalid custom event".into()));
        }
        self.client
            .send_unreliable_event(name, data)
            .map_err(HostError::from)
    }

    /// Migrate, or redial whatever is in flight, because the network may have changed.
    pub fn network_changed(&self) {
        self.client.network_changed();
    }

    /// Forward the OS's current default network; the core decides what is a change.
    pub fn network_path(&self, online: bool, network: &str, addresses: Option<&str>) {
        self.client.network_path(online, network, addresses);
    }

    /// Mute or unmute uplink audio encoding (advances RTP timeline without sending silence).
    pub fn set_muted(&self, muted: bool) {
        let _guard = self.mute_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.capture_muted.store(muted, Ordering::Release);
        self.enqueue(Ctl::Mute(muted));
    }

    /// Enable or disable the built-in pure-Rust SIMD AEC3 fallback with a stream delay hint in ms.
    pub fn set_software_aec(&self, enabled: bool, delay_ms: i32) {
        self.enqueue(Ctl::SetSoftwareAec { enabled, delay_ms });
    }

    /// Set audio level reporting interval in ms (`0` disables; non-zero clamped to `20..=2000`).
    pub fn set_audio_level_interval_ms(&self, interval_ms: u32) {
        self.enqueue(Ctl::SetAudioLevelInterval(interval_ms));
    }

    /// Locally mute or unmute a remote participant by `session_id`.
    /// Drops inbound RTP packets and evicts decoder state independently of `Subscribe`
    /// and survives cross-SFU migration.
    pub fn set_participant_muted(&self, session_id: &str, muted: bool) {
        if session_id.is_empty() {
            return;
        }
        let updated = update_muted_set(
            &self.muted_participants,
            &self.has_muted_participants,
            session_id,
            muted,
        );
        if muted && updated {
            self.enqueue(Ctl::EvictMuted(session_id.to_owned()));
        }
    }

    /// Push 48 kHz mono float capture PCM. Returns samples taken (drops excess when full).
    pub fn push_capture(&self, pcm: &[f32]) -> usize {
        let (written, ready) = self
            .capture
            .try_with(|p| {
                let muted = self.capture_muted.load(Ordering::Acquire);
                let n = pcm.len().min(p.slots());
                let written = if let Ok(mut c) = p.write_chunk(n) {
                    let (a, b) = c.as_mut_slices();
                    if muted {
                        a.fill(0.0);
                        b.fill(0.0);
                    } else {
                        a.copy_from_slice(&pcm[..a.len()]);
                        b.copy_from_slice(&pcm[a.len()..n]);
                    }
                    c.commit_all();
                    n
                } else {
                    0
                };
                let ready = written > 0 && RING - p.slots() >= FRAME_SAMPLES;
                (written, ready)
            })
            .unwrap_or_default();
        if ready {
            self.capture_notify.notify_one();
        }
        let dropped = pcm.len().saturating_sub(written) as u64;
        if dropped > 0 {
            self.note_capture_dropped_samples(dropped);
        }
        written
    }

    /// Local uplink RTP SSRC.
    pub fn local_ssrc(&self) -> u32 {
        self.local_ssrc
    }

    /// Local uplink RFC 4588 RTX SSRC (0 if RTX disabled).
    pub fn local_rtx_ssrc(&self) -> u32 {
        self.local_rtx_ssrc
    }

    /// Total capture samples dropped before entering the encode pipeline.
    pub fn capture_dropped_samples(&self) -> u64 {
        self.capture_dropped_samples.load(Ordering::Relaxed)
    }

    /// Record capture samples rejected before entering the ring (e.g. unsubmitted JNI tail).
    pub fn note_capture_dropped_samples(&self, samples: u64) {
        if samples > 0 {
            self.capture_dropped_samples
                .fetch_add(samples, Ordering::Relaxed);
        }
    }

    /// Pull 48 kHz mono float playout PCM. Fills `out` (zeroing any unfilled tail).
    pub fn pull_render(&self, out: &mut [f32]) -> usize {
        pull_render_from_ring(&self.render, &self.render_notify, out)
    }

    /// Send one raw RTP packet on Flow 0 (QUIC datagram or TCP/WSS tunnel).
    pub fn send_rtp(&self, pkt: &[u8]) -> bool {
        if self.media_blocked.load(Ordering::Acquire) {
            return false;
        }
        self.client.send_rtp(pkt)
    }

    /// Send one raw RTCP packet on Flow 1 (QUIC datagram or TCP/WSS tunnel).
    pub fn send_rtcp(&self, pkt: &[u8]) -> bool {
        if self.media_blocked.load(Ordering::Acquire) {
            return false;
        }
        self.client.send_rtcp(pkt)
    }

    /// Resolve an inbound RTP or RTX SSRC + payload type to its full media route JSON (`"null"` if unknown).
    pub fn resolve_ssrc_media_json(&self, ssrc: u32, payload_type: u8) -> String {
        match self.client.resolve_ssrc_media(ssrc, payload_type) {
            Some(r) => JsonWriter::object_string(|o| {
                o.field_u32("participant_id", r.participant_id);
                o.field_u32("track_id", r.track_id);
                o.field_u32("receiver_id", r.receiver_id);
                o.field_u32("layer_index", r.layer_index);
                o.field_bool("is_rtx", r.is_rtx);
                o.field_bool("is_red", r.is_red);
                o.field_str("track_type", track_type_str(r.track_type));
                o.field_str("codec", codec_id_str(r.codec));
                o.field_u8("payload_type", r.payload_type);
            }),
            None => "null".into(),
        }
    }

    /// Current materialized call state snapshot as JSON (non-blocking).
    pub fn snapshot_json(&self) -> String {
        snapshot_to_json(&self.client.snapshot(), self.media_capable())
    }

    /// Next JSON event from the host, waiting up to `timeout`.
    /// Returns `None` on timeout or once closed and all queued reliable events have been drained.
    pub fn poll_event(&self, timeout: Duration) -> Option<String> {
        self.events
            .poll_with_levels(timeout, |levels, pub_track_id| {
                format_audio_levels_json(
                    levels,
                    pub_track_id,
                    &self.client,
                    &self.self_participant_id,
                    &self.self_session_id,
                    &self.participant_identities,
                )
            })
    }

    /// Gracefully send final `QST1` stats + `Close(LEAVE)`, drain, and wait for the host thread
    /// to terminate. Synchronous and idempotent across concurrent callers.
    pub fn leave(&self) {
        if !self.left.swap(true, Ordering::AcqRel) {
            self.tokens.close();
            self.shutdown.notify_one();
        }
        self.done.wait();
        let t = self.thread.lock().ok().and_then(|mut t| t.take());
        if let Some(t) = t {
            let _ = t.join();
        }
    }

    /// Alias for [`Self::leave`] to satisfy explicit close semantics.
    pub fn close(&self) {
        self.leave();
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.close();
    }
}

// -----------------------------------------------------------------------------
// Host runtime loop
// -----------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn drain_network(
    audio: &mut AudioPipeline,
    client: &SigClient,
    rtp_q: &InboundRtpQueue,
    rtcp_q: &InboundRtcpQueue,
    inbound_dirty: &AtomicBool,
    t0: Instant,
    t: u64,
) {
    let q_gen = rtp_q.active_generation();
    let q_min = rtp_q.min_generation();
    if q_gen > audio.generation {
        if q_min > 0 && q_min < q_gen && client.is_draining() {
            audio.on_hitless_handover(q_min, q_gen);
        } else {
            audio.on_generation_changed(q_gen);
            rtp_q.tighten_min_generation(q_gen);
        }
    } else if audio.draining_gen != 0 && !client.is_draining() {
        audio.draining_gen = 0;
        rtp_q.tighten_min_generation(audio.generation);
    }
    if inbound_dirty.swap(false, Ordering::AcqRel) {
        audio.reconcile_inbound(client, t);
    }
    while let Some(pkt) = rtp_q.pop() {
        audio.ingest_rtp(pkt, client, t0, t);
    }
    while let Some((gen, rtcp_pkt)) = rtcp_q.pop() {
        audio.ingest_rtcp(gen, &rtcp_pkt, client, t);
    }
}

fn drain_capture(
    audio: &mut AudioPipeline,
    client: &SigClient,
    capture: &mut rtrb::Consumer<f32>,
    frame: &mut [f32],
    t: u64,
) {
    // Drop stale capture backlog beyond MAX_CAPTURE_BACKLOG_SAMPLES.
    let mut dropped_backlog_frames = 0u64;
    while capture.slots() > MAX_CAPTURE_BACKLOG_SAMPLES {
        if let Ok(c) = capture.read_chunk(FRAME_SAMPLES) {
            c.commit_all();
            audio.capture_drops = audio.capture_drops.saturating_add(1);
            dropped_backlog_frames = dropped_backlog_frames.saturating_add(1);
        } else {
            break;
        }
    }
    if dropped_backlog_frames > 0 {
        audio.skip_frames(dropped_backlog_frames);
    }
    // Bound capture processing per wake to avoid burst sends and loop starvation.
    let mut sent_this_tick = 0usize;
    while sent_this_tick < MAX_CAPTURE_FRAMES_PER_TICK && capture.slots() >= FRAME_SAMPLES {
        if let Ok(c) = capture.read_chunk(FRAME_SAMPLES) {
            let (a, b) = c.as_slices();
            frame[..a.len()].copy_from_slice(a);
            frame[a.len()..].copy_from_slice(b);
            c.commit_all();
        }
        let frame_ms = t.saturating_sub((capture.slots() / FRAME_SAMPLES) as u64 * FRAME_MS);
        audio.capture_frame(frame, client, frame_ms);
        sent_this_tick += 1;
    }
}

fn pull_render_from_ring(
    render: &Endpoint<rtrb::Consumer<f32>>,
    render_notify: &Notify,
    out: &mut [f32],
) -> usize {
    let (n, low) = render
        .try_with(|c| {
            let n = out.len().min(c.slots());
            if let Ok(r) = c.read_chunk(n) {
                let (a, b) = r.as_slices();
                out[..a.len()].copy_from_slice(a);
                out[a.len()..n].copy_from_slice(b);
                r.commit_all();
            }
            (n, c.slots() <= RENDER_AHEAD)
        })
        .unwrap_or_default();
    if low {
        render_notify.notify_one();
    }
    out[n..].fill(0.0);
    n
}

fn refill_render(audio: &mut AudioPipeline, render: &mut rtrb::Producer<f32>, t: u64) {
    // Refill whenever buffered render drops to or below RENDER_AHEAD (10 ms).
    while RING - render.slots() <= RENDER_AHEAD && render.slots() >= FRAME_SAMPLES {
        let out = audio.render_frame(t);
        if let Ok(mut c) = render.write_chunk(FRAME_SAMPLES) {
            let (a, b) = c.as_mut_slices();
            let k = a.len();
            a.copy_from_slice(&out[..k]);
            b.copy_from_slice(&out[k..]);
            c.commit_all();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn host_loop(
    client: SigClient,
    mut audio: AudioPipeline,
    local_ssrc: u32,
    local_rtx_ssrc: u32,
    publish_audio: bool,
    pub_red: bool,
    pub_rtx: bool,
    pub_dtx: bool,
    shutdown: Arc<Notify>,
    ctl_tx: mpsc::Sender<Ctl>,
    mut ctl: mpsc::Receiver<Ctl>,
    rtp_q: Arc<InboundRtpQueue>,
    rtcp_q: Arc<InboundRtcpQueue>,
    inbound_dirty: Arc<AtomicBool>,
    mut capture: rtrb::Consumer<f32>,
    capture_notify: Arc<Notify>,
    mut render: rtrb::Producer<f32>,
    render_notify: Arc<Notify>,
    events: Arc<EventQueue>,
) {
    let t0 = Instant::now();
    let now_ms = || t0.elapsed().as_millis() as u64;
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut frame = vec![0f32; FRAME_SAMPLES];
    let mut levels_scratch = Vec::with_capacity(media_base::engine::MAX_AUDIO_LEVEL_ENTRIES);
    let mut joined = false;
    let mut explicit_publish = false;
    let mut published_tracks: Option<Vec<Track>> = None;
    let mut next_pub_seq = 1u64;
    let mut latest_explicit_pub_seq = 0u64;
    let mut last_mute_seq = 0u64;
    let mut mute_pub_sent_seq = 0u64;
    let latest_pub_seq = Arc::new(AtomicU64::new(0));
    let (mute_pub_tx, mut mute_pub_rx) =
        tokio::sync::watch::channel::<Option<(u64, Vec<Track>)>>(None);
    let mute_pub_client = client.clone();
    let mute_pub_seq = Arc::clone(&latest_pub_seq);
    let mute_pub_task = tokio::spawn(async move {
        while mute_pub_rx.changed().await.is_ok() {
            let pending = mute_pub_rx.borrow_and_update().clone();
            if let Some((seq, tracks)) = pending {
                if mute_pub_seq.load(Ordering::Acquire) == seq {
                    let _ = mute_pub_client.publish(tracks).await;
                }
            }
        }
    });
    let mut preconnect_task: Option<tokio::task::JoinHandle<()>> = None;
    let mut join_task: Option<tokio::task::JoinHandle<Result<(), SignalError>>> = None;

    loop {
        if rtp_q.is_closed() {
            break;
        }
        let rtp_notified = rtp_q.notify.notified();
        let capture_notified = capture_notify.notified();
        let render_notified = render_notify.notified();
        tokio::select! {
            biased;
            _ = shutdown.notified() => break,
            c = ctl.recv() => match c {
                Some(Ctl::Preconnect) => {
                    if !joined && preconnect_task.as_ref().is_none_or(|t| t.is_finished()) {
                        let c2 = client.clone();
                        preconnect_task = Some(tokio::spawn(async move {
                            let _ = c2.preconnect().await;
                        }));
                    }
                }
                Some(Ctl::Join) => {
                    if !joined {
                        joined = true;
                        if publish_audio && !explicit_publish {
                            let default_tracks = vec![default_audio_track(
                                local_ssrc,
                                local_rtx_ssrc,
                                pub_red,
                                pub_rtx,
                                pub_dtx,
                                audio.muted,
                            )];
                            if client.publish(default_tracks.clone()).await.is_ok() {
                                audio.apply_publication(&default_tracks);
                                published_tracks = Some(default_tracks);
                            }
                        }
                        let c2 = client.clone();
                        join_task = Some(tokio::spawn(async move {
                            c2.join().await
                        }));
                    }
                }
                Some(Ctl::Publish {
                    tracks,
                    req,
                }) => {
                    if req.expired() {
                        continue;
                    }
                    let seq = next_pub_seq;
                    next_pub_seq = next_pub_seq.saturating_add(1);
                    if !joined {
                        let res = client.publish(tracks.clone()).await;
                        match res {
                            Ok(()) => {
                                latest_explicit_pub_seq = seq;
                                latest_pub_seq.store(seq, Ordering::Release);
                                explicit_publish = true;
                                published_tracks = Some(tracks.clone());
                                audio.apply_publication(&tracks);
                                req.finish(Ok(()));
                            }
                            Err(SignalError::Invalid(m)) => {
                                req.finish(Err(HostError::InvalidArgument(m.into())));
                            }
                            Err(e) => {
                                if !matches!(e, SignalError::ClientClosed) {
                                    // SigClient::publish commits desired tracks before writing.
                                    latest_explicit_pub_seq = seq;
                                    latest_pub_seq.store(seq, Ordering::Release);
                                    explicit_publish = true;
                                    published_tracks = Some(tracks.clone());
                                    audio.apply_publication(&tracks);
                                }
                                req.finish(Err(HostError::State(e.to_string())));
                            }
                        }
                    } else {
                        let c2 = client.clone();
                        let ctl2 = ctl_tx.clone();
                        let shutdown2 = Arc::clone(&shutdown);
                        let latest_pub_seq2 = Arc::clone(&latest_pub_seq);
                        tokio::spawn(async move {
                            if req.expired() {
                                return;
                            }
                            let mut pub_started = false;
                            let outcome = req.run(async {
                                pub_started = true;
                                latest_pub_seq2.fetch_max(seq, Ordering::AcqRel);
                                c2.publish(tracks.clone()).await
                            }).await;
                            // SigClient::publish commits desired tracks synchronously before its
                            // first `.await`, so keep encoder/SSRC aligned for reconnect even when
                            // the write failed or timed out, unless the client closed.
                            let committed = match &outcome {
                                Some(Ok(())) => true,
                                Some(Err(e)) => !matches!(e, SignalError::ClientClosed),
                                None => {
                                    pub_started
                                        && c2.state() != ClientState::Closed
                                }
                            };
                            if committed {
                                tokio::select! {
                                    _ = ctl2.send(Ctl::PublishCommitted { seq, tracks }) => {}
                                    _ = shutdown2.notified() => {
                                        shutdown2.notify_one();
                                    }
                                }
                            }
                            req.finish_run("publish", outcome);
                        });
                    }
                }
                Some(Ctl::PublishCommitted { seq, mut tracks }) => {
                    if seq >= latest_explicit_pub_seq {
                        latest_explicit_pub_seq = seq;
                        explicit_publish = true;
                        let mute_in_flight = last_mute_seq > seq;
                        let mut needs_republish = false;
                        if mute_in_flight {
                            for t in tracks.iter_mut() {
                                if t.track_type == TrackType::Audio && t.muted != audio.muted {
                                    t.muted = audio.muted;
                                    needs_republish = true;
                                }
                            }
                        }
                        published_tracks = Some(tracks.clone());
                        audio.apply_publication(&tracks);
                        if needs_republish || mute_pub_sent_seq > seq {
                            let repub_seq = next_pub_seq;
                            next_pub_seq = next_pub_seq.saturating_add(1);
                            latest_pub_seq.store(repub_seq, Ordering::Release);
                            mute_pub_sent_seq = repub_seq;
                            let _ = mute_pub_tx.send(Some((repub_seq, tracks)));
                        }
                    }
                }
                Some(Ctl::Subscribe { subs, req }) => {
                    if req.expired() {
                        continue;
                    }
                    if !joined {
                        req.finish(client.subscribe(subs).await.map_err(HostError::from));
                    } else {
                        let c2 = client.clone();
                        tokio::spawn(async move {
                            if !req.expired() {
                                req.finish_run("subscribe", req.run(c2.subscribe(subs)).await);
                            }
                        });
                    }
                }
                Some(Ctl::SendEvent { name, data, req }) => {
                    if req.expired() {
                        continue;
                    }
                    let c2 = client.clone();
                    tokio::spawn(async move {
                        if !req.expired() {
                            req.finish_run("send_event", req.run(c2.send_event(&name, &data)).await);
                        }
                    });
                }
                Some(Ctl::Mute(m)) => {
                    let prev_muted = audio.muted;
                    audio.set_muted(m);
                    if prev_muted != m {
                        let mseq = next_pub_seq;
                        next_pub_seq = next_pub_seq.saturating_add(1);
                        last_mute_seq = mseq;
                    }
                    if let Some(ref mut tracks) = published_tracks {
                        let mut changed = false;
                        for t in tracks.iter_mut() {
                            if t.track_type == TrackType::Audio && t.muted != m {
                                t.muted = m;
                                changed = true;
                            }
                        }
                        if changed {
                            audio.track_muted = m;
                            let seq = next_pub_seq;
                            next_pub_seq = next_pub_seq.saturating_add(1);
                            latest_pub_seq.store(seq, Ordering::Release);
                            let updated = tracks.clone();
                            if !joined {
                                let _ = client.publish(updated).await;
                            } else {
                                mute_pub_sent_seq = seq;
                                let _ = mute_pub_tx.send(Some((seq, updated)));
                            }
                        }
                    }
                }
                Some(Ctl::EvictMuted(session_id)) => {
                    audio.evict_muted_session(&session_id);
                }
                Some(Ctl::SetSoftwareAec { enabled, delay_ms }) => {
                    audio.set_software_aec(enabled, delay_ms);
                }
                Some(Ctl::SetAudioLevelInterval(interval_ms)) => {
                    audio.engine.set_audio_level_interval_ms(interval_ms);
                }
                None => break,
            },
            res = async {
                match join_task.as_mut() {
                    Some(h) => h.await,
                    None => std::future::pending().await,
                }
            }, if join_task.is_some() => {
                join_task = None;
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) | Err(_) => {
                        if client.state() == ClientState::Closed {
                            break;
                        }
                    }
                }
            }
            _ = render_notified, if joined => {
                if client.state() == ClientState::Closed {
                    break;
                }
                let t = now_ms();
                drain_network(&mut audio, &client, &rtp_q, &rtcp_q, &inbound_dirty, t0, t);
                refill_render(&mut audio, &mut render, t);
            }
            _ = tick.tick(), if joined => {
                if client.state() == ClientState::Closed {
                    break;
                }
                let t = now_ms();
                drain_network(&mut audio, &client, &rtp_q, &rtcp_q, &inbound_dirty, t0, t);
                if ctl.is_empty() {
                    drain_capture(&mut audio, &client, &mut capture, &mut frame, t);
                } else {
                    capture_notify.notify_one();
                }
                refill_render(&mut audio, &mut render, t);
                audio.maybe_send_stats(t, &client);
                audio.maybe_emit_audio_levels(t, &events, &mut levels_scratch);
            }
            _ = rtp_notified => {
                let t = now_ms();
                drain_network(&mut audio, &client, &rtp_q, &rtcp_q, &inbound_dirty, t0, t);
            }
            _ = capture_notified, if joined => {
                if client.state() == ClientState::Closed {
                    break;
                }
                let t = now_ms();
                if ctl.is_empty() {
                    drain_capture(&mut audio, &client, &mut capture, &mut frame, t);
                } else {
                    capture_notify.notify_one();
                }
            }
        }
    }

    drop(mute_pub_tx);
    mute_pub_task.abort();
    if let Some(t) = preconnect_task.take() {
        t.abort();
    }
    if let Some(t) = join_task.take() {
        t.abort();
    }
    let final_stats = if audio.media_blocked.load(Ordering::Acquire) {
        None
    } else {
        audio.final_stats()
    };
    let borrowed = final_stats
        .as_ref()
        .map(|(seq, tracks, health)| (*seq, tracks.as_slice(), *health));
    let _ = client.leave(borrowed).await;
    audio.close_decoders();
}
