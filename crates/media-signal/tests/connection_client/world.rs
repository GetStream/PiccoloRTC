use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use media_signal::*;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::sim::URL;

/// What the network and SFU do with one dial.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Outcome {
    Accept,
    /// Accept, but only after this many milliseconds.
    AcceptAfter(u64),
    /// Accept, then drop the session right away.
    AcceptThenDrop,
    Refuse,
    /// Never connects.
    Hang,
    /// Connects but never answers `Attach`.
    Silent,
    /// Answers `Attach` with `Close(code)`.
    Reject(CloseCode),
}

/// `"<ms> <target> <join|resume|->"`, with the port as the target.
pub fn describe(at: u64, url: &str, mode: &str) -> String {
    format!("{at} {} {mode}", url.rsplit(':').next().unwrap())
}

#[derive(Default)]
struct Shared {
    script: VecDeque<Outcome>,
    dials: Vec<(Instant, String, &'static str)>,
    links: Vec<mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>>,
    states: Vec<ClientState>,
    closed: Vec<CloseCode>,
}

/// Fake SFU, connector, token provider and listener for one client.
pub struct World {
    shared: Mutex<Shared>,
    pub tokens: AtomicUsize,
    pub token_hangs: AtomicBool,
    /// How many `Publish` writes fail from now on.
    pub publish_failures: AtomicUsize,
}

impl World {
    /// Dials follow `script`, then succeed.
    pub fn new(script: &[Outcome]) -> Arc<Self> {
        Arc::new(Self {
            shared: Mutex::new(Shared {
                script: script.iter().copied().collect(),
                ..Default::default()
            }),
            tokens: AtomicUsize::new(0),
            token_hangs: AtomicBool::new(false),
            publish_failures: AtomicUsize::new(0),
        })
    }

    pub fn client(self: &Arc<Self>, edit: impl FnOnce(&mut ClientConfig)) -> Client {
        let mut cfg = ClientConfig::new(URL, "default:call-1", Arc::new(Net(Arc::clone(self))));
        cfg.tokens = Some(Arc::new(Net(Arc::clone(self))));
        cfg.listener = Some(Arc::new(Net(Arc::clone(self))));
        cfg.jitter_seed = Some(0);
        edit(&mut cfg);
        Client::new(cfg)
    }

    /// A client attached for a minute, whose later dials follow `script`.
    pub async fn attached(
        script: &[Outcome],
        edit: impl FnOnce(&mut ClientConfig),
    ) -> (Arc<Self>, Client) {
        let w = Self::new(&[]);
        let c = w.client(edit);
        c.join().await.unwrap();
        sleep(60_000).await;
        {
            let mut s = w.shared.lock().unwrap();
            s.script = script.iter().copied().collect();
            s.dials.clear();
            s.states.clear();
        }
        w.tokens.store(0, Ordering::SeqCst);
        (w, c)
    }

    pub fn send(&self, ev: &SfuEvent) {
        let mut body = vec![];
        ev.encode_into(&mut body);
        let s = self.shared.lock().unwrap();
        let _ = s.links.last().unwrap().send(Ok(body));
    }

    /// Add the outcome of one more dial.
    pub fn script(&self, outcome: Outcome) {
        self.shared.lock().unwrap().script.push_back(outcome);
    }

    pub fn clear_script(&self) {
        self.shared.lock().unwrap().script.clear();
    }

    pub fn drop_link(&self) {
        let s = self.shared.lock().unwrap();
        let _ = s.links.last().unwrap().send(Err(SignalError::Eof));
    }

    pub fn dials_since(&self, start: Instant) -> Vec<String> {
        let s = self.shared.lock().unwrap();
        s.dials
            .iter()
            .map(|(at, url, mode)| describe((*at - start).as_millis() as u64, url, mode))
            .collect()
    }

    pub fn closed(&self) -> Vec<CloseCode> {
        self.shared.lock().unwrap().closed.clone()
    }

    pub fn states(&self) -> Vec<ClientState> {
        self.shared.lock().unwrap().states.clone()
    }
}

pub async fn sleep(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

struct Net(Arc<World>);

impl Connector for Net {
    fn connect<'a>(
        &'a self,
        target: &'a str,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>> {
        Box::pin(async move {
            let (dial, outcome) = {
                let mut s = self.0.shared.lock().unwrap();
                s.dials.push((Instant::now(), target.to_string(), "-"));
                let outcome = s.script.pop_front().unwrap_or(Outcome::Accept);
                (s.dials.len() - 1, outcome)
            };
            match outcome {
                Outcome::Refuse => return Err(SignalError::Unavailable("refused".into())),
                Outcome::Hang => std::future::pending::<()>().await,
                _ => {}
            }
            let (tx, rx) = mpsc::unbounded_channel();
            let writer = Writer {
                world: Arc::clone(&self.0),
                dial,
                outcome,
                tx,
            };
            Ok((
                ReliableLink {
                    transport: "mock",
                    reader: Box::new(Reader(rx)),
                    writer: Box::new(writer),
                },
                None,
            ))
        })
    }
}

impl TokenProvider for Net {
    fn token(&self) -> BoxFuture<'_, Result<Vec<u8>, SignalError>> {
        Box::pin(async move {
            self.0.tokens.fetch_add(1, Ordering::SeqCst);
            if self.0.token_hangs.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            Ok(b"jwt".to_vec())
        })
    }
}

impl Listener for Net {
    fn on_connection_state_changed(&self, from: ClientState, to: ClientState) {
        assert!(valid_client_transition(from, to), "{from:?} -> {to:?}");
        let mut s = self.0.shared.lock().unwrap();
        if let Some(last) = s.states.last() {
            assert_eq!(*last, from, "transition chain broken");
        }
        s.states.push(to);
    }
    fn on_closed(&self, code: CloseCode) {
        self.0.shared.lock().unwrap().closed.push(code);
    }
}

struct Reader(mpsc::UnboundedReceiver<Result<Vec<u8>, SignalError>>);

impl ReliableReader for Reader {
    fn read_frame<'a>(
        &'a mut self,
        dst: &'a mut Vec<u8>,
    ) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            *dst = self.0.recv().await.ok_or(SignalError::Eof)??;
            Ok(())
        })
    }
}

struct Writer {
    world: Arc<World>,
    dial: usize,
    outcome: Outcome,
    tx: mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>,
}

impl ReliableWriter for Writer {
    fn write_frame<'a>(&'a mut self, frame: &'a [u8]) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            let a = match SfuRequest::decode(frame)? {
                Some(SfuRequest::Attach(a)) => a,
                Some(SfuRequest::Publish(_)) => {
                    let left = &self.world.publish_failures;
                    let failed =
                        left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
                    return failed.map_or(Ok(()), |_| Err(SignalError::Eof));
                }
                _ => return Ok(()),
            };
            let mut s = self.world.shared.lock().unwrap();
            if let Some(d) = s.dials.get_mut(self.dial) {
                d.2 = match a.mode {
                    Some(AttachMode::Join(_)) => "join",
                    _ => "resume",
                };
            }
            let reply = match self.outcome {
                Outcome::Silent => return Ok(()),
                Outcome::Reject(code) => SfuEvent::Close(Close { code }),
                _ => SfuEvent::Attached(Attached {
                    session_id: "sess".into(),
                    self_participant_id: 1,
                    epoch: 1,
                    resume_token: b"resume".to_vec(),
                    ..Default::default()
                }),
            };
            let mut body = vec![];
            reply.encode_into(&mut body);
            if let Outcome::AcceptAfter(ms) = self.outcome {
                let tx = self.tx.clone();
                tokio::spawn(async move {
                    sleep(ms).await;
                    let _ = tx.send(Ok(body));
                });
            } else {
                let _ = self.tx.send(Ok(body));
            }
            if self.outcome == Outcome::AcceptThenDrop {
                let _ = self.tx.send(Err(SignalError::Eof));
            }
            s.links.push(self.tx.clone());
            Ok(())
        })
    }

    fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}
