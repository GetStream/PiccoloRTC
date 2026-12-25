use std::collections::{BTreeMap, BTreeSet};

use media_signal::*;

pub const URL: &str = "sfu-a.example:443";
/// Same host as [`URL`], different port.
pub const URL_B: &str = "sfu-a.example:444";
pub const OTHER_HOST: &str = "sfu-z.example:443";

#[derive(Debug, Clone, PartialEq)]
pub struct Dial {
    pub at: u64,
    pub id: u32,
    pub kind: TransportKind,
    pub url: String,
}

struct Open {
    kind: TransportKind,
    connected: bool,
    attached: bool,
}

/// The host (sockets, clock, token provider) and the SFU around one engine.
pub struct Sim {
    pub e: SignalEngine,
    pub now: u64,
    pub dials: Vec<Dial>,
    pub reqs: Vec<(u32, SfuRequest)>,
    pub datagrams: Vec<u32>,
    /// `(time, req_id)` of every token request.
    pub tokens: Vec<(u64, u64)>,
    pub transitions: Vec<(ClientState, ClientState)>,
    pub attached: Vec<AttachedInfo>,
    pub closed: Vec<CloseCode>,
    pub errors: Vec<&'static str>,
    open: BTreeMap<u32, Open>,
    ever_dialed: BTreeSet<u32>,
    last_state: ClientState,
    last_gen: u32,
    /// Call epoch the SFU announces.
    pub epoch: u32,
}

pub fn cfg() -> EngineConfig {
    EngineConfig {
        url: URL.into(),
        call_cid: "default:call-1".into(),
        transport_mode: TransportMode::Quic,
        ..Default::default()
    }
}

impl Sim {
    pub fn new(cfg: EngineConfig) -> Self {
        Self {
            e: SignalEngine::new(cfg).unwrap(),
            now: 1_000,
            dials: vec![],
            reqs: vec![],
            datagrams: vec![],
            tokens: vec![],
            transitions: vec![],
            attached: vec![],
            closed: vec![],
            errors: vec![],
            open: BTreeMap::new(),
            ever_dialed: BTreeSet::new(),
            last_state: ClientState::Idle,
            last_gen: 0,
            epoch: 1,
        }
    }

    /// Joined with a token in hand; the first dial is in flight.
    pub fn joining(cfg: EngineConfig) -> Self {
        let mut s = Self::new(cfg);
        s.e.join(Some(b"jwt".to_vec()), s.now).unwrap();
        s.pump();
        s
    }

    /// Joined and attached for a minute, so the session does not count as short-lived.
    pub fn attached(cfg: EngineConfig) -> Self {
        let mut s = Self::joining(cfg);
        s.accept();
        s.advance(60_000);
        s
    }

    // ---- engine output, with invariants -------------------------------------------------

    /// Apply everything the engine asked for and check the invariants.
    pub fn pump(&mut self) {
        for c in self.e.drain_commands() {
            match c {
                EngineCommand::Dial {
                    link_id,
                    transport,
                    url,
                } => {
                    assert!(self.ever_dialed.insert(link_id), "link id {link_id} reused");
                    assert!(self.closed.is_empty(), "dialed after Closed");
                    self.open.insert(
                        link_id,
                        Open {
                            kind: transport,
                            connected: false,
                            attached: false,
                        },
                    );
                    self.dials.push(Dial {
                        at: self.now,
                        id: link_id,
                        kind: transport,
                        url,
                    });
                }
                EngineCommand::SendStream { link_id, bytes, .. } => {
                    let kind = self.sendable(link_id);
                    let body = if kind == TransportKind::Ws {
                        bytes
                    } else {
                        unframe(&bytes)
                    };
                    if body[0] < 0x08 {
                        self.datagrams.push(link_id);
                        continue;
                    }
                    let req = SfuRequest::decode(&body).unwrap().unwrap();
                    if let SfuRequest::Attach(a) = &req {
                        assert!(a.generation > self.last_gen, "generation went backwards");
                        self.last_gen = a.generation;
                    }
                    self.reqs.push((link_id, req));
                }
                EngineCommand::SendDatagram { link_id, .. } => {
                    self.sendable(link_id);
                    self.datagrams.push(link_id);
                }
                EngineCommand::SendUniStream { link_id, .. } => {
                    self.sendable(link_id);
                }
                EngineCommand::CloseLink { link_id } => {
                    assert!(self.ever_dialed.contains(&link_id), "closed unknown link");
                    self.open.remove(&link_id);
                }
                EngineCommand::RequestToken { req_id, .. } => self.tokens.push((self.now, req_id)),
                _ => {}
            }
        }
        for ev in self.e.drain_events() {
            match ev {
                EngineEvent::ConnectionState { from, to } => {
                    assert_eq!(from, self.last_state, "transition chain broken");
                    assert!(valid_client_transition(from, to), "{from:?} -> {to:?}");
                    self.last_state = to;
                    self.transitions.push((from, to));
                }
                EngineEvent::Attached(info) => {
                    assert_eq!(info.generation, self.e.generation().max(info.generation));
                    self.attached.push(info);
                }
                EngineEvent::Closed(code) => {
                    assert_eq!(self.last_state, ClientState::Closed);
                    self.closed.push(code);
                    assert_eq!(self.closed.len(), 1, "Closed emitted more than once");
                }
                EngineEvent::Error { code, .. } => self.errors.push(code),
                _ => {}
            }
        }
        self.check();
    }

    fn sendable(&self, id: u32) -> TransportKind {
        let l = self.open.get(&id).expect("sent on a link that is not open");
        assert!(l.connected, "sent on link {id} before it connected");
        l.kind
    }

    fn check(&self) {
        let state = self.e.state();
        assert_eq!(state, self.last_state, "state changed without an event");
        let (live, dialing): (Vec<_>, Vec<_>) = self.open.values().partition(|l| l.attached);
        match state {
            ClientState::Idle | ClientState::Closed => {
                assert!(self.open.is_empty(), "links leaked in {state:?}");
                assert_eq!(self.e.next_deadline_ms(), None);
            }
            // At most the draining link next to the live one.
            ClientState::Attached => {
                assert!(dialing.is_empty(), "dial leaked in Attached");
                assert!((1..=2).contains(&live.len()));
            }
            ClientState::Handover => assert!(dialing.len() <= 1 && live.len() <= 2),
            ClientState::Connecting | ClientState::Reconnecting => {
                assert!(dialing.len() <= 1, "parallel dials");
                assert!(live.len() <= 1, "live link leaked in {state:?}");
            }
        }
        if !matches!(
            state,
            ClientState::Idle | ClientState::Attached | ClientState::Closed
        ) {
            assert!(
                self.e.next_deadline_ms().is_some(),
                "stuck in {state:?} with no timer"
            );
        }
        assert_eq!(state == ClientState::Closed, self.closed.len() == 1);
    }

    // ---- clock ----------------------------------------------------------------------------

    /// Move time forward, polling exactly at the deadlines the engine asks for. Nothing may
    /// be due between them, and a poll must always make progress.
    pub fn advance(&mut self, ms: u64) {
        let end = self.now + ms;
        while let Some(dl) = self.e.next_deadline_ms().filter(|dl| *dl <= end) {
            self.now = self.now.max(dl);
            self.e.poll_timers(self.now);
            self.pump();
            assert!(
                self.e.next_deadline_ms().is_none_or(|n| n > self.now),
                "poll made no progress in {:?} at {}: next {:?}, open {:?}, last dial {:?}",
                self.e.state(),
                self.now,
                self.e.next_deadline_ms(),
                self.open_ids(),
                self.dials.last()
            );
        }
        self.now = end;
        self.e.poll_timers(end);
        assert!(
            self.e.drain_commands().is_empty(),
            "work was due that next_deadline_ms did not announce"
        );
    }

    /// The host was suspended: time passed with no polling at all.
    pub fn suspend(&mut self, ms: u64) {
        self.now += ms;
        self.poll();
    }

    pub fn poll(&mut self) {
        self.e.poll_timers(self.now);
        self.pump();
    }

    // ---- network and SFU --------------------------------------------------------------------

    pub fn dial(&self) -> &Dial {
        self.dials.last().expect("nothing dialed")
    }

    pub fn is_open(&self, id: u32) -> bool {
        self.open.contains_key(&id)
    }

    pub fn open_ids(&self) -> Vec<u32> {
        self.open.keys().copied().collect()
    }

    /// Ids of links that are dialing or waiting for `Attached`.
    pub fn dialing(&self) -> Option<u32> {
        self.open
            .iter()
            .find(|(_, l)| !l.attached)
            .map(|(id, _)| *id)
    }

    pub fn is_connected(&self, id: u32) -> bool {
        self.open.get(&id).is_some_and(|l| l.connected)
    }

    pub fn connect(&mut self, id: u32) {
        if let Some(l) = self.open.get_mut(&id) {
            l.connected = true;
        }
        self.e.on_link_connected(id, self.now);
        self.pump();
    }

    pub fn send(&mut self, id: u32, ev: &SfuEvent) {
        let mut body = vec![];
        ev.encode_into(&mut body);
        self.send_raw(id, &body);
    }

    pub fn send_raw(&mut self, id: u32, body: &[u8]) {
        if self.open.get(&id).map(|l| l.kind) == Some(TransportKind::Ws) {
            self.e.on_link_message(id, body, self.now);
        } else {
            let mut frame = vec![];
            write_varint_frame_into(body, &mut frame).unwrap();
            self.e.on_link_stream_bytes(id, &frame, self.now);
        }
        self.pump();
    }

    /// Resume token the SFU hands out on link `id`.
    pub fn resume_token(id: u32) -> Vec<u8> {
        format!("resume-{id}").into_bytes()
    }

    /// `Attached` on a connected link, in a session of its own.
    pub fn attach(&mut self, id: u32) {
        self.attach_as(id, "sess");
    }

    pub fn attach_as(&mut self, id: u32, session: &str) {
        self.attach_with(id, session, Self::resume_token(id));
    }

    pub fn attach_with(&mut self, id: u32, session: &str, resume_token: Vec<u8>) {
        if let Some(l) = self.open.get_mut(&id) {
            l.attached = l.connected;
        }
        let ev = SfuEvent::Attached(Attached {
            session_id: session.into(),
            self_participant_id: 1,
            epoch: self.epoch,
            resume_token,
            ..Default::default()
        });
        self.send(id, &ev);
    }

    /// Let the dial in flight connect and attach.
    pub fn accept(&mut self) -> u32 {
        let id = self.dialing().expect("no dial in flight");
        self.connect(id);
        self.attach(id);
        assert_eq!(self.e.state(), ClientState::Attached);
        id
    }

    /// The socket died underneath the engine.
    pub fn fail(&mut self, id: u32) {
        self.open.remove(&id);
        self.e.on_link_failed(id, CloseCode::Unavailable, self.now);
        self.pump();
    }

    pub fn fail_dial(&mut self) {
        let id = self.dialing().expect("no dial in flight");
        self.fail(id);
    }

    /// The SFU sends `Close(code)`.
    pub fn close(&mut self, id: u32, code: CloseCode) {
        self.send(id, &SfuEvent::Close(Close { code }));
    }

    pub fn migrate(&mut self, id: u32, url: &str, tok: &[u8], deadline_ms: u32) {
        let ev = SfuEvent::Migrate(Migrate {
            url: url.into(),
            resume_token: tok.to_vec(),
            deadline_ms,
            reason: GoAwayReason::Rebalance,
        });
        self.send(id, &ev);
    }

    pub fn primary(&self) -> u32 {
        self.e.active_media_link_id().expect("not attached")
    }

    pub fn supply_token(&mut self) {
        let (_, req) = *self.tokens.last().expect("no token requested");
        assert!(self.e.supply_token(req, b"fresh".to_vec(), self.now));
        self.pump();
    }

    pub fn fail_token(&mut self) {
        let (_, req) = *self.tokens.last().expect("no token requested");
        self.e.fail_token(req, self.now);
        self.pump();
    }

    /// Move time to the next dial, answering token requests on the way.
    pub fn wait_for_dial(&mut self) {
        while self.dialing().is_none() {
            let asked = self.tokens.last().copied();
            if asked.is_some_and(|(_, r)| self.e.supply_token(r, b"fresh".to_vec(), self.now)) {
                self.pump();
            } else {
                let next = self.e.next_deadline_ms().expect("nothing scheduled");
                self.advance(next - self.now);
            }
        }
    }

    pub fn network_changed(&mut self) {
        self.e.network_changed(self.now);
        self.pump();
    }

    pub fn path(&mut self, online: bool, network: &str) {
        self.e.network_path(online, network, None, self.now);
        self.pump();
    }

    pub fn viable(&mut self, id: u32, viable: bool) {
        self.e.on_link_viability(id, viable, self.now);
        self.pump();
    }

    // ---- assertions -------------------------------------------------------------------------

    /// How the last `Attach` authenticated: `("join" | "resume", token)`.
    pub fn last_attach(&self) -> (&'static str, String) {
        let a = self
            .reqs
            .iter()
            .rev()
            .find_map(|(_, r)| match r {
                SfuRequest::Attach(a) => Some(a),
                _ => None,
            })
            .expect("no Attach sent");
        let text = |t: &[u8]| String::from_utf8(t.to_vec()).unwrap();
        match a.mode.as_ref().unwrap() {
            AttachMode::Join(j) => ("join", text(&j.token)),
            AttachMode::Resume(r) => ("resume", text(&r.token)),
        }
    }

    /// Delays between consecutive dials from index `from` on.
    pub fn dial_gaps(&self, from: usize) -> Vec<u64> {
        self.dials[from..]
            .windows(2)
            .map(|w| w[1].at - w[0].at)
            .collect()
    }

    pub fn assert_state(&self, state: ClientState) {
        assert_eq!(self.e.state(), state);
    }

    pub fn assert_closed(&self, code: CloseCode) {
        assert_eq!(self.closed, vec![code]);
        assert_eq!(self.e.state(), ClientState::Closed);
    }

    /// The network and SFU work from now on: answer whatever the engine asks for until it is
    /// attached. Returns how long that took, or `None` if it did not happen within `max_ms`.
    pub fn heal(&mut self, max_ms: u64) -> Option<u64> {
        let start = self.now;
        while self.now - start <= max_ms {
            if self.e.state() == ClientState::Attached {
                return Some(self.now - start);
            }
            if let Some(id) = self.dialing() {
                self.connect(id);
                if self.is_connected(id) {
                    self.attach(id);
                }
                continue;
            }
            if let Some((_, req)) = self.tokens.last().copied() {
                if self.e.supply_token(req, b"fresh".to_vec(), self.now) {
                    self.pump();
                    continue;
                }
            }
            self.pump();
            let next = self.e.next_deadline_ms()?;
            self.advance(next.saturating_sub(self.now).max(1));
        }
        None
    }
}

fn unframe(bytes: &[u8]) -> Vec<u8> {
    let mut r = VarintFrameReader::new();
    r.push(bytes);
    let mut body = vec![];
    assert!(r.next_frame_into(&mut body).unwrap());
    body
}

pub const ALL_CODES: [CloseCode; 15] = [
    CloseCode::Unspecified,
    CloseCode::Leave,
    CloseCode::Replaced,
    CloseCode::Kicked,
    CloseCode::CallEnded,
    CloseCode::Drain,
    CloseCode::ResumeExpired,
    CloseCode::Unauthorized,
    CloseCode::Forbidden,
    CloseCode::CallFull,
    CloseCode::E2eeRequired,
    CloseCode::StaleGeneration,
    CloseCode::Invalid,
    CloseCode::Unavailable,
    CloseCode::Unknown(999),
];

pub fn is_terminal(code: CloseCode) -> bool {
    action_for_close_code(code) == CloseAction::Terminal
}
