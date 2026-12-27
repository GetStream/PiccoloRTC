//! Every reachable connection state crossed with every input.

use media_signal::ClientState::{Attached, Closed, Connecting, Handover, Idle, Reconnecting};
use media_signal::*;

use crate::sim::*;

type Setup = fn() -> Sim;

fn overlap_cfg() -> EngineConfig {
    EngineConfig {
        handover_overlap_ms: 200,
        ..cfg()
    }
}

fn reconnecting() -> Sim {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.fail(id);
    s
}

fn handover() -> Sim {
    let mut s = Sim::attached(cfg());
    s.network_changed();
    s
}

fn connected(mut s: Sim) -> Sim {
    let id = s.dialing().unwrap();
    s.connect(id);
    s
}

const STATES: &[(&str, ClientState, Setup)] = &[
    ("join: waiting for a token", Connecting, || {
        let mut s = Sim::new(cfg());
        s.e.join(None, s.now).unwrap();
        s.pump();
        s
    }),
    ("join: dialing", Connecting, || Sim::joining(cfg())),
    ("join: waiting for Attached", Connecting, || {
        connected(Sim::joining(cfg()))
    }),
    ("attached", Attached, || Sim::attached(cfg())),
    ("attached: just now", Attached, || {
        let mut s = Sim::joining(cfg());
        s.accept();
        s
    }),
    ("attached: draining the old link", Attached, || {
        let mut s = Sim::attached(overlap_cfg());
        s.network_changed();
        s.accept();
        s
    }),
    ("attached: offline", Attached, || {
        let mut s = Sim::attached(cfg());
        s.path(true, "wifi");
        s.path(false, "wifi");
        s
    }),
    ("attached: unviable", Attached, || {
        let mut s = Sim::attached(cfg());
        let id = s.primary();
        s.viable(id, false);
        s
    }),
    ("handover: dialing", Handover, handover),
    ("handover: waiting for Attached", Handover, || {
        connected(handover())
    }),
    ("handover: redial pending", Handover, || {
        let mut s = handover();
        s.network_changed();
        s
    }),
    ("handover: between retries", Handover, || {
        let mut s = handover();
        s.fail_dial();
        s
    }),
    ("handover: waiting for a token", Handover, || {
        let mut s = connected(handover());
        let id = s.dialing().unwrap();
        s.close(id, CloseCode::ResumeExpired);
        s.advance(150);
        assert_eq!(s.tokens.len(), 1);
        s
    }),
    ("handover: source lost", Handover, || {
        let mut s = handover();
        let old = s.open_ids()[0];
        s.fail(old);
        s
    }),
    ("handover: server migrate", Handover, || {
        let mut s = Sim::attached(cfg());
        let id = s.primary();
        s.migrate(id, URL_B, b"mig", 5_000);
        s
    }),
    ("reconnect: dialing", Reconnecting, reconnecting),
    ("reconnect: waiting for Attached", Reconnecting, || {
        connected(reconnecting())
    }),
    ("reconnect: backing off", Reconnecting, || {
        let mut s = reconnecting();
        s.fail_dial();
        s
    }),
    ("reconnect: waiting for a token", Reconnecting, || {
        let mut s = Sim::attached(cfg());
        let id = s.primary();
        s.close(id, CloseCode::ResumeExpired);
        s
    }),
    ("reconnect: offline", Reconnecting, || {
        let mut s = Sim::attached(cfg());
        s.path(true, "wifi");
        s.path(false, "wifi");
        let id = s.primary();
        s.fail(id);
        s
    }),
];

#[derive(Debug, Clone, Copy)]
enum Input {
    NetworkChanged,
    NewNetwork,
    Offline,
    OfflineAndBack,
    OldestLinkFails,
    NewestLinkFails,
    OldestLinkUnviable,
    ServerCloses(bool, CloseCode),
    Garbage(bool),
    Migrate,
    TokenFails,
    TokenArrives,
    Connects,
    Wait(u64),
    Suspend,
}

fn inputs() -> Vec<Input> {
    use Input::*;
    let mut v = vec![
        NetworkChanged,
        NewNetwork,
        Offline,
        OfflineAndBack,
        OldestLinkFails,
        NewestLinkFails,
        OldestLinkUnviable,
        Garbage(false),
        Garbage(true),
        Migrate,
        TokenFails,
        TokenArrives,
        Connects,
        Wait(1),
        Wait(200),
        Wait(5_000),
        Wait(60_000),
        Suspend,
    ];
    for code in ALL_CODES {
        v.push(ServerCloses(false, code));
        v.push(ServerCloses(true, code));
    }
    v
}

fn apply(s: &mut Sim, input: Input) {
    let pick = |s: &Sim, newest: bool| {
        let ids = s.open_ids();
        if newest {
            ids.last().copied()
        } else {
            ids.first().copied()
        }
    };
    match input {
        Input::NetworkChanged => s.network_changed(),
        Input::NewNetwork => {
            s.path(true, "one");
            s.path(true, "two");
        }
        Input::Offline => s.path(false, ""),
        Input::OfflineAndBack => {
            s.path(false, "");
            s.advance(1_000);
            s.path(true, "wifi");
        }
        Input::OldestLinkFails | Input::NewestLinkFails => {
            if let Some(id) = pick(s, matches!(input, Input::NewestLinkFails)) {
                s.fail(id);
            }
        }
        Input::OldestLinkUnviable => {
            if let Some(id) = pick(s, false) {
                s.viable(id, false);
                s.advance(5_000);
            }
        }
        Input::ServerCloses(newest, code) => {
            if let Some(id) = pick(s, newest) {
                s.close(id, code);
            }
        }
        Input::Garbage(newest) => {
            if let Some(id) = pick(s, newest) {
                s.send_raw(id, &[0x20, 0xff, 0xff]);
            }
        }
        Input::Migrate => {
            if let Some(id) = pick(s, false) {
                s.migrate(id, URL_B, b"mig", 1_000);
            }
        }
        Input::TokenFails => {
            if !s.tokens.is_empty() {
                s.fail_token();
            }
        }
        Input::TokenArrives => {
            if let Some((_, req)) = s.tokens.last().copied() {
                s.e.supply_token(req, b"fresh".to_vec(), s.now);
                s.pump();
            }
        }
        Input::Connects => {
            if let Some(id) = s.dialing() {
                s.connect(id);
            }
        }
        Input::Wait(ms) => s.advance(ms),
        Input::Suspend => s.suspend(3_600_000),
    }
}

/// The only reasons a call may end by itself: the server said so, or a join had no token.
fn may_close(name: &str, inputs: &[Input]) -> bool {
    let waited: u64 = inputs
        .iter()
        .map(|i| match i {
            Input::Wait(ms) => *ms,
            Input::OldestLinkUnviable => 5_000,
            Input::OfflineAndBack => 1_000,
            Input::Suspend => 3_600_000,
            _ => 0,
        })
        .sum();
    let no_join_token = name == "join: waiting for a token";
    if no_join_token && waited >= 10_000 {
        return true;
    }
    inputs.iter().any(|i| match i {
        Input::ServerCloses(_, code) => {
            is_terminal(*code) || matches!(code, CloseCode::CallFull | CloseCode::Unauthorized)
        }
        Input::TokenFails => no_join_token,
        _ => false,
    })
}

fn run(name: &str, setup: Setup, inputs: &[Input]) {
    let mut s = setup();
    for i in inputs {
        apply(&mut s, *i);
    }
    if s.e.state() == Closed {
        assert!(may_close(name, inputs), "closed after {inputs:?}");
        return;
    }
    let took = s.heal(20_000);
    assert!(took.is_some(), "stuck in {:?}", s.e.state());
    // And the call is really usable afterwards.
    s.advance(1_000);
    let id = s.primary();
    assert!(s
        .e
        .send_rtp(&[0x80u8, 111, 0, 1, 0, 0, 0, 1, 0, 0, 0, 9, 1]));
    s.pump();
    assert!(s.datagrams.contains(&id));
}

fn check(name: &str, setup: Setup, inputs: &[Input]) {
    let r = std::panic::catch_unwind(|| run(name, setup, inputs));
    if r.is_err() {
        panic!("failed: [{name}] x {inputs:?}");
    }
}

#[test]
fn setups_reach_the_state_they_claim() {
    for (name, state, setup) in STATES {
        assert_eq!(setup().e.state(), *state, "{name}");
    }
}

#[test]
fn every_state_survives_every_input() {
    for (name, _, setup) in STATES {
        for input in inputs() {
            check(name, *setup, &[input]);
        }
    }
}

#[test]
fn every_state_survives_every_pair_of_inputs() {
    let all = inputs();
    for (name, _, setup) in STATES {
        for a in &all {
            for b in &all {
                check(name, *setup, &[*a, *b]);
            }
        }
    }
}

#[test]
fn leaving_works_from_every_state_and_is_final() {
    for (name, _, setup) in STATES {
        for force in [false, true] {
            let mut s = setup();
            if force {
                s.e.force_close(CloseCode::Leave);
            } else {
                s.e.leave(Some("bye"));
            }
            s.pump();
            s.assert_closed(CloseCode::Leave);
            let dials = s.dials.len();
            for input in inputs() {
                apply(&mut s, input);
            }
            s.e.leave(None);
            s.e.force_close(CloseCode::Kicked);
            s.pump();
            assert_eq!(s.dials.len(), dials, "{name}");
            s.assert_closed(CloseCode::Leave);
            assert!(s.e.publish(vec![]).is_err());
            assert!(s.e.subscribe(vec![]).is_err());
        }
    }
}

#[test]
fn an_idle_engine_ignores_everything() {
    for input in inputs() {
        let mut s = Sim::new(cfg());
        apply(&mut s, input);
        s.assert_state(Idle);
        assert!(s.dials.is_empty() && s.tokens.is_empty());
    }
}
