use std::time::Duration;

use media_signal::*;
use tokio::time::Instant;

use crate::sim::{self, Sim, ALL_CODES, URL_B};
use crate::world::{describe, Outcome, Outcome::*, World};

#[derive(Debug, Clone, Copy)]
enum Do {
    /// The attached link dies.
    Drop,
    /// The SFU sends `Close` on the attached link.
    Close(CloseCode),
    /// The SFU sends `Migrate` (target, deadline).
    Migrate(&'static str, u32),
    NetworkChanged,
    Path(bool, &'static str),
}

#[derive(Debug)]
struct Case {
    name: &'static str,
    max_retries: u32,
    dials: &'static [Outcome],
    /// `(ms, action)`, starting from a client attached for a minute.
    steps: &'static [(u64, Do)],
    until: u64,
    /// Every dial, as `"<ms> <port> <join|resume|->"`.
    expect: &'static [&'static str],
    end: ClientState,
}

const ATTACHED: ClientState = ClientState::Attached;
const RECONNECTING: ClientState = ClientState::Reconnecting;
const CLOSED: ClientState = ClientState::Closed;

const BASE: Case = Case {
    name: "",
    max_retries: 0,
    dials: &[],
    steps: &[],
    until: 30_000,
    expect: &[],
    end: ATTACHED,
};

const CASES: &[Case] = &[
    Case {
        name: "a lost link is resumed at once",
        steps: &[(0, Do::Drop)],
        expect: &["0 443 resume"],
        ..BASE
    },
    Case {
        name: "refused reconnects back off exponentially",
        dials: &[Refuse, Refuse, Refuse, Refuse],
        steps: &[(0, Do::Drop)],
        expect: &[
            "0 443 -",
            "100 443 -",
            "300 443 -",
            "700 443 -",
            "1500 443 resume",
        ],
        ..BASE
    },
    Case {
        name: "a reconnect that never connects times out",
        dials: &[Hang],
        steps: &[(0, Do::Drop)],
        expect: &["0 443 -", "10100 443 resume"],
        ..BASE
    },
    Case {
        name: "a reconnect that is never answered times out",
        dials: &[Silent],
        steps: &[(0, Do::Drop)],
        expect: &["0 443 resume", "10100 443 resume"],
        ..BASE
    },
    Case {
        name: "an expired resume turns into a join at once",
        dials: &[Reject(CloseCode::ResumeExpired)],
        steps: &[(0, Do::Drop)],
        expect: &["0 443 resume", "0 443 join"],
        ..BASE
    },
    Case {
        name: "a refused join after an expired resume stays a join",
        dials: &[Reject(CloseCode::ResumeExpired), Refuse],
        steps: &[(0, Do::Drop)],
        expect: &["0 443 resume", "0 443 -", "100 443 join"],
        ..BASE
    },
    Case {
        name: "a rejected fresh token closes",
        dials: &[
            Reject(CloseCode::Unauthorized),
            Reject(CloseCode::Unauthorized),
        ],
        steps: &[(0, Do::Drop)],
        expect: &["0 443 resume", "0 443 join"],
        end: CLOSED,
        ..BASE
    },
    Case {
        name: "a full call is retried when reconnecting",
        dials: &[Reject(CloseCode::CallFull), Reject(CloseCode::Drain)],
        steps: &[(0, Do::Drop)],
        expect: &["0 443 resume", "100 443 resume", "300 443 resume"],
        ..BASE
    },
    Case {
        name: "a terminal answer to a reconnect closes",
        dials: &[Reject(CloseCode::CallEnded)],
        steps: &[(0, Do::Drop)],
        expect: &["0 443 resume"],
        end: CLOSED,
        ..BASE
    },
    Case {
        name: "max_retries is honoured",
        max_retries: 3,
        dials: &[Refuse, Refuse, Refuse],
        steps: &[(0, Do::Drop)],
        expect: &["0 443 -", "100 443 -", "300 443 -"],
        end: CLOSED,
        ..BASE
    },
    Case {
        name: "sessions that die at once are backed off",
        dials: &[
            AcceptThenDrop,
            AcceptThenDrop,
            AcceptThenDrop,
            AcceptThenDrop,
        ],
        steps: &[(0, Do::Drop)],
        expect: &[
            "0 443 resume",
            "0 443 resume",
            "100 443 resume",
            "300 443 resume",
            "700 443 resume",
        ],
        ..BASE
    },
    Case {
        name: "a network change migrates",
        steps: &[(0, Do::Path(true, "wifi")), (1_000, Do::Path(true, "cell"))],
        expect: &["1000 443 resume"],
        ..BASE
    },
    Case {
        name: "repeated paths do nothing",
        steps: &[(0, Do::Path(true, "wifi")), (1_000, Do::Path(true, "wifi"))],
        ..BASE
    },
    Case {
        name: "a refused handover retries until its deadline, then keeps the link",
        dials: &[Refuse; 11],
        steps: &[(0, Do::NetworkChanged)],
        expect: &[
            "0 443 -",
            "150 443 -",
            "450 443 -",
            "1050 443 -",
            "2250 443 -",
            "3450 443 -",
            "4650 443 -",
            "5850 443 -",
            "7050 443 -",
            "8250 443 -",
            "9450 443 -",
        ],
        ..BASE
    },
    Case {
        name: "a hanging handover is redialed by the next network change",
        dials: &[Hang],
        steps: &[(0, Do::NetworkChanged), (1_000, Do::NetworkChanged)],
        expect: &["0 443 -", "1000 443 resume"],
        ..BASE
    },
    Case {
        name: "a burst of network changes costs one redial",
        dials: &[Hang],
        steps: &[
            (0, Do::NetworkChanged),
            (5, Do::NetworkChanged),
            (10, Do::NetworkChanged),
            (150, Do::NetworkChanged),
        ],
        expect: &["0 443 -", "200 443 resume"],
        ..BASE
    },
    Case {
        name: "a network change restarts the deadline of a client handover",
        dials: &[Hang, Hang],
        steps: &[
            (0, Do::NetworkChanged),
            (9_000, Do::NetworkChanged),
            (15_000, Do::Drop),
        ],
        until: 18_000,
        expect: &["0 443 -", "9000 443 -"],
        end: ClientState::Handover,
        ..BASE
    },
    Case {
        name: "a handover with an expired resume joins at once",
        dials: &[Reject(CloseCode::ResumeExpired)],
        steps: &[(0, Do::NetworkChanged)],
        expect: &["0 443 resume", "0 443 join"],
        ..BASE
    },
    Case {
        name: "a terminal answer to a handover keeps the link",
        dials: &[Reject(CloseCode::Forbidden)],
        steps: &[(0, Do::NetworkChanged)],
        expect: &["0 443 resume"],
        ..BASE
    },
    Case {
        name: "a handover survives losing its source",
        dials: &[Refuse, Refuse],
        steps: &[(0, Do::NetworkChanged), (100, Do::Drop)],
        expect: &["0 443 -", "150 443 -", "450 443 resume"],
        ..BASE
    },
    Case {
        name: "losing both links falls back to reconnecting",
        dials: &[Hang],
        steps: &[(0, Do::NetworkChanged), (100, Do::Drop)],
        expect: &["0 443 -", "10000 443 resume"],
        ..BASE
    },
    Case {
        name: "a handover refused twice keeps the link",
        dials: &[
            Reject(CloseCode::Unauthorized),
            Reject(CloseCode::Unauthorized),
        ],
        steps: &[(0, Do::NetworkChanged)],
        expect: &["0 443 resume", "0 443 join"],
        ..BASE
    },
    Case {
        name: "a handover refused twice after losing its source reconnects",
        dials: &[
            Refuse,
            Reject(CloseCode::Unauthorized),
            Reject(CloseCode::Unauthorized),
        ],
        steps: &[(0, Do::NetworkChanged), (100, Do::Drop)],
        expect: &["0 443 -", "150 443 resume", "150 443 join", "150 443 join"],
        ..BASE
    },
    Case {
        name: "a network change during the backoff of a handover retries with a new deadline",
        dials: &[Refuse; 14],
        steps: &[(0, Do::NetworkChanged), (9_000, Do::NetworkChanged)],
        expect: &[
            "0 443 -",
            "150 443 -",
            "450 443 -",
            "1050 443 -",
            "2250 443 -",
            "3450 443 -",
            "4650 443 -",
            "5850 443 -",
            "7050 443 -",
            "8250 443 -",
            "9000 443 -",
            "9150 443 -",
            "9450 443 -",
            "10050 443 -",
            "11250 443 resume",
        ],
        ..BASE
    },
    Case {
        name: "a network change during the backoff of a migration keeps the server deadline",
        dials: &[Refuse; 7],
        steps: &[(0, Do::Migrate(URL_B, 3_000)), (2_000, Do::NetworkChanged)],
        expect: &[
            "0 444 -",
            "150 444 -",
            "450 444 -",
            "1050 444 -",
            "2000 444 -",
            "2150 444 -",
            "2450 444 -",
        ],
        ..BASE
    },
    Case {
        name: "a handover whose resume and then join are expired keeps the link",
        dials: &[
            Reject(CloseCode::ResumeExpired),
            Reject(CloseCode::ResumeExpired),
        ],
        steps: &[(0, Do::NetworkChanged)],
        expect: &["0 443 resume", "0 443 join"],
        ..BASE
    },
    Case {
        name: "a handover whose fresh token is refused after an expired resume keeps the link",
        dials: &[
            Reject(CloseCode::ResumeExpired),
            Reject(CloseCode::Unauthorized),
        ],
        steps: &[(0, Do::NetworkChanged)],
        expect: &["0 443 resume", "0 443 join"],
        ..BASE
    },
    Case {
        name: "a handover that turned into a join stays one",
        dials: &[Reject(CloseCode::ResumeExpired), Refuse],
        steps: &[(0, Do::NetworkChanged)],
        expect: &["0 443 resume", "0 443 -", "150 443 join"],
        ..BASE
    },
    Case {
        name: "a source replaced during a failed migration is resumed",
        dials: &[Refuse; 4],
        steps: &[
            (0, Do::Migrate(URL_B, 2_000)),
            (100, Do::Close(CloseCode::Replaced)),
        ],
        expect: &[
            "0 444 -",
            "150 444 -",
            "450 444 -",
            "1050 444 -",
            "1050 444 resume",
        ],
        ..BASE
    },
    Case {
        name: "a source whose session expired during a failed migration is joined afresh",
        dials: &[Refuse; 4],
        steps: &[
            (0, Do::Migrate(URL_B, 2_000)),
            (100, Do::Close(CloseCode::ResumeExpired)),
        ],
        expect: &[
            "0 444 -",
            "150 444 -",
            "450 444 -",
            "1050 444 -",
            "1050 444 join",
        ],
        ..BASE
    },
    Case {
        name: "a terminal answer to a handover that lost its source closes",
        dials: &[Refuse, Reject(CloseCode::Forbidden)],
        steps: &[(0, Do::NetworkChanged), (100, Do::Drop)],
        expect: &["0 443 -", "150 443 resume"],
        end: CLOSED,
        ..BASE
    },
    Case {
        name: "a terminal answer to a fresh join closes",
        dials: &[Reject(CloseCode::ResumeExpired), Reject(CloseCode::Kicked)],
        steps: &[(0, Do::Drop)],
        expect: &["0 443 resume", "0 443 join"],
        end: CLOSED,
        ..BASE
    },
    Case {
        name: "a terminal close of the source ends a handover",
        dials: &[Hang],
        steps: &[(0, Do::NetworkChanged), (100, Do::Close(CloseCode::Kicked))],
        expect: &["0 443 -"],
        end: CLOSED,
        ..BASE
    },
    Case {
        name: "the server migrates the client, which then stays there",
        steps: &[(0, Do::Migrate(URL_B, 5_000)), (10_000, Do::Drop)],
        expect: &["0 444 resume", "10000 444 resume"],
        ..BASE
    },
    Case {
        name: "a network change does not extend a server deadline",
        dials: &[Hang, Hang],
        steps: &[(0, Do::Migrate(URL_B, 3_000)), (2_000, Do::NetworkChanged)],
        expect: &["0 444 -", "2000 444 -"],
        ..BASE
    },
    Case {
        name: "a dead migration target alternates with the entrypoint",
        dials: &[Accept, Refuse, Refuse, Refuse, Refuse],
        steps: &[(0, Do::Migrate(URL_B, 5_000)), (10_000, Do::Drop)],
        expect: &[
            "0 444 resume",
            "10000 444 -",
            "10100 444 -",
            "10300 443 -",
            "10700 444 -",
            "11500 443 resume",
        ],
        ..BASE
    },
    Case {
        name: "a network change cuts a backoff short and resets it",
        dials: &[Refuse, Refuse, Refuse, Refuse, Refuse],
        steps: &[(0, Do::Drop), (1_000, Do::NetworkChanged)],
        expect: &[
            "0 443 -",
            "100 443 -",
            "300 443 -",
            "700 443 -",
            "1000 443 -",
            "1100 443 resume",
        ],
        ..BASE
    },
    Case {
        name: "a network change redials a reconnect in flight for free",
        max_retries: 1,
        dials: &[Hang, Silent, Hang],
        steps: &[
            (0, Do::Drop),
            (1_000, Do::NetworkChanged),
            (2_000, Do::NetworkChanged),
            (3_000, Do::NetworkChanged),
        ],
        expect: &[
            "0 443 -",
            "1000 443 resume",
            "2000 443 -",
            "3000 443 resume",
        ],
        ..BASE
    },
    Case {
        name: "a silent link is given up after five offline seconds, then probed for slowly",
        max_retries: 2,
        dials: &[Refuse, Refuse, Refuse],
        steps: &[
            (0, Do::Path(true, "wifi")),
            (0, Do::Path(false, "wifi")),
            (55_000, Do::Path(true, "wifi")),
        ],
        until: 60_000,
        expect: &[
            "20000 443 -",
            "35000 443 -",
            "50000 443 -",
            "55000 443 resume",
        ],
        ..BASE
    },
    Case {
        name: "a short outage migrates",
        steps: &[
            (0, Do::Path(true, "wifi")),
            (0, Do::Path(false, "wifi")),
            (3_000, Do::Path(true, "wifi")),
        ],
        expect: &["3000 443 resume"],
        ..BASE
    },
    Case {
        name: "going offline mid-backoff drops to the probe rate",
        dials: &[Refuse, Refuse],
        steps: &[(0, Do::Drop), (50, Do::Path(false, ""))],
        until: 14_000,
        expect: &["0 443 -"],
        end: RECONNECTING,
        ..BASE
    },
    Case {
        name: "a stale offline report is ignored",
        steps: &[
            (0, Do::Path(true, "wifi")),
            (1_000, Do::Path(true, "cell")),
            (1_100, Do::Path(false, "wifi")),
        ],
        expect: &["1000 443 resume"],
        ..BASE
    },
];

async fn run_client(c: &Case) -> (Vec<String>, ClientState, Vec<CloseCode>) {
    let (w, client) =
        World::attached(c.dials, |cfg| cfg.max_retries = c.max_retries as usize).await;
    let start = Instant::now();
    for (at, action) in c.steps {
        tokio::time::sleep_until(start + Duration::from_millis(*at)).await;
        settle().await;
        match *action {
            Do::Drop => w.drop_link(),
            Do::Close(code) => w.send(&SfuEvent::Close(Close { code })),
            Do::Migrate(url, deadline_ms) => w.send(&SfuEvent::Migrate(Migrate {
                url: url.into(),
                deadline_ms,
                ..Default::default()
            })),
            Do::NetworkChanged => client.network_changed(),
            Do::Path(online, network) => client.network_path(online, network, None),
        }
        settle().await;
    }
    tokio::time::sleep_until(start + Duration::from_millis(c.until)).await;
    settle().await;
    let state = client.state();
    (w.dials_since(start), state, w.closed())
}

/// Let every task run as far as it can without time passing.
async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

fn run_engine(c: &Case) -> (Vec<String>, ClientState, Vec<CloseCode>) {
    let mut s = Sim::attached(EngineConfig {
        max_retries: c.max_retries,
        ..sim::cfg()
    });
    let (start, first) = (s.now, s.dials.len());
    let mut script = c.dials.iter().copied();
    let mut log = vec![];
    // Play the network: answer every new dial, then jump to the next deadline.
    let mut serve_until = |s: &mut Sim, end: u64| loop {
        while let Some(d) = s.dials.get(first + log.len()).cloned() {
            let outcome = script.next().unwrap_or(Accept);
            let mode = match outcome {
                Refuse | Hang => "-",
                _ => {
                    s.connect(d.id);
                    s.last_attach().0
                }
            };
            log.push(describe(d.at - start, &d.url, mode));
            match outcome {
                Hang | Silent => {}
                Refuse => s.fail(d.id),
                Reject(code) => s.close(d.id, code),
                Accept => s.attach(d.id),
                AcceptAfter(_) => unreachable!("not used in the parity table"),
                AcceptThenDrop => {
                    s.attach(d.id);
                    s.fail(d.id);
                }
            }
            answer_token(s);
        }
        match s.e.next_deadline_ms() {
            Some(dl) if dl <= end => {
                s.advance(dl.saturating_sub(s.now));
                answer_token(s);
            }
            _ => {
                s.advance(end - s.now);
                return;
            }
        }
    };
    for (at, action) in c.steps {
        serve_until(&mut s, start + at);
        match *action {
            Do::Drop => {
                let id = s.primary();
                s.fail(id);
            }
            Do::Close(code) => {
                let id = s.primary();
                s.close(id, code);
            }
            Do::Migrate(url, deadline) => {
                let id = s.primary();
                s.migrate(id, url, b"", deadline);
            }
            Do::NetworkChanged => s.network_changed(),
            Do::Path(online, network) => s.path(online, network),
        }
        answer_token(&mut s);
    }
    serve_until(&mut s, start + c.until);
    (log, s.e.state(), s.closed.clone())
}

fn answer_token(s: &mut Sim) {
    if let Some((_, req)) = s.tokens.last().copied() {
        s.e.supply_token(req, b"jwt".to_vec(), s.now);
        s.pump();
    }
}

#[tokio::test(start_paused = true)]
async fn both_cores_dial_at_exactly_the_expected_times() {
    let mut failures = String::new();
    for c in CASES {
        for (core, (dials, end, _)) in [("engine", run_engine(c)), ("client", run_client(c).await)]
        {
            if dials != c.expect || end != c.end {
                failures += &format!(
                    "\n[{core}] {}\n  expected {:?} {:?}\n  got      {dials:?} {end:?}",
                    c.name, c.expect, c.end
                );
            }
        }
    }
    assert!(failures.is_empty(), "{failures}");
}

#[tokio::test(start_paused = true)]
async fn both_cores_treat_every_close_code_alike() {
    for code in ALL_CODES {
        let steps: &'static [(u64, Do)] = Box::leak(Box::new([(0, Do::Close(code))]));
        let on_link = Case { steps, ..BASE };
        let dials: &'static [Outcome] = Box::leak(Box::new([Reject(code)]));
        let on_reconnect = Case {
            dials,
            steps: &[(0, Do::Drop)],
            ..BASE
        };
        let on_handover = Case {
            dials,
            steps: &[(0, Do::NetworkChanged)],
            ..BASE
        };
        for c in [on_link, on_reconnect, on_handover] {
            assert_eq!(
                run_engine(&c),
                run_client(&c).await,
                "{code:?} {:?}",
                c.steps
            );
        }
    }
}
