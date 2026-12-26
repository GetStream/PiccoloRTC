use std::sync::atomic::Ordering;
use std::time::Duration;

use media_signal::ClientState::{Attached, Closed, Connecting, Handover, Reconnecting};
use media_signal::*;
use tokio::time::Instant;

use crate::sim::{is_terminal, ALL_CODES, URL_B};
use crate::world::{sleep, Outcome, Outcome::*, World};

fn event() -> SfuEvent {
    SfuEvent::CustomEvent(CustomEvent {
        name: "ping".into(),
        data: b"x".to_vec(),
    })
}

// ---- joining --------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn join_retries_until_the_sfu_answers() {
    let w = World::new(&[Refuse, Reject(CloseCode::Drain), Refuse]);
    let c = w.client(|_| {});
    c.join().await.unwrap();
    assert_eq!(c.state(), Attached);
    assert_eq!(w.states(), [Connecting, Attached]);
}

#[tokio::test(start_paused = true)]
async fn join_gives_up_after_ten_seconds() {
    for outcome in [Refuse, Hang, Silent] {
        let w = World::new(&[outcome; 200]);
        let c = w.client(|_| {});
        let start = Instant::now();
        assert!(c.join().await.is_err());
        assert!(
            start.elapsed() <= Duration::from_millis(10_500),
            "{outcome:?}"
        );
        assert_eq!(c.state(), Closed);
        assert_eq!(w.closed().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn join_fails_at_once_on_a_terminal_answer() {
    for code in ALL_CODES
        .into_iter()
        .filter(|c| is_terminal(*c) || *c == CloseCode::CallFull)
    {
        let w = World::new(&[Reject(code)]);
        let c = w.client(|_| {});
        let start = Instant::now();
        assert_eq!(c.join().await, Err(SignalError::Closed(code)));
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(w.closed(), [code]);
    }
}

#[tokio::test(start_paused = true)]
async fn join_without_a_usable_token_fails() {
    let w = World::new(&[]);
    w.token_hangs.store(true, Ordering::SeqCst);
    let c = w.client(|_| {});
    assert!(c.join().await.is_err());
    assert_eq!(c.state(), Closed);

    let c = World::new(&[]).client(|cfg| cfg.tokens = None);
    assert_eq!(c.join().await, Err(SignalError::Unauthorized));
}

#[tokio::test(start_paused = true)]
async fn a_network_change_redials_a_join_in_flight_with_the_same_token() {
    let w = World::new(&[Hang]);
    let c = w.client(|_| {});
    let start = Instant::now();
    c.network_path(true, "wifi", None); // Reported before joining: the baseline.
    let (joined, ()) = tokio::join!(c.join(), async {
        sleep(1_000).await;
        c.network_path(true, "cell", None);
    });
    joined.unwrap();
    assert_eq!(w.dials_since(start), ["0 443 -", "1000 443 join"]);
    assert_eq!(w.tokens.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn joining_while_reported_offline_is_still_attempted() {
    let w = World::new(&[]);
    let c = w.client(|_| {});
    c.network_path(false, "", None);
    c.join().await.unwrap();
    sleep(60_000).await;
    assert_eq!(c.state(), Attached);
}

// ---- offline links ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn traffic_keeps_a_link_the_os_calls_offline() {
    let (w, c) = World::attached(&[], |_| {}).await;
    c.network_path(false, "", None);
    for _ in 0..10 {
        sleep(4_000).await;
        w.send(&event());
    }
    assert_eq!(c.state(), Attached);
    assert!(w.states().is_empty());
    sleep(11_000).await; // Then it goes quiet.
    assert_eq!(c.state(), Reconnecting);
}

#[tokio::test(start_paused = true)]
async fn coming_back_online_stops_the_offline_watch() {
    let (w, c) = World::attached(&[], |_| {}).await;
    for _ in 0..3 {
        c.network_path(false, "", None);
        sleep(4_000).await;
        c.network_path(true, "wifi", None);
        sleep(100).await;
        assert_eq!(c.state(), Attached);
    }
    sleep(60_000).await;
    assert!(!w.states().contains(&Reconnecting));
}

// ---- links that attach and then fail ------------------------------------------------------------

/// A publish made while attaching is sent right after; if that write fails the link is useless.
#[tokio::test(start_paused = true)]
async fn a_link_that_cannot_take_the_desired_state_is_replaced() {
    for handover in [false, true] {
        for expired in [false, true] {
            let slow = AcceptAfter(500);
            let script: &[Outcome] = if expired {
                &[Reject(CloseCode::ResumeExpired), slow]
            } else {
                &[slow]
            };
            let (w, c) = World::attached(script, |_| {}).await;
            w.publish_failures.store(1, Ordering::SeqCst);
            if handover {
                c.network_changed();
            } else {
                w.drop_link();
            }
            sleep(100).await;
            let audio = Track {
                track_id: 1,
                track_type: TrackType::Audio,
                ..Default::default()
            };
            // Only recorded, or written to the old link, which may fail the call itself.
            let _ = c.publish(vec![audio]).await;
            sleep(5_000).await;
            assert_eq!(
                c.state(),
                Attached,
                "handover {handover}, expired {expired}"
            );
            assert_eq!(w.publish_failures.load(Ordering::SeqCst), 0);
            assert!(w.closed().is_empty());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_migration_target_that_refuses_a_fresh_join_sends_the_client_back_to_the_entrypoint() {
    let (w, c) = World::attached(
        &[
            Accept,
            Reject(CloseCode::Unauthorized),
            Reject(CloseCode::Unauthorized),
        ],
        |cfg| cfg.migrate_policy = Some(std::sync::Arc::new(|_: &str| true)),
    )
    .await;
    w.send(&SfuEvent::Migrate(Migrate {
        url: "sfu-z.example:9".into(),
        deadline_ms: 3_000,
        ..Default::default()
    }));
    sleep(60_000).await;
    let start = Instant::now();
    w.drop_link();
    sleep(1_000).await;
    assert_eq!(
        w.dials_since(start - Duration::from_secs(60))[1..],
        ["60000 9 resume", "60000 9 join", "60100 443 join"]
    );
    assert_eq!(c.state(), Attached);
}

// ---- cancellation ----------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn leaving_works_from_every_phase_and_is_final() {
    for phase in 0..6 {
        let (w, c) = World::attached(&[Hang, Hang, Hang], |_| {}).await;
        let expected = match phase {
            0 => Attached,
            1 => {
                w.drop_link(); // Dialing.
                Reconnecting
            }
            2 => {
                c.network_changed();
                Handover
            }
            3 => {
                c.network_changed(); // Handover with its source gone.
                sleep(1).await;
                w.drop_link();
                Handover
            }
            4 => {
                c.network_path(false, "", None); // Waiting for the offline probe.
                sleep(6_000).await;
                Reconnecting
            }
            _ => {
                w.token_hangs.store(true, Ordering::SeqCst);
                w.send(&SfuEvent::Close(Close {
                    code: CloseCode::ResumeExpired,
                }));
                Connecting
            }
        };
        sleep(10).await;
        assert_eq!(c.state(), expected, "phase {phase}");
        c.leave(None).await.unwrap();
        assert_eq!(c.state(), Closed);
        let start = Instant::now();
        let dials = w.dials_since(start - Duration::from_secs(100)).len();
        c.network_changed();
        c.network_path(true, "a", None);
        c.network_path(true, "b", None);
        c.network_path(false, "b", None);
        sleep(120_000).await;
        assert_eq!(
            w.dials_since(start - Duration::from_secs(100)).len(),
            dials,
            "phase {phase} dialed after leave"
        );
        assert_eq!(w.closed(), [CloseCode::Leave], "phase {phase}");
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_the_client_stops_reconnecting() {
    let (w, c) = World::attached(&[Refuse; 100], |_| {}).await;
    let start = Instant::now();
    w.drop_link();
    sleep(1_000).await;
    drop(c);
    sleep(100).await;
    let dials = w.dials_since(start).len();
    sleep(60_000).await;
    assert_eq!(w.dials_since(start).len(), dials);
}

// ---- tokens ----------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_hanging_token_provider_is_retried_and_the_state_goes_back() {
    let (w, c) = World::attached(&[], |_| {}).await;
    w.token_hangs.store(true, Ordering::SeqCst);
    w.send(&SfuEvent::Close(Close {
        code: CloseCode::ResumeExpired,
    }));
    sleep(9_000).await;
    assert_eq!(c.state(), Connecting);
    w.token_hangs.store(false, Ordering::SeqCst);
    sleep(2_000).await;
    assert_eq!(c.state(), Attached);
    assert_eq!(w.tokens.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn network_changes_reuse_the_token_already_fetched() {
    // Reconnecting.
    let (w, c) = World::attached(&[Hang, Hang], |_| {}).await;
    w.send(&SfuEvent::Close(Close {
        code: CloseCode::ResumeExpired,
    }));
    for _ in 0..2 {
        sleep(1_000).await;
        c.network_changed();
    }
    sleep(1_000).await;
    assert_eq!(c.state(), Attached);
    assert_eq!(w.tokens.load(Ordering::SeqCst), 1);

    // Handover.
    let (w, c) = World::attached(&[Reject(CloseCode::ResumeExpired), Hang], |_| {}).await;
    c.network_changed();
    sleep(1_000).await;
    c.network_changed();
    sleep(1_000).await;
    assert_eq!(c.state(), Attached);
    assert_eq!(w.tokens.load(Ordering::SeqCst), 1);
}

// ---- threads ---------------------------------------------------------------------------------

#[tokio::test]
async fn network_signals_may_come_from_any_thread() {
    let w = World::new(&[]);
    let c = w.client(|_| {});
    c.join().await.unwrap();
    std::thread::scope(|s| {
        for t in 0..4 {
            let c = &c;
            s.spawn(move || {
                for i in 0..200 {
                    match (i + t) % 3 {
                        0 => c.network_changed(),
                        1 => c.network_path(true, ["wifi", "cell"][i % 2], None),
                        _ => c.network_path(false, "", None),
                    }
                }
            });
        }
    });
    c.network_path(true, "wifi", None);
    let deadline = Instant::now() + Duration::from_secs(5);
    while c.state() != Attached {
        assert!(Instant::now() < deadline, "stuck in {:?}", c.state());
        sleep(10).await;
    }
    c.leave(None).await.unwrap();
    assert_eq!(w.closed(), [CloseCode::Leave]);
}

// ---- random histories --------------------------------------------------------------------------

/// Rerun one failure alone with `CHAOS_SEED=<seed>`.
#[tokio::test(start_paused = true)]
async fn random_histories_always_recover() {
    let only: Option<u64> = std::env::var("CHAOS_SEED")
        .ok()
        .and_then(|s| s.parse().ok());
    let seeds = only.map_or(0..500, |s| s..s + 1);
    for seed in seeds {
        let mut x = seed;
        let mut below = |n: u64| {
            // SplitMix64.
            x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = x;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)) % n
        };
        let (w, c) = World::attached(&[], |_| {}).await;
        for _ in 0..80 {
            w.script(match below(12) {
                0..=3 => Accept,
                4 => AcceptThenDrop,
                5..=6 => Refuse,
                7..=8 => Hang,
                9 => Silent,
                10 => Reject(CloseCode::ResumeExpired),
                _ => Reject(CloseCode::Drain),
            });
            match below(10) {
                0..=1 => w.drop_link(),
                2 => w.send(&SfuEvent::Close(Close {
                    code: CloseCode::Drain,
                })),
                3 => w.send(&SfuEvent::Migrate(Migrate {
                    url: URL_B.into(),
                    deadline_ms: below(4_000) as u32,
                    ..Default::default()
                })),
                4 => c.network_changed(),
                5 => c.network_path(false, "", None),
                6..=7 => c.network_path(true, ["wifi", "cell"][below(2) as usize], None),
                _ => {}
            }
            sleep([0, below(300), below(12_000)][below(3) as usize]).await;
        }
        w.clear_script();
        c.network_path(true, "home", None);
        sleep(30_000).await;
        assert_eq!(c.state(), Attached, "rerun with CHAOS_SEED={seed}");
        assert!(w.closed().is_empty());
        c.leave(None).await.unwrap();
        assert_eq!(w.closed(), [CloseCode::Leave], "CHAOS_SEED={seed}");
    }
}
