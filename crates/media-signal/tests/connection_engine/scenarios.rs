use media_signal::ClientState::{Attached, Connecting, Handover, Reconnecting};
use media_signal::*;

use crate::sim::*;

fn auto() -> EngineConfig {
    EngineConfig {
        transport_mode: TransportMode::Auto,
        ..cfg()
    }
}

fn static_token() -> EngineConfig {
    EngineConfig {
        has_token_provider: false,
        ..cfg()
    }
}

// ---- joining ------------------------------------------------------------------------------

#[test]
fn join_falls_back_quic_tcp_ws_when_dials_fail() {
    let mut s = Sim::joining(auto());
    s.fail_dial();
    s.fail_dial();
    let dials: Vec<_> = s.dials.iter().map(|d| (d.kind, d.url.as_str())).collect();
    assert_eq!(
        dials,
        [
            (TransportKind::Quic, "sfu-a.example:443"),
            (TransportKind::Tcp, "sfu-a.example:443"),
            (TransportKind::Ws, "wss://sfu-a.example:443/signal/v2"),
        ]
    );
    s.accept();
    assert_eq!(s.e.active_transport(), Some(TransportKind::Ws));
}

#[test]
fn join_falls_back_when_dials_hang_and_stays_within_the_attach_timeout() {
    let mut s = Sim::joining(auto());
    s.advance(9_999);
    let kinds: Vec<_> = s.dials.iter().map(|d| d.kind).collect();
    assert_eq!(
        kinds,
        [TransportKind::Quic, TransportKind::Tcp, TransportKind::Ws]
    );
    assert_eq!(s.dial_gaps(0), [2_000, 2_000]);
    s.assert_state(Connecting);
    s.advance(1);
    s.assert_state(Reconnecting);
}

#[test]
fn join_retries_with_capped_exponential_backoff_until_the_sfu_is_back() {
    let mut s = Sim::joining(cfg());
    for _ in 0..10 {
        s.fail_dial();
        s.wait_for_dial();
    }
    assert_eq!(
        s.dial_gaps(0),
        [0, 100, 200, 400, 800, 1_600, 3_200, 5_000, 5_000, 5_000]
    );
    s.accept();
}

#[test]
fn join_that_connects_but_never_attaches_times_out_and_retries() {
    let mut s = Sim::joining(cfg());
    let id = s.dial().id;
    s.connect(id);
    s.advance(9_999);
    s.assert_state(Connecting);
    s.advance(1);
    s.assert_state(Reconnecting);
    assert!(!s.is_open(id));
    assert_eq!(s.heal(1_000), Some(0));
}

#[test]
fn an_attached_that_arrives_after_the_timeout_is_too_late() {
    let mut s = Sim::joining(cfg());
    let id = s.dial().id;
    s.connect(id);
    s.now += 10_000;
    s.send(
        id,
        &SfuEvent::Attached(media_signal::Attached {
            session_id: "late".into(),
            epoch: 1,
            resume_token: b"late".to_vec(),
            ..Default::default()
        }),
    );
    assert!(s.attached.is_empty());
    s.assert_state(Reconnecting);
}

#[test]
fn join_close_codes_decide_between_closing_and_retrying() {
    for code in ALL_CODES {
        let mut s = Sim::joining(cfg());
        let id = s.dial().id;
        s.connect(id);
        s.close(id, code);
        if is_terminal(code) || code == CloseCode::CallFull {
            s.assert_closed(code);
        } else {
            s.assert_state(Reconnecting);
            assert!(s.heal(1_000).is_some(), "{code:?}");
            assert_eq!(s.last_attach(), ("join", "fresh".into()), "{code:?}");
        }
    }
}

#[test]
fn join_closes_when_no_token_can_be_had() {
    // The provider fails.
    let mut s = Sim::new(cfg());
    s.e.join(None, s.now).unwrap();
    s.pump();
    s.fail_token();
    s.assert_closed(CloseCode::Unauthorized);

    // It hangs.
    let mut s = Sim::new(cfg());
    s.e.join(None, s.now).unwrap();
    s.pump();
    s.advance(9_999);
    s.assert_state(Connecting);
    s.advance(1);
    s.assert_closed(CloseCode::Unauthorized);

    // It returns nothing.
    let mut s = Sim::new(cfg());
    s.e.join(None, s.now).unwrap();
    s.pump();
    let req = s.tokens[0].1;
    assert!(!s.e.supply_token(req, vec![], s.now));
    s.pump();
    s.assert_closed(CloseCode::Unauthorized);
}

#[test]
fn a_fresh_token_rejected_twice_is_final() {
    let mut s = Sim::joining(cfg());
    let id = s.dial().id;
    s.connect(id);
    s.close(id, CloseCode::Unauthorized);
    s.assert_state(Reconnecting);
    s.supply_token();
    let id = s.dial().id;
    s.connect(id);
    s.close(id, CloseCode::Unauthorized);
    s.assert_closed(CloseCode::Unauthorized);
}

#[test]
fn join_is_only_allowed_once() {
    let mut s = Sim::joining(cfg());
    assert!(s.e.join(None, s.now).is_err());
    s.accept();
    assert!(s.e.join(None, s.now).is_err());
    s.e.leave(None);
    s.pump();
    assert!(s.e.join(None, s.now).is_err());
    s.assert_closed(CloseCode::Leave);
}

#[test]
fn max_retries_bounds_the_attempts() {
    let mut s = Sim::attached(EngineConfig {
        max_retries: 3,
        ..cfg()
    });
    let id = s.primary();
    s.fail(id);
    let before = s.dials.len() - 1;
    for _ in 0..2 {
        s.fail_dial();
        s.advance(5_000);
    }
    s.fail_dial();
    s.advance(5_000);
    assert_eq!(s.dials.len() - before, 3);
    s.assert_closed(CloseCode::Unavailable);
}

// ---- losing an attached link ----------------------------------------------------------------

#[test]
fn a_dropped_link_is_resumed_at_once_with_the_latest_token_and_cursor() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.send(
        id,
        &SfuEvent::CallState(CallState {
            epoch: 1,
            version: 7,
            is_snapshot: true,
            ..Default::default()
        }),
    );
    s.send(
        id,
        &SfuEvent::SessionUpdate(SessionUpdate {
            resume_token: b"rotated".to_vec(),
            ..Default::default()
        }),
    );
    let lost_at = s.now;
    s.fail(id);
    s.assert_state(Reconnecting);
    assert_eq!(s.dial().at, lost_at);
    s.accept();
    let Some((_, SfuRequest::Attach(a))) = s.reqs.last() else {
        panic!("expected Attach");
    };
    let Some(AttachMode::Resume(r)) = &a.mode else {
        panic!("expected Resume");
    };
    assert_eq!(
        (r.token.as_slice(), r.epoch, r.state_version),
        (b"rotated".as_slice(), 1, 7)
    );
    assert!(s.tokens.is_empty());
}

#[test]
fn close_codes_on_an_attached_link() {
    for code in ALL_CODES {
        let mut s = Sim::attached(cfg());
        let id = s.primary();
        s.close(id, code);
        if is_terminal(code) {
            s.assert_closed(code);
            continue;
        }
        assert!(!s.is_open(id));
        assert_eq!(s.heal(1_000), Some(0), "{code:?}");
        let expected = if action_for_close_code(code) == CloseAction::RefreshToken {
            ("join", "fresh".to_string())
        } else {
            ("resume", "resume-1".to_string())
        };
        assert_eq!(s.last_attach(), expected, "{code:?}");
    }
}

#[test]
fn a_rejected_resume_becomes_a_fresh_join_and_stays_one() {
    for code in [CloseCode::ResumeExpired, CloseCode::Unauthorized] {
        let mut s = Sim::attached(cfg());
        let id = s.primary();
        s.fail(id);
        let id = s.dial().id;
        s.connect(id);
        s.close(id, code);
        s.advance(100);
        s.supply_token();
        // A transient failure must not send it back to the dead resume token.
        s.fail_dial();
        s.advance(200);
        s.supply_token();
        s.accept();
        assert_eq!(s.last_attach(), ("join", "fresh".into()));
        assert_eq!(s.tokens.len(), 2);
    }
}

#[test]
fn terminal_codes_while_reconnecting_close() {
    for code in ALL_CODES.into_iter().filter(|c| is_terminal(*c)) {
        let mut s = Sim::attached(cfg());
        let id = s.primary();
        s.fail(id);
        let id = s.dial().id;
        s.connect(id);
        s.close(id, code);
        s.assert_closed(code);
    }
}

#[test]
fn call_full_while_reconnecting_is_retried() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.fail(id);
    let id = s.dial().id;
    s.connect(id);
    s.close(id, CloseCode::CallFull);
    s.assert_state(Reconnecting);
    assert_eq!(s.heal(1_000), Some(100));
}

#[test]
fn a_reconnect_token_that_fails_or_hangs_is_requested_again() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.close(id, CloseCode::ResumeExpired);
    s.fail_token();
    s.assert_state(Reconnecting);
    s.advance(100);
    assert_eq!(s.tokens.len(), 2);
    s.advance(10_000); // Hangs until its timeout.
    s.advance(200);
    assert_eq!(s.tokens.len(), 3);
    // An answer to an earlier request is not accepted for this one.
    let stale = s.tokens[1].1;
    assert!(!s.e.supply_token(stale, b"old".to_vec(), s.now));
    assert!(!s.e.fail_token(stale, s.now));
    s.supply_token();
    s.accept();
}

#[test]
fn a_corrupt_stream_drops_the_link_and_recovers() {
    for kind in [TransportMode::Quic, TransportMode::Tcp, TransportMode::Ws] {
        let mut s = Sim::attached(EngineConfig {
            transport_mode: kind,
            ..cfg()
        });
        let id = s.primary();
        s.send_raw(id, &[0x20, 0xff, 0xff, 0xff]);
        assert!(!s.errors.is_empty(), "{kind:?}");
        assert!(!s.is_open(id));
        assert_eq!(s.heal(1_000), Some(0));
    }
}

#[test]
fn a_call_state_delta_with_no_snapshot_resyncs_from_zero() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.send(
        id,
        &SfuEvent::CallState(CallState {
            epoch: 1,
            version: 5,
            is_snapshot: false,
            ..Default::default()
        }),
    );
    s.accept();
    let Some((_, SfuRequest::Attach(a))) = s.reqs.last() else {
        panic!("expected Attach");
    };
    let Some(AttachMode::Resume(r)) = &a.mode else {
        panic!("expected Resume");
    };
    assert_eq!((r.epoch, r.state_version), (0, 0));
}

#[test]
fn published_tracks_and_subscriptions_survive_a_reconnect() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.fail(id);
    // Changed while there is no link to send them on.
    s.e.publish(vec![Track {
        track_id: 3,
        track_type: TrackType::Audio,
        ..Default::default()
    }])
    .unwrap();
    s.e.subscribe(vec![TrackSubscription {
        session_id: "bob".into(),
        track_type: TrackType::Audio,
        ..Default::default()
    }])
    .unwrap();
    s.pump();
    s.accept();
    let Some((_, SfuRequest::Attach(a))) = s
        .reqs
        .iter()
        .rfind(|(_, r)| matches!(r, SfuRequest::Attach(_)))
    else {
        panic!("expected Attach");
    };
    assert_eq!(a.active_tracks.as_ref().unwrap()[0].track_id, 3);
    assert_eq!(
        a.subscribe.as_ref().unwrap().subscriptions[0].session_id,
        "bob"
    );
}

#[test]
fn a_server_that_drops_every_session_is_backed_off() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.fail(id);
    let first = s.dials.len() - 1;
    for _ in 0..9 {
        s.wait_for_dial();
        let id = s.accept();
        s.close(id, CloseCode::Drain);
    }
    assert_eq!(
        s.dial_gaps(first),
        [0, 100, 200, 400, 800, 1_600, 3_200, 5_000]
    );
    // One stable session clears the record.
    s.heal(5_000).unwrap();
    s.advance(5_000);
    let id = s.primary();
    s.fail(id);
    assert_eq!(s.dial().at, s.now);
}

#[test]
fn suspending_the_app_for_an_hour_recovers_from_every_phase() {
    let mut attached = Sim::attached(cfg());
    attached.suspend(3_600_000);
    attached.assert_state(Attached);
    let id = attached.primary();
    attached.fail(id); // The OS reaps the socket on resume.
    assert_eq!(attached.heal(1_000), Some(0));

    let mut dialing = Sim::joining(cfg());
    dialing.suspend(3_600_000);
    assert!(dialing.heal(1_000).is_some());

    let mut handover = Sim::attached(cfg());
    handover.network_changed();
    handover.suspend(3_600_000);
    handover.assert_state(Attached);
}

#[test]
fn a_dial_that_expired_during_suspend_does_not_burn_the_fallbacks() {
    let mut s = Sim::joining(auto());
    s.suspend(3_600_000);
    assert_eq!(s.dials.len(), 1, "dialed with an expired deadline");
    s.assert_state(Reconnecting);
    s.wait_for_dial();
    assert_eq!(s.dial().kind, TransportKind::Quic);
}

// ---- static token (no provider) ---------------------------------------------------------------

#[test]
fn a_static_token_survives_transient_join_failures_and_an_expired_resume() {
    let mut s = Sim::joining(static_token());
    s.fail_dial();
    s.accept();
    assert_eq!(s.last_attach(), ("join", "jwt".into()));
    s.advance(60_000);
    let id = s.primary();
    s.close(id, CloseCode::ResumeExpired);
    s.accept();
    assert_eq!(s.last_attach(), ("join", "jwt".into()));
    assert!(s.tokens.is_empty());
}

#[test]
fn a_rejected_static_token_closes_in_every_phase() {
    let mut s = Sim::joining(static_token());
    let id = s.dial().id;
    s.connect(id);
    s.close(id, CloseCode::Unauthorized);
    s.assert_closed(CloseCode::Unauthorized);

    let mut s = Sim::attached(static_token());
    let id = s.primary();
    s.close(id, CloseCode::Unauthorized);
    s.assert_closed(CloseCode::Unauthorized);

    let mut s = Sim::attached(static_token());
    let id = s.primary();
    s.fail(id);
    let id = s.dial().id;
    s.connect(id);
    s.close(id, CloseCode::Unauthorized);
    s.assert_closed(CloseCode::Unauthorized);
}

#[test]
fn a_handover_rejected_with_a_static_token_keeps_the_old_link() {
    let mut s = Sim::attached(static_token());
    let old = s.primary();
    s.network_changed();
    let new = s.dial().id;
    s.connect(new);
    s.close(new, CloseCode::Unauthorized);
    s.assert_state(Attached);
    assert_eq!(s.primary(), old);
}

// ---- audio before Attached --------------------------------------------------------------------

const RTP: [u8; 13] = [0x80, 111, 0, 1, 0, 0, 0, 1, 0, 0, 0, 9, 1];

fn mic() -> Vec<Track> {
    vec![Track {
        track_id: 1,
        track_type: TrackType::Audio,
        ..Default::default()
    }]
}

#[test]
fn rtp_follows_an_attach_that_declares_tracks_without_waiting_for_attached() {
    for mode in [TransportMode::Quic, TransportMode::Tcp, TransportMode::Ws] {
        let mut s = Sim::new(EngineConfig {
            transport_mode: mode,
            ..cfg()
        });
        s.e.publish(mic()).unwrap();
        s.e.join(Some(b"jwt".to_vec()), s.now).unwrap();
        s.pump();
        let id = s.dial().id;
        assert!(!s.e.send_rtp(&RTP), "{mode:?}: sent before Attach");
        assert_eq!(s.e.active_media_link_id(), None);

        s.connect(id);
        s.assert_state(Connecting);
        assert_eq!(s.e.active_media_link_id(), Some(id));
        assert_eq!(s.e.encode_rtp_into(&RTP, &mut vec![]), Some(id));
        assert!(s.e.send_rtp(&RTP), "{mode:?}: not sent after Attach");
        s.pump();
        assert_eq!(s.datagrams, [id]);

        // Everything else still needs the server's answer.
        assert!(!s.e.send_rtcp(&[0x80, 201, 0, 1, 0, 0, 0, 9]));
        assert_eq!(s.e.encode_rtcp_into(&[0x80, 201], &mut vec![]), None);
        assert!(s.e.send_stats(1, false, &[], Default::default()).is_err());
        assert!(s.e.send_event("x", b"y", false).is_err());

        s.attach(id);
        s.assert_state(Attached);
        assert!(s.e.send_rtcp(&[0x80, 201, 0, 1, 0, 0, 0, 9]));
    }
}

#[test]
fn rtp_waits_for_attached_when_the_attach_declared_no_tracks() {
    let mut s = Sim::joining(cfg());
    let id = s.dial().id;
    s.connect(id);
    // Published after Attach left: the server does not know the track yet.
    s.e.publish(mic()).unwrap();
    assert!(!s.e.send_rtp(&RTP));
    assert!(!s.e.media_capable());
    s.attach(id);
    assert!(s.e.send_rtp(&RTP));
}

#[test]
fn rtp_resumes_with_the_attach_of_a_reconnect() {
    let mut s = Sim::attached(cfg());
    s.e.publish(mic()).unwrap();
    s.pump();
    s.fail(s.primary());
    assert!(!s.e.send_rtp(&RTP));
    s.wait_for_dial();
    let id = s.dial().id;
    s.connect(id);
    s.assert_state(Reconnecting);
    assert!(s.e.send_rtp(&RTP));
    s.pump();
    assert_eq!(s.datagrams, [id]);
    // A dial that dies takes the early path with it.
    s.fail(id);
    assert!(!s.e.send_rtp(&RTP));
}

// ---- handover ---------------------------------------------------------------------------------

#[test]
fn a_network_change_migrates_without_a_gap() {
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.network_changed();
    s.assert_state(Handover);
    // Media keeps flowing on the old link until the new one is attached.
    let rtp = [0x80u8, 111, 0, 1, 0, 0, 0, 1, 0, 0, 0, 9, 1];
    assert!(s.e.send_rtp(&rtp));
    s.pump();
    assert_eq!(s.datagrams, [old]);
    let new = s.accept();
    assert!(s.e.send_rtp(&rtp));
    s.pump();
    assert_eq!(s.datagrams, [old, new]);
    assert_eq!(s.last_attach(), ("resume", "resume-1".into()));
    assert!(s
        .reqs
        .iter()
        .any(|(id, r)| *id == old
            && matches!(r, SfuRequest::Close(c) if c.code == CloseCode::Replaced)));
    assert_eq!(s.open_ids(), [new]);
}

#[test]
fn a_handover_that_cannot_connect_retries_then_keeps_the_old_link() {
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    let start = s.now;
    let first = s.dials.len();
    s.network_changed();
    while s.e.state() == Handover {
        match s.dialing() {
            Some(id) => s.fail(id),
            None => {
                let wait = s.e.next_deadline_ms().unwrap() - s.now;
                s.advance(wait);
            }
        }
    }
    assert_eq!(
        s.dial_gaps(first)[..6],
        [150, 300, 600, 1_200, 1_200, 1_200]
    );
    assert!(s.now - start <= 10_000);
    s.assert_state(Attached);
    assert_eq!(s.primary(), old);
}

#[test]
fn a_handover_whose_source_dies_finishes_on_the_new_link() {
    for code in [
        CloseCode::Replaced,
        CloseCode::Drain,
        CloseCode::Unavailable,
    ] {
        let mut s = Sim::attached(cfg());
        let old = s.primary();
        s.network_changed();
        s.close(old, code);
        s.assert_state(Handover);
        s.accept();
        assert_eq!(s.last_attach(), ("resume", "resume-1".into()));
    }
}

#[test]
fn a_handover_that_loses_both_links_falls_back_to_reconnecting() {
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.network_changed();
    s.fail(old);
    s.assert_state(Handover);
    s.advance(10_000);
    s.assert_state(Reconnecting);
    assert_eq!(s.heal(1_000), Some(0));
}

#[test]
fn a_terminal_code_on_the_source_ends_a_handover() {
    for code in ALL_CODES
        .into_iter()
        .filter(|c| is_terminal(*c) && *c != CloseCode::Replaced)
    {
        let mut s = Sim::attached(cfg());
        let old = s.primary();
        s.network_changed();
        s.close(old, code);
        s.assert_closed(code);
    }
}

#[test]
fn a_terminal_code_on_the_new_link_only_matters_if_the_source_is_gone() {
    for source_lost in [false, true] {
        let mut s = Sim::attached(cfg());
        let old = s.primary();
        s.network_changed();
        let new = s.dial().id;
        s.connect(new);
        if source_lost {
            s.fail(old);
        }
        s.close(new, CloseCode::Forbidden);
        if source_lost {
            s.assert_closed(CloseCode::Forbidden);
        } else {
            s.assert_state(Attached);
            assert_eq!(s.primary(), old);
        }
    }
}

#[test]
fn a_handover_with_a_dead_resume_token_joins_afresh() {
    for code in [CloseCode::ResumeExpired, CloseCode::Unauthorized] {
        let mut s = Sim::attached(cfg());
        s.network_changed();
        let new = s.dial().id;
        s.connect(new);
        s.close(new, code);
        s.advance(150);
        s.supply_token();
        s.accept();
        assert_eq!(s.last_attach(), ("join", "fresh".into()));
    }
}

#[test]
fn a_handover_whose_token_cannot_be_refreshed_keeps_the_old_link() {
    // Fetch fails.
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.network_changed();
    let new = s.dial().id;
    s.connect(new);
    s.close(new, CloseCode::ResumeExpired);
    s.advance(150);
    s.fail_token();
    s.assert_state(Attached);
    assert_eq!(s.primary(), old);

    // Fresh token is rejected too.
    s.network_changed();
    for _ in 0..2 {
        let new = s.dialing().unwrap();
        s.connect(new);
        s.close(new, CloseCode::Unauthorized);
        if s.e.state() == Handover {
            s.advance(150);
            s.supply_token();
        }
    }
    s.assert_state(Attached);
    assert_eq!(s.primary(), old);
}

#[test]
fn a_new_network_change_restarts_a_client_handover() {
    let mut s = Sim::attached(cfg());
    s.network_changed();
    let first = s.dial().id;
    s.advance(9_000);
    s.network_changed();
    assert!(!s.is_open(first), "still dialing on the old network");
    assert_eq!(s.dial().at, s.now);
    // The deadline starts over too.
    s.advance(9_000);
    s.assert_state(Handover);
    s.accept();
}

#[test]
fn a_burst_of_network_changes_costs_one_redial() {
    let mut s = Sim::attached(cfg());
    let before = s.dials.len();
    for _ in 0..20 {
        s.network_changed();
        s.advance(5);
    }
    s.advance(1_000);
    assert_eq!(s.dials.len() - before, 2);
    assert_eq!(s.dial_gaps(before), [200]);
}

#[test]
fn a_redial_is_skipped_if_the_young_dial_makes_it() {
    let mut s = Sim::attached(cfg());
    s.network_changed();
    s.advance(50);
    s.network_changed();
    let dials = s.dials.len();
    s.accept();
    s.advance(1_000);
    assert_eq!(s.dials.len(), dials);
}

#[test]
fn a_network_change_between_handover_retries_retries_now() {
    let mut s = Sim::attached(cfg());
    s.network_changed();
    s.fail_dial();
    assert!(s.dialing().is_none());
    s.advance(10);
    s.network_changed();
    assert_eq!(s.dial().at, s.now);
    s.accept();
}

// ---- server migrate ------------------------------------------------------------------------------

#[test]
fn migrate_moves_to_the_target_with_its_token() {
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.migrate(old, URL_B, b"mig", 3_000);
    assert_eq!(s.dial().url, URL_B);
    s.accept();
    assert_eq!(s.last_attach(), ("resume", "mig".into()));
    assert_eq!(s.e.active_url(), URL_B);
}

#[test]
fn migrate_to_a_forbidden_target_is_refused() {
    for (url, error) in [
        (OTHER_HOST, "migrate_host_denied"),
        ("ws://sfu-a.example/signal/v2", "invalid_migrate_url"),
        ("not a url", "invalid_migrate_url"),
    ] {
        let mut s = Sim::attached(cfg());
        let old = s.primary();
        s.migrate(old, url, b"mig", 3_000);
        assert_eq!(s.errors, [error]);
        s.assert_state(Attached);
        assert_eq!(s.open_ids(), [old]);
    }
}

#[test]
fn a_migrate_deadline_holds_through_network_changes_and_is_capped() {
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.migrate(old, URL_B, b"mig", 3_000);
    s.advance(2_000);
    s.network_changed();
    assert_eq!(s.dial().url, URL_B, "keeps the server's target");
    s.advance(999);
    s.assert_state(Handover);
    s.advance(1);
    s.assert_state(Attached);

    s.migrate(old, URL_B, b"mig", u32::MAX);
    s.advance(29_999);
    s.assert_state(Handover);
    s.advance(1);
    s.assert_state(Attached);
}

#[test]
fn a_newer_migrate_replaces_the_one_in_progress() {
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.migrate(old, URL_B, b"m1", 3_000);
    let first = s.dial().id;
    s.migrate(old, "sfu-a.example:445", b"m2", 3_000);
    assert!(!s.is_open(first));
    s.accept();
    assert_eq!(s.e.active_url(), "sfu-a.example:445");
    assert_eq!(s.last_attach(), ("resume", "m2".into()));
}

#[test]
fn a_dead_migration_target_falls_back_to_the_entrypoint() {
    let mut s = Sim::attached(EngineConfig {
        allow_cross_host_migrate: true,
        ..cfg()
    });
    let old = s.primary();
    s.migrate(old, OTHER_HOST, b"mig", 3_000);
    s.accept();
    s.advance(60_000);
    let first = s.dials.len();
    let id = s.primary();
    s.fail(id);
    for _ in 0..4 {
        s.wait_for_dial();
        s.fail_dial();
    }
    let urls: Vec<_> = s.dials[first..].iter().map(|d| d.url.as_str()).collect();
    assert_eq!(urls, [OTHER_HOST, OTHER_HOST, URL, OTHER_HOST]);
}

// ---- overlap (draining link) ------------------------------------------------------------------------

fn overlapping() -> (Sim, u32, u32) {
    let mut s = Sim::attached(EngineConfig {
        handover_overlap_ms: 200,
        ..cfg()
    });
    let old = s.primary();
    s.network_changed();
    let new = s.accept();
    assert_eq!(s.open_ids(), [old, new]);
    (s, old, new)
}

#[test]
fn the_old_link_drains_for_the_overlap_and_no_longer() {
    let (mut s, old, new) = overlapping();
    s.advance(199);
    assert!(s.is_open(old));
    s.advance(1);
    assert_eq!(s.open_ids(), [new]);

    // Three packets on the new link end it early, once the minimum has passed.
    let (mut s, old, new) = overlapping();
    let rtp = [0u8, 0x80, 111, 0, 1, 0, 0, 0, 1, 0, 0, 0, 9, 1];
    for _ in 0..3 {
        s.e.classify_datagram(new, &rtp);
        s.pump();
    }
    s.advance(39);
    assert!(s.is_open(old));
    s.advance(1);
    assert_eq!(s.open_ids(), [new]);
}

#[test]
fn losing_the_draining_link_is_harmless() {
    let (mut s, old, new) = overlapping();
    s.fail(old);
    s.assert_state(Attached);
    assert_eq!(s.open_ids(), [new]);

    let (mut s, old, new) = overlapping();
    s.close(old, CloseCode::Kicked);
    s.assert_state(Attached);
    assert_eq!(s.open_ids(), [new]);
}

#[test]
fn a_second_handover_during_the_overlap_retires_the_oldest_link() {
    let (mut s, old, mid) = overlapping();
    s.network_changed();
    let new = s.accept();
    assert!(!s.is_open(old));
    assert_eq!(s.open_ids(), [mid, new]);
}

#[test]
fn leaving_during_the_overlap_closes_both_links() {
    let (mut s, _, _) = overlapping();
    s.e.leave(None);
    s.pump();
    s.assert_closed(CloseCode::Leave);
}

// ---- network paths --------------------------------------------------------------------------------------

#[test]
fn the_first_path_is_a_baseline_and_repeats_are_free() {
    let mut s = Sim::attached(cfg());
    for _ in 0..5 {
        s.path(true, "wifi");
    }
    s.assert_state(Attached);
    s.path(true, "cell");
    s.assert_state(Handover);
}

#[test]
fn a_network_change_while_waiting_to_reconnect_retries_now_with_a_fresh_backoff() {
    let mut s = Sim::attached(cfg());
    s.path(true, "wifi");
    let id = s.primary();
    s.fail(id);
    for _ in 0..8 {
        s.fail_dial();
        s.advance(5_000);
    }
    s.fail_dial(); // Next attempt is 5 s away.
    s.path(true, "cell");
    assert_eq!(s.dial().at, s.now);
    let at = s.dials.len() - 1;
    s.fail_dial();
    s.advance(100);
    s.fail_dial();
    s.advance(200);
    assert_eq!(s.dial_gaps(at), [100, 200]);
}

#[test]
fn a_network_change_redials_joins_and_reconnects_in_flight() {
    // Joining.
    let mut s = Sim::joining(cfg());
    let first = s.dial().id;
    s.advance(1_000);
    s.network_changed();
    assert!(!s.is_open(first));
    assert_eq!(s.dial().at, s.now);
    s.accept();
    assert_eq!(s.last_attach(), ("join", "jwt".into()));

    // Reconnecting, connected but waiting for `Attached` on the dead path.
    s.advance(60_000);
    let id = s.primary();
    s.fail(id);
    let first = s.dial().id;
    s.connect(first);
    s.advance(1_000);
    s.network_changed();
    assert!(!s.is_open(first));
    s.accept();
    assert_eq!(s.last_attach().0, "resume");
}

#[test]
fn network_changes_do_not_spend_retries() {
    let mut s = Sim::attached(EngineConfig {
        max_retries: 2,
        ..cfg()
    });
    let id = s.primary();
    s.fail(id);
    for _ in 0..20 {
        s.advance(1_000);
        s.network_changed();
    }
    s.assert_state(Reconnecting);
    s.accept();
}

#[test]
fn a_network_change_does_not_ask_for_a_second_token() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.close(id, CloseCode::ResumeExpired);
    assert_eq!(s.tokens.len(), 1);
    s.network_changed();
    assert_eq!(s.tokens.len(), 1);
    s.supply_token();
    s.accept();
}

#[test]
fn offline_reconnects_probe_slowly_and_resume_the_moment_the_network_returns() {
    let mut s = Sim::attached(EngineConfig {
        max_retries: 2,
        ..cfg()
    });
    s.path(true, "wifi");
    s.path(false, "wifi");
    let id = s.primary();
    s.fail(id);
    let first = s.dials.len();
    for _ in 0..10 {
        s.advance(15_000);
        s.fail_dial();
    }
    assert_eq!(s.dials.len() - first, 10);
    assert!(s.dial_gaps(first).iter().all(|g| *g == 15_000));
    s.assert_state(Reconnecting); // Ten failures, none counted against `max_retries`.
    s.advance(3_000);
    s.path(true, "wifi");
    assert_eq!(s.dial().at, s.now);
    s.accept();
}

#[test]
fn going_offline_mid_backoff_slows_down_to_the_probe_rate() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.fail(id);
    s.fail_dial();
    let before = s.dials.len();
    s.path(false, "");
    s.advance(14_999);
    assert_eq!(s.dials.len(), before);
    s.advance(1);
    assert_eq!(s.dials.len(), before + 1);
}

#[test]
fn a_wrong_offline_report_does_not_strand_the_call() {
    let mut s = Sim::new(cfg());
    s.path(false, "");
    s.e.join(Some(b"jwt".to_vec()), s.now).unwrap();
    s.pump();
    s.accept(); // Joining is attempted regardless.
    s.advance(60_000);
    let id = s.primary();
    s.fail(id);
    assert_eq!(s.heal(60_000), Some(15_000));
}

#[test]
fn an_attached_link_is_lost_after_five_silent_offline_seconds() {
    let mut s = Sim::attached(cfg());
    s.path(true, "wifi");
    s.path(false, "wifi");
    s.advance(4_999);
    s.assert_state(Attached);
    s.advance(1);
    s.assert_state(Reconnecting);
}

#[test]
fn traffic_keeps_a_link_the_os_calls_offline() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.path(false, "");
    let rtcp = [1u8, 0x80, 200, 0, 1, 0, 0, 0, 1];
    for _ in 0..10 {
        s.advance(4_000);
        s.e.classify_datagram(id, &rtcp);
        s.pump();
    }
    s.assert_state(Attached);
    s.advance(10_000); // Then it goes quiet.
    s.assert_state(Reconnecting);
}

#[test]
fn a_short_outage_migrates_instead_of_dropping() {
    let mut s = Sim::attached(cfg());
    s.path(true, "wifi");
    s.path(false, "wifi");
    s.advance(3_000);
    s.path(true, "wifi");
    s.assert_state(Handover);
    s.accept();
    assert!(!s.transitions.contains(&(Attached, Reconnecting)));
}

#[test]
fn an_offline_report_for_a_previous_network_is_ignored() {
    let mut s = Sim::attached(cfg());
    s.path(true, "wifi");
    s.path(true, "cell");
    s.accept();
    s.path(false, "wifi");
    s.advance(60_000);
    s.assert_state(Attached);
}

#[test]
fn an_address_change_on_the_same_network_migrates() {
    let mut s = Sim::attached(cfg());
    s.e.network_path(true, "wifi", Some("en0,10.0.0.2"), s.now);
    s.e.network_path(true, "wifi", Some("en0,10.0.0.2,2001:db8::1"), s.now);
    s.pump();
    s.assert_state(Attached); // Gained one.
    s.e.network_path(true, "wifi", Some("en0,10.0.0.9,2001:db8::1"), s.now);
    s.pump();
    s.assert_state(Handover); // Lost one.
}

// ---- link viability ---------------------------------------------------------------------------------------

#[test]
fn an_unviable_link_is_lost_only_if_it_stays_silent() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.viable(id, false);
    s.advance(4_000);
    s.viable(id, false); // A repeat does not extend the grace period.
    s.advance(999);
    s.assert_state(Attached);
    s.advance(1);
    s.assert_state(Reconnecting);
    assert!(!s.is_open(id));

    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.viable(id, false);
    s.advance(4_000);
    s.viable(id, true);
    s.advance(60_000);
    s.assert_state(Attached);
}

#[test]
fn an_unviable_dial_moves_on_to_the_next_transport() {
    let mut s = Sim::joining(EngineConfig {
        transport_mode: TransportMode::Quic,
        ..cfg()
    });
    let id = s.dial().id;
    s.viable(id, false);
    s.advance(5_000);
    assert!(!s.is_open(id));
    s.assert_state(Reconnecting);
}

#[test]
fn an_unviable_source_does_not_disturb_the_handover() {
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.viable(old, false);
    s.network_changed();
    s.advance(5_000);
    assert!(!s.is_open(old));
    s.assert_state(Handover);
    s.accept();
}

// ---- late and duplicate callbacks ----------------------------------------------------------------------------

#[test]
fn callbacks_for_links_that_are_gone_are_ignored() {
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.fail(old);
    let new = s.accept();
    let (reqs, dials) = (s.reqs.len(), s.dials.len());
    for id in [old, 0, 9_999] {
        s.e.on_link_connected(id, s.now);
        s.e.on_link_failed(id, CloseCode::Kicked, s.now);
        s.e.on_link_viability(id, false, s.now);
        s.e.on_link_stream_bytes(id, &[1, 2, 3], s.now);
        s.e.on_link_message(id, &[0x20], s.now);
        s.e.on_link_uni_frame(id, &[0x25, 1], s.now);
        s.e.classify_datagram(id, &[0, 0x80]);
        s.pump();
    }
    s.advance(60_000);
    assert_eq!((s.reqs.len(), s.dials.len()), (reqs, dials));
    assert_eq!(s.open_ids(), [new]);
}

#[test]
fn a_duplicate_connected_or_attached_changes_nothing() {
    let mut s = Sim::joining(cfg());
    let id = s.dial().id;
    s.connect(id);
    s.connect(id);
    assert_eq!(s.reqs.len(), 1);
    s.attach(id);
    s.attach(id);
    s.connect(id);
    assert_eq!((s.reqs.len(), s.attached.len()), (1, 1));
}

// ---- desired state and staging across attaches ---------------------------------------------------

#[test]
fn state_changed_while_attaching_is_sent_right_after() {
    let mut s = Sim::joining(cfg());
    let id = s.dial().id;
    s.connect(id);
    s.e.publish(vec![Track {
        track_id: 3,
        track_type: TrackType::Audio,
        ..Default::default()
    }])
    .unwrap();
    s.e.subscribe(vec![TrackSubscription {
        participant_id: 9,
        track_id: 1,
        ..Default::default()
    }])
    .unwrap();
    s.pump();
    assert_eq!(s.reqs.len(), 1, "nothing but Attach before it is attached");
    s.attach(id);
    let sent: Vec<_> = s.reqs[1..].iter().map(|(_, r)| r).collect();
    assert!(
        matches!(sent[..], [SfuRequest::Publish(_), SfuRequest::Subscribe(_)]),
        "{sent:?}"
    );
}

#[test]
fn call_state_from_another_epoch_before_attached_forces_a_resync() {
    let mut s = Sim::attached(cfg());
    s.network_changed();
    let new = s.dial().id;
    s.connect(new);
    s.send(
        new,
        &SfuEvent::CallState(CallState {
            epoch: 77,
            version: 1,
            is_snapshot: true,
            ..Default::default()
        }),
    );
    s.attach(new);
    s.assert_state(Reconnecting);
    assert_eq!(s.heal(1_000), Some(0));
}

#[test]
fn a_resync_during_a_handover_drops_both_links_and_the_token_request() {
    // Candidate dialing.
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.network_changed();
    let bad_delta = SfuEvent::CallState(CallState {
        epoch: 1,
        version: 5,
        ..Default::default()
    });
    s.send(old, &bad_delta);
    s.assert_state(Reconnecting);
    assert_eq!(s.open_ids().len(), 1);
    assert_eq!(s.heal(1_000), Some(0));

    // Candidate waiting for a token.
    let mut s = Sim::attached(cfg());
    let old = s.primary();
    s.network_changed();
    let new = s.dial().id;
    s.connect(new);
    s.close(new, CloseCode::ResumeExpired);
    let (_, req) = s.tokens[0];
    s.send(old, &bad_delta);
    s.assert_state(Reconnecting);
    assert!(!s.e.supply_token(req, b"fresh".to_vec(), s.now));
}

#[test]
fn a_migration_target_that_refuses_a_fresh_join_sends_the_client_back_to_the_entrypoint() {
    let mut s = Sim::attached(EngineConfig {
        allow_cross_host_migrate: true,
        ..cfg()
    });
    let id = s.primary();
    s.migrate(id, OTHER_HOST, b"mig", 3_000);
    s.accept();
    s.advance(60_000);
    let id = s.primary();
    s.fail(id);
    // It refuses the resume, then the fresh join too.
    for _ in 0..2 {
        let id = s.dialing().unwrap();
        s.connect(id);
        s.close(id, CloseCode::Unauthorized);
        s.wait_for_dial();
    }
    assert_eq!(s.dial().url, URL, "back to the entrypoint");
    s.accept();
}

#[test]
fn any_kind_of_inbound_traffic_keeps_an_unviable_link() {
    type Feed = fn(&mut Sim, u32);
    let feeds: [(&str, Feed); 3] = [
        ("datagram", |s, id| {
            s.e.classify_datagram(id, &[0, 0x80]);
        }),
        ("uni stream", |s, id| {
            s.e.on_link_uni_frame(id, &[0x25, 1], s.now)
        }),
        ("reliable event", |s, id| {
            s.send(
                id,
                &SfuEvent::CustomEvent(CustomEvent {
                    name: "x".into(),
                    data: vec![],
                }),
            )
        }),
    ];
    for (name, feed) in feeds {
        let mut s = Sim::attached(cfg());
        let id = s.primary();
        s.viable(id, false);
        for _ in 0..5 {
            s.advance(4_000);
            feed(&mut s, id);
            s.pump();
        }
        assert_eq!((s.primary(), s.e.state()), (id, Attached), "{name}");
        s.advance(11_000);
        assert!(!s.open_ids().contains(&id), "{name}: silent, so lost");
    }
}

// ---- what an Attach carries ----------------------------------------------------------------------

fn last_attach_request(s: &Sim) -> &Attach {
    s.reqs
        .iter()
        .rev()
        .find_map(|(_, r)| match r {
            SfuRequest::Attach(a) => Some(a),
            _ => None,
        })
        .expect("an Attach")
}

/// `(epoch, state_version)` of the last Attach, which must be a Resume.
fn resume_cursor(s: &Sim) -> (u32, u32) {
    match &last_attach_request(s).mode {
        Some(AttachMode::Resume(r)) => (r.epoch, r.state_version),
        other => panic!("expected Resume, got {other:?}"),
    }
}

fn call_state(epoch: u32, version: u32, is_snapshot: bool) -> SfuEvent {
    SfuEvent::CallState(CallState {
        epoch,
        version,
        is_snapshot,
        ..Default::default()
    })
}

#[test]
fn a_resume_continues_from_the_last_good_call_state() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.send(id, &call_state(1, 4, true));
    s.send(id, &call_state(1, 5, false));
    s.fail(id);
    let id = s.accept();
    assert_eq!(resume_cursor(&s), (1, 5));
    // A delta from another epoch makes the state useless, snapshot or not.
    s.send(id, &call_state(2, 1, false));
    s.accept();
    assert_eq!(resume_cursor(&s), (0, 0));
}

#[test]
fn unpublishing_everything_survives_a_reconnect() {
    let mut s = Sim::attached(cfg());
    let id = s.primary();
    s.fail(id);
    let id = s.accept();
    assert!(
        last_attach_request(&s).active_tracks.is_none(),
        "never published"
    );
    let audio = Track {
        track_id: 3,
        track_type: TrackType::Audio,
        ..Default::default()
    };
    s.e.publish(vec![audio]).unwrap();
    s.e.publish(vec![]).unwrap();
    s.pump();
    s.fail(id);
    s.accept();
    assert_eq!(
        last_attach_request(&s).active_tracks.as_deref(),
        Some(&[][..])
    );
}

#[test]
fn more_call_state_than_can_be_staged_before_attached_forces_a_resync() {
    for (chunks, resync) in [(256, false), (257, true)] {
        let mut s = Sim::joining(cfg());
        let id = s.dial().id;
        s.connect(id);
        for i in 0..chunks {
            s.send(
                id,
                &SfuEvent::CallState(CallState {
                    epoch: 1,
                    version: 1,
                    is_snapshot: true,
                    chunk_index: i,
                    more_chunks: i + 1 < chunks,
                    ..Default::default()
                }),
            );
        }
        s.attach(id);
        assert_eq!(!s.is_open(id), resync, "{chunks} chunks");
    }
}

#[test]
fn everything_received_before_attached_is_applied_in_order() {
    let mut s = Sim::joining(cfg());
    let id = s.dial().id;
    s.connect(id);
    s.e.publish(vec![Track {
        track_id: 3,
        track_type: TrackType::Audio,
        ..Default::default()
    }])
    .unwrap();
    s.send(id, &call_state(1, 1, true));
    s.send(id, &call_state(1, 2, false));
    s.send(id, &call_state(1, 3, false));
    s.attach(id);
    assert!(
        matches!(s.reqs.last(), Some((_, SfuRequest::Publish(_)))),
        "the publish made meanwhile still goes out"
    );

    // The next resume asks for what comes after the last one.
    s.fail(id);
    let id = s.dialing().unwrap();
    s.connect(id);
    assert_eq!(resume_cursor(&s), (1, 3));
}

// ---- answers that arrive exactly at the deadline -------------------------------------------------

#[test]
fn a_link_that_connects_or_fails_at_its_deadline_is_too_late() {
    let at = 1_000 + cfg().attach_timeout_ms;
    let mut s = Sim::joining(cfg());
    let id = s.dial().id;
    s.e.on_link_connected(id, at);
    s.now = at;
    s.pump();
    assert!(s.reqs.is_empty(), "no Attach");
    s.assert_state(Reconnecting);

    let mut s = Sim::joining(auto());
    let id = s.dial().id;
    s.e.on_link_failed(id, CloseCode::Unavailable, at);
    s.now = at;
    s.pump();
    s.assert_state(Reconnecting);
}

// ---- state that must not leak from one attempt or session into the next --------------------------

/// A handover waiting for a fresh token, and the ID of that request.
fn handover_waiting_for_token() -> (Sim, u64) {
    let mut s = Sim::attached(cfg());
    s.network_changed();
    let id = s.dial().id;
    s.connect(id);
    s.close(id, CloseCode::ResumeExpired);
    let (_, req) = *s.tokens.last().unwrap();
    (s, req)
}

#[test]
fn a_token_for_a_handover_that_ended_is_never_used() {
    let refused = |mut s: Sim, req: u64, how: &str| {
        let dials = s.dials.len();
        assert!(!s.e.supply_token(req, b"late".to_vec(), s.now), "{how}");
        s.pump();
        assert_eq!(s.dials.len(), dials, "{how}");
    };

    // Superseded by a migration.
    let (mut s, req) = handover_waiting_for_token();
    let id = s.primary();
    s.migrate(id, URL_B, b"mig", 3_000);
    refused(s, req, "superseded");

    // Timed out; the next handover is already dialing.
    let (mut s, req) = handover_waiting_for_token();
    s.advance(10_000);
    s.assert_state(Attached);
    s.network_changed();
    refused(s, req, "aborted");

    // Dropped by a resync; the next handover is already dialing.
    let (mut s, req) = handover_waiting_for_token();
    let id = s.primary();
    s.send(id, &call_state(2, 1, false));
    s.wait_for_dial();
    s.accept();
    s.network_changed();
    refused(s, req, "resynced");
}

#[test]
fn a_session_without_a_resume_token_is_joined_afresh() {
    for handover in [false, true] {
        let mut s = Sim::joining(cfg());
        let id = s.dial().id;
        s.connect(id);
        s.attach_with(id, "sess", vec![]);
        s.assert_state(Attached);
        if handover {
            s.network_changed();
        } else {
            s.fail(id);
        }
        s.supply_token();
        let id = s.dialing().unwrap();
        s.connect(id);
        assert_eq!(s.last_attach().0, "join", "handover {handover}");
    }
}

fn snapshot_with_bob(epoch: u32, participant_id: u32) -> SfuEvent {
    SfuEvent::CallState(CallState {
        epoch,
        version: 1,
        is_snapshot: true,
        participants: vec![Participant {
            participant_id,
            user_id: "bob".into(),
            session_id: "bob-session".into(),
            ..Default::default()
        }],
        ..Default::default()
    })
}

/// Participant IDs only mean something within an epoch and session.
#[test]
fn subscriptions_follow_a_participant_whose_id_changed_across_a_reconnect() {
    for (epoch, session) in [(1, "other"), (2, "sess"), (2, "other")] {
        let mut s = Sim::attached(cfg());
        let id = s.primary();
        s.send(id, &snapshot_with_bob(1, 9));
        s.e.subscribe(vec![TrackSubscription {
            participant_id: 9,
            track_id: 1,
            ..Default::default()
        }])
        .unwrap();
        s.pump();
        s.fail(id);

        let id = s.dialing().unwrap();
        s.connect(id);
        let sent = s.reqs.len();
        s.epoch = epoch;
        s.attach_as(id, session);
        let context = format!("epoch {epoch}, session {session}");
        assert_eq!(
            s.reqs.len(),
            sent,
            "{context}: nothing until bob is known again"
        );

        s.send(id, &snapshot_with_bob(epoch, 4));
        let Some((_, SfuRequest::Subscribe(sub))) = s.reqs.last() else {
            panic!("{context}: expected Subscribe");
        };
        assert_eq!(sub.subscriptions[0].participant_id, 4, "{context}");
    }
}
