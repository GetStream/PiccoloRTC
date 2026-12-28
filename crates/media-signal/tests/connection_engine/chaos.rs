//! Long random input sequences. A failure prints its seed; rerun it alone with
//! `CHAOS_SEED=<seed> cargo test -p media-signal --test connection_engine chaos`.

use media_signal::*;

use crate::sim::*;

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<T: Copy>(&mut self, of: &[T]) -> Option<T> {
        (!of.is_empty()).then(|| of[self.below(of.len() as u64) as usize])
    }
}

fn step(s: &mut Sim, r: &mut Rng) {
    let open = s.open_ids();
    match r.below(100) {
        0..=24 => {
            if let Some(id) = s.dialing() {
                if s.is_connected(id) {
                    s.attach_as(id, r.pick(&["sess", "other"]).unwrap());
                } else {
                    s.connect(id);
                }
            }
        }
        25..=34 => {
            if let Some(id) = r.pick(&open) {
                s.fail(id);
            }
        }
        35..=54 => {
            let ms = r.below(400);
            s.advance(ms);
        }
        55..=62 => {
            let ms = r.below(12_000);
            s.advance(ms);
        }
        63 => {
            let ms = r.below(3_600_000);
            s.suspend(ms);
        }
        64..=68 => s.network_changed(),
        69..=76 => {
            let online = r.below(3) > 0;
            s.path(online, r.pick(&["", "wifi", "cell"]).unwrap());
        }
        77..=79 => {
            if let Some(id) = r.pick(&open) {
                s.viable(id, r.below(2) == 0);
            }
        }
        80..=84 => {
            if let Some(id) = r.pick(&open) {
                let codes = [
                    CloseCode::Drain,
                    CloseCode::Unavailable,
                    CloseCode::ResumeExpired,
                    CloseCode::Unauthorized,
                    CloseCode::CallFull,
                ];
                s.close(id, r.pick(&codes).unwrap());
            }
        }
        85..=88 => {
            if let Some(id) = r.pick(&open) {
                let url = r.pick(&[URL, URL_B, OTHER_HOST, ""]).unwrap();
                s.migrate(id, url, b"mig", r.below(5_000) as u32);
            }
        }
        89..=94 => {
            if let Some((_, req)) = s.tokens.last().copied() {
                s.e.supply_token(req, b"fresh".to_vec(), s.now);
                s.pump();
            }
        }
        95 => {
            // A join with no token at all is allowed to end the call, so only fail later ones.
            if !s.attached.is_empty() && !s.tokens.is_empty() {
                s.fail_token();
            }
        }
        96..=97 => {
            if let Some(id) = r.pick(&open) {
                let junk: Vec<u8> = (0..1 + r.below(20)).map(|_| r.next() as u8).collect();
                s.send_raw(id, &junk);
            }
        }
        _ => {
            // Callbacks for links that may be long gone.
            let id = r.below(1 + s.dials.len() as u64 * 2) as u32;
            if !open.contains(&id) {
                s.fail(id);
                s.e.on_link_connected(id, s.now);
                s.viable(id, false);
            }
        }
    }
}

fn run(seed: u64) -> bool {
    let mut r = Rng(seed);
    let mode = r
        .pick(&[
            TransportMode::Auto,
            TransportMode::Quic,
            TransportMode::Tcp,
            TransportMode::Ws,
        ])
        .unwrap();
    let mut s = Sim::joining(EngineConfig {
        transport_mode: mode,
        has_token_provider: r.below(4) > 0,
        allow_cross_host_migrate: r.below(2) == 0,
        handover_overlap_ms: r.pick(&[0, 200]).unwrap(),
        ..cfg()
    });
    for _ in 0..200 {
        step(&mut s, &mut r);
    }
    if s.e.state() == ClientState::Closed {
        return false; // Random bytes can spell a terminal close, and tokens can be refused.
    }
    s.path(true, "wifi");
    assert!(
        s.heal(30_000).is_some(),
        "did not recover from {:?}",
        s.e.state()
    );
    true
}

#[test]
fn random_histories_keep_every_invariant_and_always_recover() {
    if let Some(seed) = std::env::var("CHAOS_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        run(seed);
        return;
    }
    let runs = 5_000;
    let mut recovered = 0;
    for seed in 0..runs {
        match std::panic::catch_unwind(|| run(seed)) {
            Ok(ok) => recovered += u64::from(ok),
            Err(_) => panic!("chaos failed; rerun with CHAOS_SEED={seed}"),
        }
    }
    // Guard against a mix of steps that ends most calls early and tests nothing.
    assert!(recovered * 2 > runs, "only {recovered}/{runs} stayed open");
}
