//! Network-path and link-health policy shared by the sans-IO [`crate::engine::SignalEngine`]
//! (iOS) and the async [`crate::client::Client`] (Android, native).
//!
//! Hosts forward raw OS signals and make no decisions. This module decides what counts as a
//! network change, how long a silent link may stay unviable, and how fast to reconnect to a
//! server that accepts an attach and then drops it.

use alloc::vec::Vec;

/// An in-flight dial younger than this is not restarted by a network change until it reaches
/// this age, so a burst of path updates costs one restart instead of one per update.
pub const REDIAL_DEBOUNCE_MS: u64 = 200;
/// How long an attached link may stay unviable, or the device offline, with nothing received
/// before the link counts as lost.
pub const LINK_GRACE_MS: u64 = 5_000;
/// Reconnect cadence while the OS reports no network. Not zero attempts: a wrong offline
/// report (VPNs, loopback SFUs) must not strand the call.
pub const OFFLINE_PROBE_MS: u64 = 15_000;
/// A session that ends sooner than this after attaching counts as short-lived.
pub const SHORT_SESSION_MS: u64 = 5_000;

const MAX_ADDRESSES: usize = 64;

/// What a path update means for the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathChange {
    /// Nothing the connection depends on changed.
    Unchanged,
    /// The device just lost its network.
    Offline,
    /// Sockets may be bound to a path that is gone: migrate or redial.
    Changed,
}

/// Turns raw path updates into [`PathChange`]s.
#[derive(Debug, Default)]
pub struct NetworkMonitor {
    seen: bool,
    offline: bool,
    network: u64,
    addresses: Vec<u64>,
}

impl NetworkMonitor {
    pub fn new() -> Self {
        Self::default()
    }

    /// `true` only while the OS reports no network. Unknown counts as online.
    pub fn is_offline(&self) -> bool {
        self.offline
    }

    /// Record the current path.
    ///
    /// - `network` identifies the default network (interface names, or an OS network ID).
    /// - `addresses` is a comma-separated set of the network's addresses and interface names,
    ///   or `None` when the host does not know them. Link-local and loopback are ignored.
    ///
    /// The first path is a baseline, not a change. After that a change is: coming back online,
    /// a different network, or the same network losing an address. An added address is not.
    /// An offline report naming a network other than the current one is stale and ignored.
    pub fn update(&mut self, online: bool, network: &str, addresses: Option<&str>) -> PathChange {
        let id = fnv1a(network);
        if !online {
            if self.offline || (self.seen && !network.is_empty() && id != self.network) {
                return PathChange::Unchanged;
            }
            self.seen = true;
            self.offline = true;
            return PathChange::Offline;
        }
        let baseline = !self.seen;
        let restored = self.offline;
        let switched = id != self.network;
        self.seen = true;
        self.offline = false;
        self.network = id;
        let mut lost_address = false;
        if switched || restored {
            self.addresses.clear();
        }
        if let Some(list) = addresses {
            let now: Vec<u64> = list
                .split(',')
                .filter(|a| is_routable(a))
                .take(MAX_ADDRESSES)
                .map(fnv1a)
                .collect();
            lost_address = self.addresses.iter().any(|a| !now.contains(a));
            self.addresses = now;
        }
        if !baseline && (restored || switched || lost_address) {
            PathChange::Changed
        } else {
            PathChange::Unchanged
        }
    }
}

fn is_routable(addr: &str) -> bool {
    !(addr.is_empty()
        || addr == "::1"
        || addr
            .as_bytes()
            .get(..4)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"fe80"))
        || addr.starts_with("127.")
        || addr.starts_with("169.254."))
}

fn fnv1a(s: &str) -> u64 {
    s.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ b as u64).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Apply equal jitter in `[base_ms - base_ms / 4, base_ms]` using SplitMix64.
/// Returns `base_ms` unchanged when `*seed == 0` (deterministic tests) or `base_ms < 4`.
pub fn jitter_backoff_ms(base_ms: u64, seed: &mut u64) -> u64 {
    if *seed == 0 || base_ms < 4 {
        return base_ms;
    }
    *seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *seed;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    let span = base_ms / 4 + 1;
    base_ms.saturating_sub(z % span)
}

/// Backs off when sessions keep dying right after they attach. Without it a server that accepts
/// and then drops the client is redialed in a tight loop, because attaching resets the backoff.
#[derive(Debug, Default)]
pub struct FlapGuard {
    attached_at_ms: Option<u64>,
    short_lived: u32,
}

impl FlapGuard {
    pub fn on_attached(&mut self, now_ms: u64) {
        self.attached_at_ms = Some(now_ms);
    }

    /// The network explains the losses so far; do not hold them against the server.
    pub fn on_network_changed(&mut self) {
        self.short_lived = 0;
    }

    /// Delay before the first reconnect attempt: zero for the first short-lived session in a
    /// row, then `base_ms` doubling up to `max_ms`.
    pub fn on_lost(&mut self, now_ms: u64, base_ms: u64, max_ms: u64) -> u64 {
        if let Some(at) = self.attached_at_ms.take() {
            if now_ms.saturating_sub(at) < SHORT_SESSION_MS {
                self.short_lived = self.short_lived.saturating_add(1);
            } else {
                self.short_lived = 0;
            }
        }
        match self.short_lived {
            0 | 1 => 0,
            n => base_ms.saturating_mul(1 << (n - 2).min(16)).min(max_ms),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use PathChange::{Changed, Offline, Unchanged};

    #[test]
    fn first_path_is_a_baseline() {
        let mut m = NetworkMonitor::new();
        assert!(!m.is_offline(), "unknown counts as online");
        assert_eq!(m.update(true, "wifi:en0", None), Unchanged);
        assert_eq!(m.update(true, "wifi:en0", None), Unchanged);
    }

    #[test]
    fn a_network_with_an_empty_name_still_gets_a_baseline() {
        let mut m = NetworkMonitor::new();
        assert_eq!(m.update(true, "", None), Unchanged);
        assert_eq!(m.update(true, "", None), Unchanged);
        assert_eq!(m.update(true, "wifi:en0", None), Changed);
    }

    #[test]
    fn switching_networks_is_a_change() {
        let mut m = NetworkMonitor::new();
        m.update(true, "wifi:en0", None);
        assert_eq!(m.update(true, "cellular:pdp_ip0", None), Changed);
        assert_eq!(m.update(true, "cellular:pdp_ip0", None), Unchanged);
        assert_eq!(m.update(true, "wifi:en0", None), Changed);
    }

    #[test]
    fn offline_fires_once_and_coming_back_is_a_change_even_on_the_same_network() {
        let mut m = NetworkMonitor::new();
        m.update(true, "wifi:en0", None);
        assert_eq!(m.update(false, "", None), Offline);
        assert!(m.is_offline());
        assert_eq!(m.update(false, "", None), Unchanged);
        assert_eq!(m.update(true, "wifi:en0", None), Changed);
        assert!(!m.is_offline());
    }

    #[test]
    fn starting_offline_then_online_is_a_change() {
        let mut m = NetworkMonitor::new();
        assert_eq!(m.update(false, "", None), Offline);
        assert_eq!(m.update(true, "wifi:en0", None), Changed);
    }

    #[test]
    fn a_late_offline_for_the_previous_network_is_ignored() {
        // Android reports the new default network before it reports the old one lost.
        let mut m = NetworkMonitor::new();
        m.update(true, "100", None);
        assert_eq!(m.update(true, "101", None), Changed);
        assert_eq!(m.update(false, "100", None), Unchanged);
        assert!(!m.is_offline());
        assert_eq!(m.update(false, "101", None), Offline);
    }

    #[test]
    fn losing_an_address_is_a_change_and_gaining_one_is_not() {
        let mut m = NetworkMonitor::new();
        m.update(true, "100", None);
        assert_eq!(m.update(true, "100", Some("wlan0,10.0.0.2")), Unchanged);
        assert_eq!(
            m.update(true, "100", Some("wlan0,10.0.0.2,2001:db8::1")),
            Unchanged
        );
        assert_eq!(
            m.update(true, "100", Some("2001:db8::1,wlan0,10.0.0.2")),
            Unchanged,
            "order does not matter"
        );
        assert_eq!(
            m.update(true, "100", Some("wlan0,10.0.0.2")),
            Changed,
            "lost the IPv6 address"
        );
        assert_eq!(
            m.update(true, "100", Some("wlan1,10.0.0.2")),
            Changed,
            "interface renamed"
        );
        assert_eq!(m.update(true, "100", Some("")), Changed, "lost everything");
    }

    #[test]
    fn unknown_addresses_keep_the_last_known_set() {
        let mut m = NetworkMonitor::new();
        m.update(true, "100", Some("10.0.0.2"));
        assert_eq!(m.update(true, "100", None), Unchanged);
        assert_eq!(m.update(true, "100", Some("10.0.0.3")), Changed);
    }

    #[test]
    fn addresses_do_not_carry_over_to_another_network_or_across_an_outage() {
        let mut m = NetworkMonitor::new();
        m.update(true, "100", Some("10.0.0.2"));
        assert_eq!(m.update(true, "101", None), Changed);
        assert_eq!(
            m.update(true, "101", Some("192.168.1.2")),
            Unchanged,
            "a switch must fire once, not again when its addresses arrive"
        );
        m.update(false, "101", None);
        assert_eq!(m.update(true, "101", None), Changed);
        assert_eq!(m.update(true, "101", Some("192.168.1.9")), Unchanged);
    }

    #[test]
    fn link_local_and_loopback_addresses_are_ignored() {
        let mut m = NetworkMonitor::new();
        m.update(
            true,
            "100",
            Some("10.0.0.2,fe80::1%wlan0,127.0.0.1,::1,169.254.3.4"),
        );
        assert_eq!(m.update(true, "100", Some("10.0.0.2")), Unchanged);
    }

    #[test]
    fn an_oversized_address_list_is_bounded() {
        let list: Vec<alloc::string::String> =
            (0..1_000).map(|i| alloc::format!("10.0.{i}.1")).collect();
        let mut m = NetworkMonitor::new();
        m.update(true, "100", Some(&list.join(",")));
        assert_eq!(m.addresses.len(), MAX_ADDRESSES);
    }

    #[test]
    fn flap_guard_backs_off_from_the_second_short_session() {
        let mut g = FlapGuard::default();
        let mut now = 0;
        let mut delays = Vec::new();
        for _ in 0..9 {
            g.on_attached(now);
            now += 10;
            delays.push(g.on_lost(now, 100, 5_000));
        }
        assert_eq!(
            delays,
            [0, 100, 200, 400, 800, 1_600, 3_200, 5_000, 5_000],
            "first retry immediate, then doubling to the cap"
        );
    }

    #[test]
    fn flap_guard_resets_on_a_stable_session_or_a_network_change() {
        let mut g = FlapGuard::default();
        for t in 0..3 {
            g.on_attached(t);
            g.on_lost(t, 100, 5_000);
        }
        g.on_attached(1_000);
        assert_eq!(g.on_lost(1_000 + SHORT_SESSION_MS, 100, 5_000), 0);

        for t in 0..3 {
            g.on_attached(t);
            g.on_lost(t, 100, 5_000);
        }
        g.on_network_changed();
        g.on_attached(10_000);
        assert_eq!(g.on_lost(10_001, 100, 5_000), 0);
    }

    #[test]
    fn flap_guard_ignores_losses_without_a_session_and_never_overflows() {
        let mut g = FlapGuard::default();
        assert_eq!(g.on_lost(5, 100, 5_000), 0, "a failed join is not a flap");
        g.short_lived = u32::MAX;
        g.on_attached(0);
        assert_eq!(g.on_lost(1, u64::MAX, u64::MAX), u64::MAX);
    }

    #[test]
    fn jitter_backoff_is_deterministic_at_zero_seed_and_bounded_otherwise() {
        let mut zero = 0u64;
        assert_eq!(jitter_backoff_ms(1_000, &mut zero), 1_000);
        assert_eq!(zero, 0);
        let mut small = 42u64;
        assert_eq!(jitter_backoff_ms(3, &mut small), 3);

        let mut s1 = 1u64;
        let mut s2 = 2u64;
        let mut seen = alloc::collections::BTreeSet::new();
        for _ in 0..32 {
            let d = jitter_backoff_ms(1_000, &mut s1);
            assert!((750..=1_000).contains(&d), "out of bounds: {d}");
            seen.insert(d);
            let d2 = jitter_backoff_ms(1_000, &mut s2);
            assert!((750..=1_000).contains(&d2), "out of bounds: {d2}");
        }
        assert!(seen.len() > 1, "expected spread across attempts");
    }

    #[test]
    fn is_routable_handles_multibyte_utf8_at_byte_four() {
        assert!(is_routable("en0\u{00e9}"));
        assert!(!is_routable("fe80::1"));
        assert!(!is_routable("FE80::1"));
        assert!(!is_routable(""));
    }
}
