//! SFrame canonical external metadata (WIRE.md §5, PROTOCOL.md §7).

use sha2::{Digest, Sha256};

pub const METADATA_LEN: usize = 81;

fn lp(h: &mut Sha256, x: &[u8]) {
    h.update((x.len() as u32).to_be_bytes());
    h.update(x);
}

pub fn group_binding(room_incarnation: &str, group_id: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    lp(&mut h, b"qa-group-binding/1");
    lp(&mut h, room_incarnation.as_bytes());
    lp(&mut h, group_id);
    h.finalize().into()
}

pub fn track_binding(
    room_incarnation: &str,
    group_id: &[u8],
    publisher_device_id: &str,
    track_id: u32,
) -> [u8; 32] {
    let mut h = Sha256::new();
    lp(&mut h, b"qa-track-binding/1");
    lp(&mut h, room_incarnation.as_bytes());
    lp(&mut h, group_id);
    lp(&mut h, publisher_device_id.as_bytes());
    h.update(track_id.to_be_bytes());
    h.finalize().into()
}

/// Immutable RTP fields bound into SFrame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RtpBound {
    pub source_epoch: u32,
    pub payload_type: u8,
    pub marker: bool,
    pub sequence: u16,
    pub timestamp: u32,
    pub ssrc: u32,
}

/// `group || track || u32 epoch || u8 version(2) || u8 pt || u8 marker || u16 seq || u32 ts || u32 ssrc`
pub fn sframe_metadata(group: &[u8; 32], track: &[u8; 32], f: &RtpBound) -> [u8; METADATA_LEN] {
    let mut m = [0u8; METADATA_LEN];
    m[..32].copy_from_slice(group);
    m[32..64].copy_from_slice(track);
    m[64..68].copy_from_slice(&f.source_epoch.to_be_bytes());
    m[68] = 2;
    m[69] = f.payload_type;
    m[70] = f.marker as u8;
    m[71..73].copy_from_slice(&f.sequence.to_be_bytes());
    m[73..77].copy_from_slice(&f.timestamp.to_be_bytes());
    m[77..81].copy_from_slice(&f.ssrc.to_be_bytes());
    m
}
