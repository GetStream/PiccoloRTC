//! Replays one speech recording through two real `MediaEngine`s, real Opus and a simulated
//! SFU path on a virtual clock, once per network and playout delay setting.
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::rc::Rc;

use anyhow::{bail, ensure, Context, Result};
use media_base::engine::{AudioCodec, MediaEngine, RxMeta, TxConfig};
use media_base::jitter::PlayoutDelay;
use media_base::FRAME_SAMPLES;
use piccolo::codec::OpusCodec;

const RTX_PT: u8 = 112;
const RED_PT: u8 = 63;
/// IPv4, UDP, QUIC short header, AEAD tag, DATAGRAM frame and flow ID.
const WIRE_OVERHEAD: usize = 20 + 8 + 22 + 16 + 3;

struct Rng(u64);

impl Rng {
    fn unit(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }

    fn normal(&mut self) -> f64 {
        (-2.0 * self.unit().max(1e-12).ln()).sqrt() * (std::f64::consts::TAU * self.unit()).cos()
    }
}

/// One direction of the access link, in the same terms as `netem`.
#[derive(Clone, Copy)]
struct Net {
    name: &'static str,
    delay_ms: f64,
    jitter_ms: f64,
    /// Gilbert-Elliott: enter burst, leave burst, loss inside, loss outside.
    loss: [f64; 4],
    /// Every ~2.5 s the link stalls for up to this long, then releases everything at once.
    stall_ms: f64,
    /// Bottleneck rate (0 = none) with a 30-packet queue.
    rate_kbps: f64,
}

const NETS: [Net; 11] = [
    net("clean", 10.0, 2.0, [0.0; 4]),
    net("wifi", 20.0, 8.0, [0.021, 0.28, 0.70, 0.002]),
    net("random_3pct", 30.0, 8.0, [0.0, 1.0, 0.0, 0.03]),
    net("rare_loss", 80.0, 5.0, [0.0, 1.0, 0.0, 0.005]),
    net("lossy", 30.0, 15.0, [0.058, 0.25, 0.75, 0.010]),
    net("rtt_120", 60.0, 10.0, [0.021, 0.28, 0.70, 0.002]),
    net("rtt_160", 80.0, 10.0, [0.021, 0.28, 0.70, 0.002]),
    net("rtt_250", 125.0, 10.0, [0.021, 0.28, 0.70, 0.002]),
    net("rtt_250_3pct", 125.0, 8.0, [0.0, 1.0, 0.0, 0.03]),
    Net {
        stall_ms: 200.0,
        ..net("stalls", 25.0, 6.0, [0.0, 1.0, 0.0, 0.005])
    },
    Net {
        rate_kbps: 64.0,
        ..net("64kbps", 20.0, 5.0, [0.0; 4])
    },
];

const fn net(name: &'static str, delay_ms: f64, jitter_ms: f64, loss: [f64; 4]) -> Net {
    Net {
        name,
        delay_ms,
        jitter_ms,
        loss,
        stall_ms: 0.0,
        rate_kbps: 0.0,
    }
}

const QUEUE_LIMIT_PACKETS: usize = 30;

struct Link {
    net: Net,
    rng: Rng,
    in_burst: bool,
    stall: Option<(f64, f64)>,
    busy_until: f64,
    queue: VecDeque<f64>,
    bytes: u64,
}

impl Link {
    fn new(net: Net, seed: u64) -> Self {
        Self {
            net,
            rng: Rng(seed | 1),
            in_burst: false,
            stall: None,
            busy_until: 0.0,
            queue: VecDeque::with_capacity(QUEUE_LIMIT_PACKETS),
            bytes: 0,
        }
    }

    /// Delivery time in ms, or `None` when the packet is lost.
    fn send(&mut self, now: f64, len: usize) -> Option<f64> {
        let n = self.net;
        let size = len + WIRE_OVERHEAD;
        let mut out = now;
        if n.rate_kbps > 0.0 {
            while self.queue.front().is_some_and(|&done| done <= now) {
                self.queue.pop_front();
            }
            if self.queue.len() >= QUEUE_LIMIT_PACKETS {
                return None;
            }
            let tx = size as f64 * 8.0 / n.rate_kbps;
            self.busy_until = self.busy_until.max(now) + tx;
            self.queue.push_back(self.busy_until);
            out = self.busy_until;
        }
        self.bytes += size as u64;
        let [enter, leave, bad, good] = n.loss;
        let u = self.rng.unit();
        self.in_burst = if self.in_burst { u >= leave } else { u < enter };
        let lost = self.rng.unit() < if self.in_burst { bad } else { good };
        let jitter = self.rng.normal() * n.jitter_ms;
        out += (n.delay_ms + jitter).max(1.0);
        if n.stall_ms > 0.0 {
            let stall = self.stall.get_or_insert((now, 0.0));
            if now >= stall.0 + 2_500.0 {
                *stall = (now, now + n.stall_ms * (0.3 + 0.7 * self.rng.unit()));
            }
            if now < stall.1 {
                out = out.max(stall.1 + n.delay_ms);
            }
        }
        (!lost).then_some(out)
    }
}

/// Records which captured frame every Opus payload came from and when it was decoded.
/// Payload-keyed matching assumes active frame payloads are distinct.
#[derive(Default)]
struct Tap {
    now_ms: u64,
    encoded: HashMap<Vec<u8>, VecDeque<usize>>,
    next_frame: usize,
    decoded_at: Vec<Option<u64>>,
}

struct TapCodec {
    inner: OpusCodec,
    tap: Rc<RefCell<Tap>>,
}

impl AudioCodec for TapCodec {
    fn encode(&mut self, pcm: &[f32], out: &mut [u8]) -> Option<usize> {
        let n = AudioCodec::encode(&mut self.inner, pcm, out)?;
        let mut tap = self.tap.borrow_mut();
        let frame = tap.next_frame;
        if n > 2 {
            tap.encoded
                .entry(out[..n].to_vec())
                .or_default()
                .push_back(frame);
        }
        Some(n)
    }
    fn open_decoder(&mut self, id: u32) {
        self.inner.open_decoder(id);
    }
    fn close_decoder(&mut self, id: u32) {
        self.inner.close_decoder(id);
    }
    fn reset_decoder(&mut self, id: u32) {
        self.inner.reset_decoder(id);
    }
    fn decode(&mut self, id: u32, packet: Option<&[u8]>, out: &mut [f32]) -> bool {
        let ok = AudioCodec::decode(&mut self.inner, id, packet, out);
        if ok {
            if let Some(p) = packet {
                let mut tap = self.tap.borrow_mut();
                let now = tap.now_ms;
                if let Some(f) = tap.encoded.get_mut(p).and_then(VecDeque::pop_front) {
                    tap.decoded_at[f].get_or_insert(now);
                }
            }
        }
        ok
    }
    fn decode_fec(&mut self, id: u32, next: &[u8], out: &mut [f32]) -> bool {
        let ok = AudioCodec::decode_fec(&mut self.inner, id, next, out);
        if ok {
            let mut tap = self.tap.borrow_mut();
            let now = tap.now_ms;
            if let Some(&f) = tap.encoded.get(next).and_then(VecDeque::front) {
                if f > 0 {
                    tap.decoded_at[f - 1].get_or_insert(now);
                }
            }
        }
        ok
    }
    fn set_bitrate(&mut self, bps: i32) {
        AudioCodec::set_bitrate(&mut self.inner, bps);
    }
    fn set_loss_hint(&mut self, pct: u8) {
        AudioCodec::set_loss_hint(&mut self.inner, pct);
    }
    fn set_dtx(&mut self, dtx: bool) {
        AudioCodec::set_dtx(&mut self.inner, dtx);
    }
}

/// Which side of the SFU the bad access link is on.
#[derive(Clone, Copy, PartialEq)]
enum Leg {
    /// The person talks over a bad link to an agent next to the SFU.
    UserToAgent,
    /// An agent next to the SFU talks to a person on a bad link.
    AgentToUser,
}

struct Outcome {
    lost_pct: f64,
    delay_ms: f64,
    end_delay_ms: f64,
    wire_kbps: f64,
    pcm: Vec<f32>,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Event {
    at_us: u64,
    order: u64,
    /// `0` = arrived at SFU (ready for second hop), `1` = arrived at endpoint.
    hop: u8,
    to_receiver: bool,
    rtcp: bool,
    bytes: Vec<u8>,
}

fn tx(ssrc: u32, publish: bool) -> TxConfig {
    TxConfig {
        ssrc,
        rtx_ssrc: ssrc + 1,
        publish,
        ..TxConfig::default()
    }
}

fn run(speech: &[f32], n: Net, leg: Leg, range: PlayoutDelay, seed: u64) -> Result<Outcome> {
    let frames = speech.len() / FRAME_SAMPLES;
    let tap = Rc::new(RefCell::new(Tap {
        decoded_at: vec![None; frames],
        ..Tap::default()
    }));
    let codec = || -> Result<TapCodec> {
        Ok(TapCodec {
            inner: OpusCodec::new(32_000)?,
            tap: Rc::clone(&tap),
        })
    };
    let mut sender = MediaEngine::new(codec()?, tx(100, true));
    let mut receiver = MediaEngine::new(codec()?, tx(200, false));
    receiver.set_playout_delay(range);

    let datacenter = net("datacenter", 2.0, 0.3, [0.0; 4]);
    let (up, down) = match leg {
        Leg::UserToAgent => (n, datacenter),
        Leg::AgentToUser => (datacenter, n),
    };
    // [sender->SFU, SFU->receiver, receiver->SFU, SFU->sender]
    let mut links = [
        Link::new(up, seed),
        Link::new(down, seed ^ 0x5eed_0001),
        Link::new(
            Net {
                rate_kbps: 0.0,
                ..down
            },
            seed ^ 0x5eed_0002,
        ),
        Link::new(
            Net {
                rate_kbps: 0.0,
                ..up
            },
            seed ^ 0x5eed_0003,
        ),
    ];
    let rtt = |l: &Net| Some((2.0 * l.delay_ms).round() as u32);
    let (tx_rtt, rx_rtt) = (rtt(&up), rtt(&down));

    let mut heap: BinaryHeap<Reverse<Event>> = BinaryHeap::new();
    let mut order = 0u64;
    let post = |heap: &mut BinaryHeap<Reverse<Event>>,
                links: &mut [Link; 4],
                order: &mut u64,
                now: u64,
                to_receiver: bool,
                rtcp: bool,
                b: &[u8]| {
        let a = if to_receiver { 0 } else { 2 };
        if let Some(at) = links[a].send(now as f64, b.len()) {
            *order += 1;
            heap.push(Reverse(Event {
                at_us: (at * 1_000.0) as u64,
                order: *order,
                hop: 0,
                to_receiver,
                rtcp,
                bytes: b.to_vec(),
            }));
        }
        true
    };

    let base = 10_000u64;
    let total_ms = frames as u64 * 20 + 1_000;
    let mut pcm = Vec::with_capacity(speech.len() + 48_000);
    let mut out = [0.0f32; FRAME_SAMPLES];
    for t in 0..total_ms {
        let now = base + t;
        tap.borrow_mut().now_ms = now;
        while heap.peek().is_some_and(|e| e.0.at_us <= now * 1_000) {
            let Some(Reverse(e)) = heap.pop() else { break };
            if e.hop == 0 {
                let z = if e.to_receiver { 1 } else { 3 };
                if let Some(at) = links[z].send(now as f64, e.bytes.len()) {
                    order += 1;
                    heap.push(Reverse(Event {
                        at_us: (at * 1_000.0) as u64,
                        order,
                        hop: 1,
                        to_receiver: e.to_receiver,
                        rtcp: e.rtcp,
                        bytes: e.bytes,
                    }));
                }
                continue;
            }
            if e.to_receiver && e.rtcp {
                receiver.ingest_rtcp(&e.bytes, true, rx_rtt, now, |_| true);
            } else if e.to_receiver {
                let pt = e.bytes[1] & 0x7f;
                let meta = RxMeta {
                    receiver_id: 1,
                    participant_id: 1,
                    track_id: 1,
                    generation: 0,
                    is_rtx: pt == RTX_PT,
                    is_red: pt == RED_PT,
                    session_key: "",
                };
                receiver.ingest_rtp(&e.bytes, meta, 0, true, rx_rtt, now, now, None, |b| {
                    post(&mut heap, &mut links, &mut order, now, false, true, b)
                });
            } else {
                sender.ingest_rtcp(&e.bytes, true, tx_rtt, now, |b| {
                    post(&mut heap, &mut links, &mut order, now, true, false, b)
                });
            }
        }
        if t % 20 == 0 && t / 20 < frames as u64 {
            let f = (t / 20) as usize;
            tap.borrow_mut().next_frame = f;
            let frame = &speech[f * FRAME_SAMPLES..(f + 1) * FRAME_SAMPLES];
            sender.encode_frame(frame, true, Some(1_200), now, |b| {
                post(&mut heap, &mut links, &mut order, now, true, false, b)
            });
            sender.tick_rtcp(now, tx_rtt, |b| {
                post(&mut heap, &mut links, &mut order, now, true, true, b)
            });
        }
        if t % 20 == 7 {
            receiver.render_frame(now, &mut out, |_| false);
            pcm.extend_from_slice(&out);
            receiver.tick_rtcp(now, rx_rtt, |b| {
                post(&mut heap, &mut links, &mut order, now, false, true, b)
            });
        }
    }

    // Only frames with speech in them count: DTX and room noise do not.
    let active: Vec<bool> = speech
        .chunks_exact(FRAME_SAMPLES)
        .map(|c| c.iter().map(|s| s * s).sum::<f32>() / c.len() as f32 > 1e-5)
        .collect();
    let tap = tap.borrow();
    let one_way = up.delay_ms + down.delay_ms;
    let (mut lost, mut count, mut delay, mut played) = (0u32, 0u32, 0.0, 0u32);
    let (mut end_delay, mut ends) = (0.0, 0u32);
    for f in 0..frames {
        if !active[f] {
            continue;
        }
        count += 1;
        let Some(at) = tap.decoded_at[f] else {
            lost += 1;
            continue;
        };
        let d = (at - base) as f64 - f as f64 * 20.0 - one_way;
        delay += d;
        played += 1;
        // Last word of an utterance: nothing but silence for the full next 400 ms.
        if f + 21 <= frames && active[f + 1..f + 21].iter().all(|a| !a) {
            end_delay += d;
            ends += 1;
        }
    }
    let secs = frames as f64 / 50.0;
    let access = if leg == Leg::UserToAgent { 0 } else { 1 };
    Ok(Outcome {
        lost_pct: 100.0 * f64::from(lost) / f64::from(count.max(1)),
        delay_ms: if played > 0 {
            delay / f64::from(played)
        } else {
            f64::NAN
        },
        end_delay_ms: if ends > 0 {
            end_delay / f64::from(ends)
        } else {
            f64::NAN
        },
        wire_kbps: links[access].bytes as f64 * 8.0 / secs / 1_000.0,
        pcm,
    })
}

fn read_wav(path: &str) -> Result<Vec<f32>> {
    let b = fs::read(path).with_context(|| format!("read {path}"))?;
    ensure!(
        b.len() > 12 && &b[..4] == b"RIFF" && &b[8..12] == b"WAVE",
        "not a WAV: {path}"
    );
    let mut off = 12usize;
    let mut saw_fmt = false;
    while let Some(header_end) = off.checked_add(8).filter(|&e| e <= b.len()) {
        let len = u32::from_le_bytes(b[off + 4..header_end].try_into()?) as usize;
        let data_end = header_end
            .checked_add(len)
            .filter(|&e| e <= b.len())
            .with_context(|| format!("truncated WAV chunk in {path}"))?;
        let body = &b[header_end..data_end];
        match &b[off..off + 4] {
            b"fmt " => {
                ensure!(body.len() >= 16, "truncated fmt chunk in {path}");
                ensure!(
                    body[..8] == [1, 0, 1, 0, 0x80, 0xbb, 0, 0]
                        && u16::from_le_bytes([body[14], body[15]]) == 16,
                    "need 48 kHz mono 16-bit PCM"
                );
                saw_fmt = true;
            }
            b"data" => {
                ensure!(saw_fmt, "data chunk before fmt chunk in {path}");
                ensure!(body.len() % 2 == 0, "odd PCM16 data length in {path}");
                let samples: Vec<f32> = body
                    .chunks_exact(2)
                    .map(|c| f32::from(i16::from_le_bytes([c[0], c[1]])) / 32_768.0)
                    .collect();
                ensure!(
                    samples.len() >= FRAME_SAMPLES,
                    "recording shorter than one 20 ms frame in {path}"
                );
                return Ok(samples);
            }
            _ => {}
        }
        off = data_end.checked_add(len & 1).unwrap_or(b.len());
    }
    bail!("no data chunk in {path}")
}

fn write_wav(path: &Path, pcm: &[f32]) -> Result<()> {
    let len = (pcm.len() * 2) as u32;
    let mut b = Vec::with_capacity(44 + len as usize);
    b.extend_from_slice(b"RIFF");
    b.extend_from_slice(&(36 + len).to_le_bytes());
    b.extend_from_slice(b"WAVEfmt \x10\0\0\0\x01\0\x01\0\x80\xbb\0\0\0\x77\x01\0\x02\0\x10\0data");
    b.extend_from_slice(&len.to_le_bytes());
    for s in pcm {
        b.extend_from_slice(&((s.clamp(-1.0, 1.0) * 32_767.0) as i16).to_le_bytes());
    }
    fs::write(path, b).with_context(|| format!("write {}", path.display()))
}

/// `jitter-sweep SPEECH.wav OUT_DIR SEEDS MIN:MAX...`
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [speech, out_dir, seeds, ranges @ ..] = args.as_slice() else {
        bail!("usage: jitter-sweep SPEECH.wav OUT_DIR SEEDS MIN:MAX...");
    };
    let seed_count: u64 = seeds.parse()?;
    ensure!(seed_count > 0, "SEEDS must be >= 1");
    ensure!(!ranges.is_empty(), "need at least one MIN:MAX range");
    let speech = read_wav(speech)?;
    let out_dir = Path::new(out_dir);
    fs::create_dir_all(out_dir)?;
    println!("leg,net,min_ms,max_ms,seed,lost_pct,delay_ms,end_delay_ms,wire_kbps,wav");
    for (leg, leg_name) in [(Leg::UserToAgent, "user"), (Leg::AgentToUser, "agent")] {
        for n in NETS {
            for r in ranges {
                let (min, max) = r.split_once(':').context("range must be MIN:MAX")?;
                let range = PlayoutDelay {
                    min_ms: min.parse()?,
                    max_ms: max.parse()?,
                }
                .clamped();
                let (eff_min, eff_max) = (range.min_ms, range.max_ms);
                for seed in 1..=seed_count {
                    let o = run(
                        &speech,
                        n,
                        leg,
                        range,
                        seed.wrapping_mul(0x9e37_79b9_7f4a_7c15),
                    )?;
                    let wav = format!("{leg_name}_{}_{eff_min}_{eff_max}_{seed}.wav", n.name);
                    write_wav(&out_dir.join(&wav), &o.pcm)?;
                    println!(
                        "{leg_name},{},{eff_min},{eff_max},{seed},{:.3},{:.1},{:.1},{:.1},{wav}",
                        n.name, o.lost_pct, o.delay_ms, o.end_delay_ms, o.wire_kbps
                    );
                }
            }
        }
    }
    Ok(())
}
