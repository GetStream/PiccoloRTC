//! Golden fixtures shared with the Go implementation (`tests/fixtures/protocol`).
//! Regenerate with `QA_REGEN_FIXTURES=1 cargo test -p media-protocol --test fixtures`.

use media_protocol::binding::{group_binding, sframe_metadata, track_binding, RtpBound};
use media_protocol::control::Control;
use media_protocol::framing::{
    encode_control, encode_flow_datagram, encode_rfc4571, FrameReader, StreamPreface,
};
use media_protocol::{MAX_AUDIO_RTP, STREAM_PREFACE_LEN};
use media_rtp::rtcp::{self, RtcpPacket, SDES_CNAME};
use media_rtp::rtp::{self, Extension, RtpHeader, RtpPacket};
use std::path::PathBuf;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/protocol")
}

#[test]
fn golden() {
    let payload: Vec<u8> = (0u8..16).collect();
    let h = RtpHeader {
        marker: true,
        payload_type: 96,
        sequence: 0xfffe,
        timestamp: 0xdeadbeef,
        ssrc: 0x12345678,
        csrcs: vec![],
        extensions: vec![],
    };
    let mut rtp_plain = Vec::new();
    rtp::build(&h, &payload, &mut rtp_plain).unwrap();
    let hx = RtpHeader {
        extensions: vec![Extension {
            id: 1,
            data: vec![0x90],
        }],
        ..h.clone()
    };
    let mut rtp_ext = Vec::new();
    rtp::build(&hx, &payload, &mut rtp_ext).unwrap();

    // RFC 2198 RED (wire.md §8.4): PT 63, one redundant block (the previous frame,
    // timestamp offset 960, block PT 111) and the primary (block PT 111).
    let (prev, primary) = (&payload[..6], &payload[6..]);
    let mut red = vec![
        0x80 | 111,
        (960u32 >> 6) as u8,
        ((960u32 & 0x3f) << 2) as u8,
        prev.len() as u8,
        111,
    ];
    red.extend_from_slice(prev);
    red.extend_from_slice(primary);
    let mut rtp_red = Vec::new();
    rtp::build(
        &RtpHeader {
            marker: false,
            payload_type: 63,
            ..h.clone()
        },
        &red,
        &mut rtp_red,
    )
    .unwrap();

    let mut dgram = Vec::new();
    encode_flow_datagram(0, &rtp_plain, &mut dgram).unwrap();
    let hello = Control::Ping { nonce: "n1".into() }.to_json(None);
    let mut ctl_stream = Vec::new();
    encode_control(&hello, &mut ctl_stream).unwrap();

    let compound = vec![
        RtcpPacket::ReceiverReport {
            ssrc: 0xabcdef01,
            reports: vec![],
        },
        RtcpPacket::Sdes {
            chunks: vec![(0xabcdef01, vec![(SDES_CNAME, b"c_7f3a".to_vec())])],
        },
        RtcpPacket::qa_app(0xabcdef01, &hello).unwrap(),
    ];
    let mut rtcp_bytes = Vec::new();
    rtcp::write_compound(&compound, &mut rtcp_bytes).unwrap();
    let mut sr = Vec::new();
    RtcpPacket::SenderReport {
        ssrc: 0x12345678,
        ntp: 0xe1b2c3d4_80000000,
        rtp_timestamp: 0xdeadbeef,
        packet_count: 50,
        octet_count: 3000,
        reports: vec![rtcp::ReportBlock {
            ssrc: 0x01020304,
            fraction_lost: 25,
            cumulative_lost: 3,
            extended_highest_seq: 65540,
            jitter: 120,
            last_sr: 0x11223344,
            delay_since_last_sr: 65536,
        }],
    }
    .write(&mut sr)
    .unwrap();

    let mut tcp_stream = Vec::new();
    encode_rfc4571(&rtcp_bytes, &mut tcp_stream).unwrap();
    encode_rfc4571(&[], &mut tcp_stream).unwrap();
    encode_rfc4571(&rtp_ext, &mut tcp_stream).unwrap();

    let preface = StreamPreface {
        track_id: 42,
        source_epoch: 7,
        speech_epoch: 0,
    };
    let preface_bytes = preface.encode();
    assert_eq!(
        hex::encode(preface_bytes),
        "514153310000002a0000000700000000"
    );
    let mut quic_stream = preface_bytes.to_vec();
    encode_rfc4571(&rtp_plain, &mut quic_stream).unwrap();
    encode_rfc4571(&rtp_ext, &mut quic_stream).unwrap();

    let group_id = b"group-0001";
    let gb = group_binding("r_1", group_id);
    let tb = track_binding("r_1", group_id, "alice-1", 42);
    let meta = sframe_metadata(
        &gb,
        &tb,
        &RtpBound {
            source_epoch: 7,
            payload_type: 96,
            marker: true,
            sequence: 0xfffe,
            timestamp: 0xdeadbeef,
            ssrc: 0x12345678,
        },
    );

    let computed = serde_json::json!({
        "rtp_payload_hex": hex::encode(&payload),
        "rtp_plain_hex": hex::encode(&rtp_plain),
        "rtp_ext_hex": hex::encode(&rtp_ext),
        "rtp_red_hex": hex::encode(&rtp_red),
        "red_blocks": [{"timestamp_offset":960,"block_pt":111,"data_hex":hex::encode(prev)},
                       {"timestamp_offset":0,"block_pt":111,"data_hex":hex::encode(primary)}],
        "quic_rtp_datagram_hex": hex::encode(&dgram),
        "quic_control_record_hex": hex::encode(&ctl_stream),
        "control_json": String::from_utf8(hello.clone()).unwrap(),
        "rtcp_compound_qa_hex": hex::encode(&rtcp_bytes),
        "rtcp_sr_hex": hex::encode(&sr),
        "tcp_stream_hex": hex::encode(&tcp_stream),
        "quic_stream_preface_hex": hex::encode(preface_bytes),
        "quic_stream_hex": hex::encode(&quic_stream),
        "binding": {"room_incarnation":"r_1","group_id_hex":hex::encode(group_id),"device_id":"alice-1","track_id":42,
                    "source_epoch":7,"group_binding_hex":hex::encode(gb),"track_binding_hex":hex::encode(tb),"metadata_hex":hex::encode(meta)},
    });
    let path = fixtures().join("golden.json");
    if std::env::var("QA_REGEN_FIXTURES").is_ok() {
        std::fs::write(&path, serde_json::to_vec_pretty(&computed).unwrap()).unwrap();
    }
    let stored: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored, computed, "golden fixture drift");

    // Decode the TCP stream: RTCP compound, (null skipped), RTP with extension.
    let mut r = FrameReader::rfc4571(65535);
    r.push(&tcp_stream);
    let f1 = r.next_frame().unwrap().unwrap();
    assert!(media_rtp::is_rtcp(&f1));
    let pk = rtcp::parse_compound(&f1).unwrap();
    assert_eq!(
        Control::from_json(pk[2].qa_json().unwrap()).unwrap().0,
        Control::Ping { nonce: "n1".into() }
    );
    let f2 = r.next_frame().unwrap().unwrap();
    assert!(!media_rtp::is_rtcp(&f2));
    assert_eq!(RtpPacket::parse(&f2).unwrap().header, hx);
    assert!(r.next_frame().unwrap().is_none());
    assert_eq!(meta.len(), 81);

    // Decode the QUIC uni stream at every possible split boundary.
    assert_eq!(StreamPreface::parse(&quic_stream).unwrap(), preface);
    for split in 1..quic_stream.len() {
        let mut sr = FrameReader::rfc4571(MAX_AUDIO_RTP);
        let mut frames = Vec::new();
        let body = &quic_stream[STREAM_PREFACE_LEN..];
        let body_split = split.saturating_sub(STREAM_PREFACE_LEN).min(body.len());
        sr.push(&body[..body_split]);
        while let Some(f) = sr.next_frame().unwrap() {
            frames.push(f);
        }
        sr.push(&body[body_split..]);
        while let Some(f) = sr.next_frame().unwrap() {
            frames.push(f);
        }
        assert_eq!(frames, vec![rtp_plain.clone(), rtp_ext.clone()]);
    }
}

#[test]
fn control_fixtures_parse() {
    let mut n = 0;
    let mut stream_n = 0;
    for e in std::fs::read_dir(fixtures().join("control")).unwrap() {
        let p = e.unwrap().path();
        let name = p.file_name().unwrap().to_string_lossy();
        let bytes = std::fs::read(&p).unwrap();
        if matches!(
            name.as_ref(),
            "join_stream.json"
                | "joined_stream.json"
                | "hello_stream.json"
                | "ready_stream.json"
                | "join_repeat.json"
                | "joined_repeat.json"
                | "media_cancel.json"
        ) {
            let v: serde_json::Value =
                serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{}: {e}", p.display()));
            assert_eq!(v["v"], 1, "{}", p.display());
            assert!(v["type"].is_string(), "{}", p.display());
            assert!(v["body"].is_object(), "{}", p.display());
            stream_n += 1;
            continue;
        }
        let (c, _) = Control::from_json(&bytes).unwrap_or_else(|e| panic!("{}: {e}", p.display()));
        let (c2, _) = Control::from_json(&c.to_json(None)).unwrap();
        assert_eq!(c, c2);
        n += 1;
    }
    assert!(n >= 15);
    assert_eq!(stream_n, 7);
}
