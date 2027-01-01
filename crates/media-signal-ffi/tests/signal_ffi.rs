use std::ffi::{CStr, CString};
use std::ptr;

use media_signal::proto::{
    AttachMode, Attached, CallGrants, CallState, Close, CloseCode, CodecId, CustomEvent, Encoding,
    GoAwayReason, InboundTrack, InboundTracks, Layer, Migrate, Participant, ParticipantMetadata,
    SessionUpdate, SfuEvent, SfuRequest, Track, TrackList, TrackType,
};
use media_signal::wire::{decode_uvarint, encode_flow_into, UvarintRead};
use media_signal::{FLOW_EPHEMERAL, FLOW_RTCP, FLOW_RTP};
use media_signal_ffi::*;

fn default_cfg(mode: u32) -> QASignalConfig {
    QASignalConfig {
        struct_size: std::mem::size_of::<QASignalConfig>() as u32,
        transport_mode: mode,
        include_metadata: true,
        e2ee: false,
        allow_cross_host_migrate: false,
        has_token_provider: true,
        wants_state_snapshots: true,
        wants_state_deltas: false,
        _pad: [0; 2],
        reconnect_backoff_ms: 50,
        max_backoff_ms: 200,
        max_retries: 0,
        attach_timeout_ms: 1000,
        token_timeout_ms: 500,
        _pad2: 0,
        codecs: ptr::null(),
        codecs_len: 0,
    }
}

fn empty_cmd() -> QASignalCommand {
    QASignalCommand {
        kind: 0,
        link_id: 0,
        req_id: 0,
        transport: 0,
        _pad: 0,
        data: ptr::null(),
        len: 0,
    }
}

fn drain_cmds(h: *mut QASignal) -> Vec<(QASignalCommand, Vec<u8>)> {
    let mut out = Vec::new();
    loop {
        let mut cmd = empty_cmd();
        // SAFETY: The handle is live and the command slot is writable.
        let k = unsafe { qa_signal_poll_command(h, &mut cmd) };
        if k == QA_SIGNAL_CMD_NONE {
            break;
        }
        let data = if cmd.data.is_null() || cmd.len == 0 {
            Vec::new()
        } else {
            // SAFETY: Command bytes remain live until the next poll.
            unsafe { std::slice::from_raw_parts(cmd.data, cmd.len).to_vec() }
        };
        cmd.data = ptr::null();
        out.push((cmd, data));
    }
    out
}

fn drain_events(h: *mut QASignal) -> Vec<String> {
    let mut out = Vec::new();
    let mut buf = vec![0i8; 8192];
    loop {
        // SAFETY: The test lends a writable event buffer or probes with null.
        let n = unsafe { qa_signal_poll_event(h, buf.as_mut_ptr(), buf.len()) };
        if n == 0 {
            break;
        }
        assert!(n < buf.len(), "event exceeded buffer: {n}");
        // SAFETY: A successful poll wrote a terminator within this buffer.
        let s = unsafe { CStr::from_ptr(buf.as_ptr()) }
            .to_str()
            .unwrap()
            .to_string();
        out.push(s);
    }
    out
}

fn decode_framed_req(frame: &[u8]) -> SfuRequest {
    match decode_uvarint(frame) {
        UvarintRead::Complete(len, n) => {
            assert_eq!(len as usize, frame.len() - n);
            SfuRequest::decode(&frame[n..]).unwrap().unwrap()
        }
        other => panic!("bad varint frame: {other:?}"),
    }
}

fn feed_event_chunked(h: *mut QASignal, link_id: u32, ev: &SfuEvent, chunk: usize, now_ms: u64) {
    let mut payload = Vec::new();
    ev.encode_frame_into(&mut payload).unwrap();
    let mut frame = Vec::new();
    media_signal::wire::write_varint_frame_into(&payload, &mut frame).unwrap();
    for part in frame.chunks(chunk) {
        // SAFETY: The input chunk stays live until the call returns.
        unsafe { qa_signal_on_stream_bytes(h, link_id, part.as_ptr(), part.len(), now_ms) };
    }
}

fn new_and_join_quic(url: &str, token: &[u8], now_ms: u64) -> (*mut QASignal, u32) {
    let cfg = default_cfg(1); // QUIC
                              // SAFETY: Config storage lives through this call.
    let h = unsafe { qa_signal_new(&cfg) };
    assert!(!h.is_null());
    let u = CString::new(url).unwrap();
    let cid = CString::new("default:call-1").unwrap();
    // SAFETY: The test owns the handle and keeps join arguments live through the call.
    let rc = unsafe {
        qa_signal_join(
            h,
            u.as_ptr(),
            cid.as_ptr(),
            token.as_ptr(),
            token.len(),
            ptr::null(),
            now_ms,
        )
    };
    assert_eq!(rc, 0);
    let cmds = drain_cmds(h);
    let dial = cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
        .unwrap();
    let link_id = dial.0.link_id;
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_on_link_connected(h, link_id, now_ms + 5) };
    let _ = drain_cmds(h);
    (h, link_id)
}

fn make_attached(
    session_id: &str,
    epoch: u32,
    _state_version: u32,
    ssrc: u32,
    rtx_ssrc: u32,
) -> SfuEvent {
    SfuEvent::Attached(Attached {
        session_id: session_id.into(),
        resume_token: b"res-tok-1".to_vec(),
        resume_ttl_seconds: 60,
        self_participant_id: 1,
        epoch,
        started_at_unix: 1_700_000_000,
        e2ee_enabled: false,
        session_update: Some(SessionUpdate {
            grants: Some(CallGrants {
                can_publish_audio: true,
                can_publish_video: false,
                can_screenshare: false,
            }),
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 42,
                    participant_id: 2,
                    track_id: 7,
                    paused: false,
                    ssrc,
                    rtx_ssrc,
                }],
                removed_receiver_ids: vec![],
            }),
            resume_token: b"res-tok-1".to_vec(),
            resume_ttl_seconds: 60,
            ..Default::default()
        }),
    })
}

fn make_audio_snapshot(epoch: u32, version: u32, ssrc: u32, rtx_ssrc: u32) -> SfuEvent {
    SfuEvent::CallState(CallState {
        epoch,
        version,
        is_snapshot: true,
        chunk_index: 0,
        more_chunks: false,
        participants: vec![Participant {
            participant_id: 2,
            user_id: "alice".into(),
            session_id: "sess-alice".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 7,
                    track_type: TrackType::Audio,
                    muted: false,
                    paused: false,
                    encodings: vec![Encoding {
                        codec: CodecId::Opus,
                        payload_type: 111,
                        rtx_payload_type: 112,
                        red_payload_type: 63,
                        clock_rate: 48_000,
                        channels: 1,
                        dtx: true,
                        fmtp: "minptime=10;useinbandfec=1".into(),
                    }],
                    layers: vec![Layer {
                        ssrc,
                        rtx_ssrc,
                        ..Default::default()
                    }],
                }],
            }),
            metadata: Some(ParticipantMetadata {
                name: "Alice".into(),
                image: String::new(),
                roles: vec!["host".into()],
                custom: vec![0xff, 0x00, 0xfe], // non-UTF8 bytes -> custom_b64
                joined_at_offset_seconds: 12,
            }),
            ..Default::default()
        }],
        ..Default::default()
    })
}

#[test]
fn abi_null_e2ee_and_struct_size_safety() {
    assert_eq!(qa_signal_abi_version(), 2);
    // SAFETY: These entry points accept null pointers.
    assert!(unsafe { qa_signal_new(ptr::null()) }.is_null());
    let mut bad = default_cfg(0);
    bad.struct_size -= 1;
    // SAFETY: The config storage and any codec array live through this call.
    assert!(unsafe { qa_signal_new(&bad) }.is_null());
    let mut e2ee = default_cfg(0);
    e2ee.e2ee = true;
    // SAFETY: The config storage and any codec array live through this call.
    assert!(unsafe { qa_signal_new(&e2ee) }.is_null());
    // SAFETY: These entry points accept null pointers.
    unsafe {
        qa_signal_free(ptr::null_mut());
        assert_eq!(qa_signal_state(ptr::null()), 5);
        assert_eq!(qa_signal_generation(ptr::null()), 0);
        assert_eq!(qa_signal_active_transport(ptr::null()), 0);
        assert!(!qa_signal_media_capable(ptr::null()));
        assert_eq!(qa_signal_poll_event(ptr::null_mut(), ptr::null_mut(), 0), 0);
        assert!(!qa_signal_resolve_ssrc(ptr::null(), 123, ptr::null_mut()));
        assert!(!qa_signal_resolve_ssrc_media(
            ptr::null(),
            123,
            111,
            ptr::null_mut()
        ));
        assert!(!qa_signal_validate_rtcp(ptr::null(), 0));
        assert_eq!(
            qa_signal_poll_tunneled_media(ptr::null_mut(), ptr::null_mut(), ptr::null_mut(), 0),
            0
        );
    }
}

#[test]
fn token_broker_req_id_and_stale_rejection() {
    let cfg = default_cfg(1);
    // SAFETY: The config storage and any codec array live through this call.
    let h = unsafe { qa_signal_new(&cfg) };
    let u = CString::new("sfu.example.com:4433").unwrap();
    let cid = CString::new("default:tok").unwrap();
    assert_eq!(
        // SAFETY: The test owns the handle and keeps join arguments live through the call.
        unsafe { qa_signal_join(h, u.as_ptr(), cid.as_ptr(), ptr::null(), 0, ptr::null(), 0) },
        0
    );
    let cmds = drain_cmds(h);
    let req = cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_REQUEST_TOKEN)
        .unwrap();
    let req_id = req.0.req_id;
    assert!(req_id > 0);

    // Stale/wrong req_id must be ignored.
    let jwt = b"jwt-fresh";
    // SAFETY: Token storage remains live through the call.
    assert!(!unsafe { qa_signal_supply_token(h, req_id + 99, jwt.as_ptr(), jwt.len(), 10) });
    // SAFETY: The test owns the live handle for this call.
    assert!(!unsafe { qa_signal_fail_token(h, req_id + 99, 10) });

    // Matching req_id triggers Dial.
    // SAFETY: Token storage remains live through the call.
    assert!(unsafe { qa_signal_supply_token(h, req_id, jwt.as_ptr(), jwt.len(), 20) });
    let cmds2 = drain_cmds(h);
    assert!(cmds2.iter().any(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL));
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };
}

#[test]
fn attached_event_media_route_and_zero_copy_datagram() {
    let (h, link_id) = new_and_join_quic("sfu.example.com:4433", b"jwt-1", 0);
    feed_event_chunked(
        h,
        link_id,
        &make_attached("s1", 1, 1, 0x1001, 0x1002),
        5,
        10,
    );
    feed_event_chunked(
        h,
        link_id,
        &make_audio_snapshot(1, 1, 0x1001, 0x1002),
        7,
        11,
    );

    let events = drain_events(h);
    let att = events
        .iter()
        .find(|e| e.contains("\"type\":\"attached\""))
        .unwrap();
    assert!(att.contains("\"url\":\"sfu.example.com:4433\""), "{att}");
    assert!(att.contains("\"transport\":\"quic\""), "{att}");
    assert!(att.contains("\"media_capable\":true"), "{att}");
    assert!(att.contains("\"can_publish_audio\":true"), "{att}");
    // SAFETY: The test owns the live handle for this call.
    assert!(unsafe { qa_signal_media_capable(h) });
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_active_transport(h) }, 1);

    // Snapshot preserves joined_at_offset_seconds and encodes non-UTF8 custom as base64.
    let snap = events
        .iter()
        .find(|e| e.contains("\"type\":\"state_snapshot\""))
        .unwrap();
    assert!(snap.contains("\"joined_at_offset_seconds\":12"), "{snap}");
    assert!(snap.contains("\"custom_b64\":\"/wD+\""), "{snap}");

    // resolve_ssrc_media classifies Opus primary, RTX, and RED accurately.
    let mut route = QASignalTrackRoute::default();
    // SAFETY: `route` is aligned and writable for the call.
    assert!(unsafe { qa_signal_resolve_ssrc_media(h, 0x1001, 111, &mut route) });
    assert_eq!(route.participant_id, 2);
    assert_eq!(route.track_id, 7);
    assert_eq!(route.receiver_id, 42);
    assert_eq!(route.track_type, TrackType::Audio.to_u32());
    assert_eq!(route.codec, CodecId::Opus.to_u32());
    assert_eq!(route.payload_type, 111);
    assert!(!route.is_rtx);
    assert!(!route.is_red);

    // SAFETY: `route` is aligned and writable for the call.
    assert!(unsafe { qa_signal_resolve_ssrc_media(h, 0x1001, 63, &mut route) });
    assert!(route.is_red);

    // SAFETY: `route` is aligned and writable for the call.
    assert!(unsafe { qa_signal_resolve_ssrc_media(h, 0x1002, 112, &mut route) });
    assert!(route.is_rtx);

    // Zero-copy classify_datagram borrows directly from caller buffer.
    let mut rtp = [0u8; 32];
    // SAFETY: The arrays are live and invalid capacities are rejected before use.
    let rtp_len = unsafe {
        qa_signal_pack_rtp(
            111,
            true,
            9,
            960,
            0x1001,
            b"opus".as_ptr(),
            4,
            rtp.as_mut_ptr(),
            rtp.len(),
        )
    };
    let mut dg = Vec::new();
    encode_flow_into(FLOW_RTP, &rtp[..rtp_len], &mut dg).unwrap();

    let mut res = QASignalDatagramResult {
        kind: 0,
        link_id: 0,
        generation: 0,
        ssrc: 0,
        payload_type: 0,
        has_route: false,
        _pad: [0; 2],
        route: QASignalTrackRoute::default(),
        payload: ptr::null(),
        payload_len: 0,
    };
    // SAFETY: The datagram and result storage remain live throughout classification.
    let kind = unsafe { qa_signal_classify_datagram(h, link_id, dg.as_ptr(), dg.len(), &mut res) };
    assert_eq!(kind, QA_SIGNAL_DG_RTP);
    assert!(res.has_route);
    assert_eq!(res.route.receiver_id, 42);
    assert_eq!(res.route.codec, CodecId::Opus.to_u32());
    assert_eq!(res.payload_len, rtp_len);
    let base = dg.as_ptr() as usize;
    let p = res.payload as usize;
    assert!(
        p >= base && p + res.payload_len <= base + dg.len(),
        "not zero-copy"
    );

    // CustomEvent datagram emits binary QA_SIGNAL_CMD_CUSTOM_EVENT.
    let mut ce_payload = Vec::new();
    media_signal::proto::encode_custom_event_payload_into(
        "call.telemetry",
        b"{}",
        false,
        &mut ce_payload,
    )
    .unwrap();
    let mut ce_dg = Vec::new();
    encode_flow_into(FLOW_EPHEMERAL, &ce_payload, &mut ce_dg).unwrap();
    let k2 =
        // SAFETY: The datagram and result storage remain live throughout classification.
        unsafe { qa_signal_classify_datagram(h, link_id, ce_dg.as_ptr(), ce_dg.len(), &mut res) };
    assert_eq!(k2, QA_SIGNAL_DG_CUSTOM_EVENT);
    let cmds = drain_cmds(h);
    assert_eq!(cmds.len(), 1);
    assert_eq!(cmds[0].0.kind, QA_SIGNAL_CMD_CUSTOM_EVENT);
    let dec = media_signal::proto::decode_custom_event(&cmds[0].1, false).unwrap();
    assert_eq!(dec.name, "call.telemetry");
    assert_eq!(dec.data, b"{}");
    assert!(drain_events(h).is_empty());

    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };
}

#[test]
fn ws_unframed_message_path() {
    let cfg = default_cfg(3); // WS
                              // SAFETY: Config storage lives through this call.
    let h = unsafe { qa_signal_new(&cfg) };
    let u = CString::new("wss://sfu.example.com/signal/v2").unwrap();
    let cid = CString::new("default:ws").unwrap();
    let tok = b"jwt-ws";
    assert_eq!(
        // SAFETY: The test owns the handle and keeps join arguments live through the call.
        unsafe {
            qa_signal_join(
                h,
                u.as_ptr(),
                cid.as_ptr(),
                tok.as_ptr(),
                tok.len(),
                ptr::null(),
                0,
            )
        },
        0
    );
    let cmds = drain_cmds(h);
    let link_id = cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
        .unwrap()
        .0
        .link_id;
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_on_link_connected(h, link_id, 5) };
    let _ = drain_cmds(h);

    let mut raw_att = Vec::new();
    make_attached("s-ws", 1, 0, 0, 0)
        .encode_frame_into(&mut raw_att)
        .unwrap();
    // SAFETY: The message storage stays live for the call.
    unsafe { qa_signal_on_ws_message(h, link_id, raw_att.as_ptr(), raw_att.len(), 10) };
    let events = drain_events(h);
    let att = events
        .iter()
        .find(|e| e.contains("\"type\":\"attached\""))
        .unwrap();
    assert!(att.contains("\"transport\":\"ws\""), "{att}");
    assert!(att.contains("\"media_capable\":true"), "{att}");
    assert!(att.contains("\"can_publish_audio\":true"), "{att}");
    // SAFETY: The test owns the live handle for this call.
    assert!(unsafe { qa_signal_media_capable(h) });
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_active_link_id(h) }, link_id);

    // Outbound WS media emits raw [flow_id][payload] (no varint length prefix).
    let mut rtp = [0u8; 32];
    // SAFETY: The arrays are live and invalid capacities are rejected before use.
    let rtp_len = unsafe {
        qa_signal_pack_rtp(
            111,
            true,
            1,
            960,
            0x2002,
            b"ws-opus".as_ptr(),
            7,
            rtp.as_mut_ptr(),
            rtp.len(),
        )
    };
    // SAFETY: The packet storage stays live through the call.
    assert!(unsafe { qa_signal_send_rtp(h, rtp.as_ptr(), rtp_len) });
    let ws_cmds = drain_cmds(h);
    let ws_media = ws_cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_SEND_STREAM)
        .unwrap();
    assert_eq!(ws_media.0.transport, 3);
    assert_eq!(ws_media.1[0], FLOW_RTP as u8);
    assert_eq!(&ws_media.1[1..], &rtp[..rtp_len]);

    // Inbound WS tunneled media (raw [flow_id][payload]) queues for poll_tunneled_media -> classify_datagram.
    feed_ws_media_and_verify(h, link_id, &ws_media.1);

    // Reserved flow IDs (0x04..0x07) are ignored safely.
    for reserved in 0x04u8..=0x07u8 {
        let frame = [reserved, 0xaa, 0xbb, 0xcc];
        // SAFETY: The message storage stays live for the call.
        unsafe { qa_signal_on_ws_message(h, link_id, frame.as_ptr(), frame.len(), 12) };
        let mut out_link = 0u32;
        let mut buf = [0u8; 1500];
        assert_eq!(
            // SAFETY: The test supplies writable outputs or a null probe.
            unsafe { qa_signal_poll_tunneled_media(h, &mut out_link, buf.as_mut_ptr(), buf.len()) },
            0
        );
    }

    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };
}

fn feed_ws_media_and_verify(h: *mut QASignal, link_id: u32, raw_media: &[u8]) {
    // SAFETY: The message storage stays live for the call.
    unsafe { qa_signal_on_ws_message(h, link_id, raw_media.as_ptr(), raw_media.len(), 11) };
    let mut out_link = core::mem::MaybeUninit::<u32>::uninit();
    let mut buf = [0u8; 1500];
    // SAFETY: The test supplies writable outputs or a null probe.
    let n = unsafe {
        qa_signal_poll_tunneled_media(h, out_link.as_mut_ptr(), buf.as_mut_ptr(), buf.len())
    };
    assert_eq!(n, raw_media.len());
    // SAFETY: The preceding ABI call initialized this output.
    assert_eq!(unsafe { out_link.assume_init() }, link_id);
    assert_eq!(&buf[..n], raw_media);

    let mut res = core::mem::MaybeUninit::<QASignalDatagramResult>::uninit();
    let kind =
        // SAFETY: The datagram and result storage remain live throughout classification.
        unsafe { qa_signal_classify_datagram(h, link_id, buf.as_ptr(), n, res.as_mut_ptr()) };
    assert_eq!(kind, QA_SIGNAL_DG_RTP);
    // SAFETY: The preceding ABI call initialized this output.
    let res = unsafe { res.assume_init() };
    assert_eq!(res.ssrc, 0x2002);
    assert_eq!(res.payload_type, 111);
    assert_eq!(res.payload_len, raw_media.len() - 1);
}

#[test]
fn tcp_tunneled_media_outbound_inbound_and_small_buf() {
    let cfg = default_cfg(2); // TCP
                              // SAFETY: Config storage lives through this call.
    let h = unsafe { qa_signal_new(&cfg) };
    let u = CString::new("sfu.example.com:4433").unwrap();
    let cid = CString::new("default:tcp").unwrap();
    let tok = b"jwt-tcp";
    assert_eq!(
        // SAFETY: The test owns the handle and keeps join arguments live through the call.
        unsafe {
            qa_signal_join(
                h,
                u.as_ptr(),
                cid.as_ptr(),
                tok.as_ptr(),
                tok.len(),
                ptr::null(),
                0,
            )
        },
        0
    );
    let cmds = drain_cmds(h);
    let link_id = cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
        .unwrap()
        .0
        .link_id;
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_on_link_connected(h, link_id, 5) };
    let _ = drain_cmds(h);

    feed_event_chunked(h, link_id, &make_attached("s-tcp", 1, 1, 0x3003, 0), 7, 10);
    let events = drain_events(h);
    let att = events
        .iter()
        .find(|e| e.contains("\"type\":\"attached\""))
        .unwrap();
    assert!(att.contains("\"transport\":\"tcp\""), "{att}");
    assert!(att.contains("\"media_capable\":true"), "{att}");
    assert!(att.contains("\"can_publish_audio\":true"), "{att}");
    // SAFETY: The test owns the live handle for this call.
    assert!(unsafe { qa_signal_media_capable(h) });
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_active_transport(h) }, 2);
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_active_link_id(h) }, link_id);

    // Outbound TCP RTP emits varint-length-prefixed [FLOW_RTP][rtp].
    let mut rtp = [0u8; 32];
    // SAFETY: The arrays are live and invalid capacities are rejected before use.
    let rtp_len = unsafe {
        qa_signal_pack_rtp(
            111,
            false,
            7,
            1920,
            0x3003,
            b"tcp-opus".as_ptr(),
            8,
            rtp.as_mut_ptr(),
            rtp.len(),
        )
    };
    // SAFETY: The packet storage stays live through the call.
    assert!(unsafe { qa_signal_send_rtp(h, rtp.as_ptr(), rtp_len) });
    let tcp_cmds = drain_cmds(h);
    let tcp_media = tcp_cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_SEND_STREAM)
        .unwrap();
    assert_eq!(tcp_media.0.transport, 2);
    let UvarintRead::Complete(frame_len, hdr_len) = decode_uvarint(&tcp_media.1) else {
        panic!("expected varint-framed TCP media");
    };
    assert_eq!(frame_len as usize, 1 + rtp_len);
    assert_eq!(tcp_media.1[hdr_len], FLOW_RTP as u8);
    assert_eq!(&tcp_media.1[hdr_len + 1..], &rtp[..rtp_len]);

    // Inbound TCP tunneled RTP fed chunk-by-chunk pops via poll_tunneled_media and classifies.
    for part in tcp_media.1.chunks(3) {
        // SAFETY: The input chunk stays live until the call returns.
        unsafe { qa_signal_on_stream_bytes(h, link_id, part.as_ptr(), part.len(), 11) };
    }
    let mut out_link = core::mem::MaybeUninit::<u32>::uninit();
    let mut buf = [0u8; 1500];
    // SAFETY: The test supplies writable outputs or a null probe.
    let n = unsafe {
        qa_signal_poll_tunneled_media(h, out_link.as_mut_ptr(), buf.as_mut_ptr(), buf.len())
    };
    assert_eq!(n, 1 + rtp_len);
    // SAFETY: The preceding ABI call initialized this output.
    assert_eq!(unsafe { out_link.assume_init() }, link_id);
    assert_eq!(&buf[..n], &tcp_media.1[hdr_len..]);

    let mut res = core::mem::MaybeUninit::<QASignalDatagramResult>::uninit();
    let kind =
        // SAFETY: The datagram and result storage remain live throughout classification.
        unsafe { qa_signal_classify_datagram(h, link_id, buf.as_ptr(), n, res.as_mut_ptr()) };
    assert_eq!(kind, QA_SIGNAL_DG_RTP);
    // SAFETY: The preceding ABI call initialized this output.
    let res = unsafe { res.assume_init() };
    assert_eq!(res.ssrc, 0x3003);
    assert_eq!(res.payload_type, 111);

    // Small buffer returns required length without consuming the frame or touching out_link_id.
    // SAFETY: The input chunk stays live until the call returns.
    unsafe { qa_signal_on_stream_bytes(h, link_id, tcp_media.1.as_ptr(), tcp_media.1.len(), 13) };
    let mut tiny = [0u8; 4];
    let mut ol = 99u32;
    assert_eq!(
        // SAFETY: The test supplies writable outputs or a null probe.
        unsafe { qa_signal_poll_tunneled_media(h, &mut ol, tiny.as_mut_ptr(), tiny.len()) },
        1 + rtp_len
    );
    assert_eq!(ol, 99);
    assert_eq!(
        // SAFETY: The test supplies writable outputs or a null probe.
        unsafe { qa_signal_poll_tunneled_media(h, &mut ol, core::ptr::null_mut(), 0) },
        1 + rtp_len
    );
    assert_eq!(ol, 99);
    assert_eq!(
        // SAFETY: The test supplies writable outputs or a null probe.
        unsafe { qa_signal_poll_tunneled_media(h, &mut ol, buf.as_mut_ptr(), buf.len()) },
        1 + rtp_len
    );
    assert_eq!(ol, link_id);

    // Outbound TCP RTCP works and validates.
    let mut sr = [0u8; 28];
    sr[0] = 0x80;
    sr[1] = 200;
    sr[3] = 6;
    // SAFETY: The packet storage stays live through the call.
    assert!(unsafe { qa_signal_send_rtcp(h, sr.as_ptr(), sr.len()) });
    let rtcp_cmds = drain_cmds(h);
    let rtcp_frame = rtcp_cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_SEND_STREAM)
        .unwrap();
    let UvarintRead::Complete(rtcp_len, rtcp_hdr) = decode_uvarint(&rtcp_frame.1) else {
        panic!("expected varint-framed TCP RTCP");
    };
    assert_eq!(rtcp_len as usize, 1 + sr.len());
    assert_eq!(rtcp_frame.1[rtcp_hdr], FLOW_RTCP as u8);

    // Reserved tunneled flow IDs (0x04..=0x07) over TCP are silently ignored without closing.
    let _ = drain_events(h);
    let _ = drain_cmds(h);
    let mut framed = Vec::new();
    media_signal::wire::write_varint_frame_into(&[0x04, 0xde, 0xad], &mut framed).unwrap();
    // SAFETY: The input chunk stays live until the call returns.
    unsafe { qa_signal_on_stream_bytes(h, link_id, framed.as_ptr(), framed.len(), 14) };
    let mut ol = 0u32;
    assert_eq!(
        // SAFETY: The test supplies writable outputs or a null probe.
        unsafe { qa_signal_poll_tunneled_media(h, &mut ol, buf.as_mut_ptr(), buf.len()) },
        0
    );
    assert!(!drain_events(h)
        .iter()
        .any(|e| e.contains("event_decode_failed")));
    assert!(!drain_cmds(h)
        .iter()
        .any(|(c, _)| c.kind == QA_SIGNAL_CMD_CLOSE_LINK));

    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };
}

#[test]
fn regression_fixes_via_shared_engine() {
    // 1. Pre-Attached CallState snapshot is staged and committed with cursor (1, 4).
    let (h, link_id) = new_and_join_quic("sfu.example.com:4433", b"jwt-1", 0);
    feed_event_chunked(h, link_id, &make_audio_snapshot(1, 4, 0x2001, 0), 32, 10);
    feed_event_chunked(h, link_id, &make_attached("s1", 1, 4, 0x2001, 0), 32, 11);
    assert!(drain_events(h)
        .iter()
        .any(|e| e.contains("\"type\":\"state_snapshot\"")
            && e.contains("\"epoch\":1,\"version\":4")));
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };

    // 2. Source Close(REPLACED) during handover keeps candidate alive and attaches cleanly.
    let (h, link_id) = new_and_join_quic("sfu.example.com:4433", b"jwt-1", 0);
    feed_event_chunked(h, link_id, &make_attached("s1", 1, 0, 0, 0), 32, 10);
    let _ = drain_events(h);
    let _ = drain_cmds(h);
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_network_changed(h, 20) };
    let cmds = drain_cmds(h);
    let cand_id = cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
        .unwrap()
        .0
        .link_id;
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_on_link_connected(h, cand_id, 25) };
    let _ = drain_cmds(h);
    feed_event_chunked(
        h,
        link_id,
        &SfuEvent::Close(Close {
            code: CloseCode::Replaced,
        }),
        32,
        30,
    );
    // SAFETY: The test owns the live handle for this call.
    assert_ne!(unsafe { qa_signal_state(h) }, 5);
    feed_event_chunked(h, cand_id, &make_attached("s1", 1, 0, 0, 0), 32, 35);
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_state(h) }, 2); // Attached
                                                  // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };

    // 3. Reconnect without snapshot sends Resume(0, 0).
    let (h, link_id) = new_and_join_quic("sfu.example.com:4433", b"jwt-1", 0);
    feed_event_chunked(h, link_id, &make_attached("s1", 1, 0, 0, 0), 32, 10);
    let _ = drain_cmds(h);
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_on_link_failed(h, link_id, CloseCode::Unavailable.to_u32(), 20) };
    let mut cmds = drain_cmds(h);
    if !cmds.iter().any(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL) {
        // SAFETY: The test owns the live handle for this call.
        unsafe { qa_signal_tick(h, 100) };
        cmds = drain_cmds(h);
    }
    let link2 = cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
        .unwrap()
        .0
        .link_id;
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_on_link_connected(h, link2, 105) };
    let cmds2 = drain_cmds(h);
    let send = cmds2
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_SEND_STREAM)
        .unwrap();
    if let SfuRequest::Attach(a) = decode_framed_req(&send.1) {
        if let Some(AttachMode::Resume(r)) = a.mode {
            assert_eq!((r.epoch, r.state_version), (0, 0));
        } else {
            panic!("expected Resume");
        }
    } else {
        panic!("expected Attach");
    }
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };

    // 4. State gap triggers replacement dial rather than Attach on established link.
    let (h, link_id) = new_and_join_quic("sfu.example.com:4433", b"jwt-1", 0);
    feed_event_chunked(h, link_id, &make_attached("s1", 1, 0, 0, 0), 32, 10);
    feed_event_chunked(h, link_id, &make_audio_snapshot(1, 1, 0x3001, 0), 32, 11);
    let _ = drain_cmds(h);
    let gap = SfuEvent::CallState(CallState {
        epoch: 1,
        version: 2,
        is_snapshot: false,
        chunk_index: 1, // discontinuous chunk sequence triggers ResyncNeeded
        more_chunks: false,
        ..Default::default()
    });
    feed_event_chunked(h, link_id, &gap, 32, 12);
    let gap_cmds = drain_cmds(h);
    assert!(gap_cmds
        .iter()
        .any(|(c, _)| c.kind == QA_SIGNAL_CMD_CLOSE_LINK));
    assert!(gap_cmds.iter().any(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL));
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };

    // 5. Migrate triggers candidate dial; Migrate to ws:// rejected.
    let (h, link_id) = new_and_join_quic("sfu.example.com:4433", b"jwt-1", 0);
    feed_event_chunked(h, link_id, &make_attached("s1", 1, 0, 0, 0), 32, 10);
    let _ = drain_cmds(h);
    feed_event_chunked(
        h,
        link_id,
        &SfuEvent::Migrate(Migrate {
            url: "ws://sfu.example.com/signal/v2".into(),
            resume_token: b"t".to_vec(),
            deadline_ms: 500,
            reason: GoAwayReason::ShuttingDown,
        }),
        32,
        15,
    );
    assert!(drain_cmds(h).is_empty());
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };
}

#[test]
fn media_framing_rejects_bad_rtp_and_rtcp() {
    let mut out = [0u8; 64];
    // Reject PT > 127.
    assert_eq!(
        // SAFETY: The arrays are live and invalid capacities are rejected before use.
        unsafe {
            qa_signal_pack_rtp(
                128,
                false,
                1,
                0,
                1,
                b"x".as_ptr(),
                1,
                out.as_mut_ptr(),
                out.len(),
            )
        },
        0
    );
    // Valid RTCP SR passes; invalid PT fails.
    let mut sr = [0u8; 28];
    sr[0] = 0x80;
    sr[1] = 200; // SR
    sr[3] = 6; // (6+1)*4 = 28 bytes
               // SAFETY: The test lends a live packet for validation.
    assert!(unsafe { qa_signal_validate_rtcp(sr.as_ptr(), sr.len()) });
    sr[1] = 96; // RTP PT, not RTCP
                // SAFETY: The test lends a live packet for validation.
    assert!(!unsafe { qa_signal_validate_rtcp(sr.as_ptr(), sr.len()) });
}

#[test]
fn active_link_id_snapshots_and_deltas_and_uninit_out_params() {
    use core::mem::MaybeUninit;

    // 1. Both wants_state_snapshots and wants_state_deltas emit snapshots AND incremental deltas
    //    without suppressing snapshots or labeling snapshot-shaped deltas with "upserted".
    let mut both_cfg = default_cfg(1);
    both_cfg.wants_state_snapshots = true;
    both_cfg.wants_state_deltas = true;
    // SAFETY: The config storage and any codec array live through this call.
    let h = unsafe { qa_signal_new(&both_cfg) };
    let u = CString::new("sfu.example.com:4433").unwrap();
    let cid = CString::new("default:both").unwrap();
    let tok = b"jwt-both";
    assert_eq!(
        // SAFETY: The test owns the handle and keeps join arguments live through the call.
        unsafe {
            qa_signal_join(
                h,
                u.as_ptr(),
                cid.as_ptr(),
                tok.as_ptr(),
                tok.len(),
                ptr::null(),
                0,
            )
        },
        0
    );
    let cmds = drain_cmds(h);
    let primary_id = cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
        .unwrap()
        .0
        .link_id;
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_active_link_id(h) }, 0);
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_on_link_connected(h, primary_id, 5) };
    let _ = drain_cmds(h);
    feed_event_chunked(
        h,
        primary_id,
        &make_attached("s-both", 1, 1, 0x4001, 0),
        32,
        10,
    );
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_active_link_id(h) }, primary_id);

    // Initial snapshot commit: single state_snapshot with "participants".
    feed_event_chunked(h, primary_id, &make_audio_snapshot(1, 1, 0x4001, 0), 32, 11);
    let ev1 = drain_events(h);
    let snaps1: Vec<_> = ev1
        .iter()
        .filter(|e| e.contains("\"type\":\"state_snapshot\""))
        .collect();
    assert_eq!(snaps1.len(), 1, "events: {ev1:?}");
    assert!(snaps1[0].contains("\"participants\":["), "{}", snaps1[0]);
    assert!(!snaps1[0].contains("\"upserted\""), "{}", snaps1[0]);

    // Incremental delta commit: emits BOTH state_snapshot (participants) AND state_delta (upserted/removed).
    let delta_ev = SfuEvent::CallState(CallState {
        epoch: 1,
        version: 2,
        is_snapshot: false,
        removed_participant_ids: vec![2],
        ..Default::default()
    });
    feed_event_chunked(h, primary_id, &delta_ev, 32, 12);
    let ev2 = drain_events(h);
    assert!(
        ev2.iter()
            .any(|e| e.contains("\"type\":\"state_snapshot\"") && e.contains("\"participants\":[")),
        "missing state_snapshot on delta commit: {ev2:?}"
    );
    assert!(
        ev2.iter().any(|e| e.contains("\"type\":\"state_delta\"")
            && e.contains("\"upserted\":[")
            && e.contains("\"removed\":[2]")),
        "missing state_delta on delta commit: {ev2:?}"
    );

    // 2. active_link_id stays on the primary link during handover even after candidate connects.
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_network_changed(h, 20) };
    let ho_cmds = drain_cmds(h);
    let cand_id = ho_cmds
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
        .unwrap()
        .0
        .link_id;
    assert_ne!(cand_id, primary_id);
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_on_link_connected(h, cand_id, 25) };
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_active_link_id(h) }, primary_id);

    // 3. Uninitialized C out-params work cleanly without forming &mut over uninit memory.
    let mut uninit_route = MaybeUninit::<QASignalTrackRoute>::uninit();
    // SAFETY: `route` is aligned and writable for the call.
    let _ = unsafe { qa_signal_resolve_ssrc(h, 0x4001, uninit_route.as_mut_ptr()) };
    let mut uninit_mroute = MaybeUninit::<QASignalTrackRoute>::uninit();
    // SAFETY: `route` is aligned and writable for the call.
    let _ = unsafe { qa_signal_resolve_ssrc_media(h, 0x4001, 111, uninit_mroute.as_mut_ptr()) };
    let mut uninit_cmd = MaybeUninit::<QASignalCommand>::uninit();
    // SAFETY: The handle is live and the command slot is writable.
    let kind = unsafe { qa_signal_poll_command(h, uninit_cmd.as_mut_ptr()) };
    // SAFETY: The preceding ABI call initialized this output.
    let cmd = unsafe { uninit_cmd.assume_init() };
    assert_eq!(cmd.kind, kind);
    let mut uninit_dg = MaybeUninit::<QASignalDatagramResult>::uninit();
    let sample_dg = [0u8; 1];
    // SAFETY: The datagram and result storage remain live throughout classification.
    let dg_kind = unsafe {
        qa_signal_classify_datagram(
            h,
            primary_id,
            sample_dg.as_ptr(),
            sample_dg.len(),
            uninit_dg.as_mut_ptr(),
        )
    };
    // SAFETY: The preceding ABI call initialized this output.
    let dg = unsafe { uninit_dg.assume_init() };
    assert_eq!(dg.kind, dg_kind);
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };

    // 4. Snapshot-shaped delta (deltas only) uses "participants" instead of "upserted".
    let mut delta_only = default_cfg(1);
    delta_only.wants_state_snapshots = false;
    delta_only.wants_state_deltas = true;
    // SAFETY: The config storage and any codec array live through this call.
    let h2 = unsafe { qa_signal_new(&delta_only) };
    assert_eq!(
        // SAFETY: The test owns the handle and keeps join arguments live through the call.
        unsafe {
            qa_signal_join(
                h2,
                u.as_ptr(),
                cid.as_ptr(),
                tok.as_ptr(),
                tok.len(),
                ptr::null(),
                0,
            )
        },
        0
    );
    let cmds2 = drain_cmds(h2);
    let link2 = cmds2
        .iter()
        .find(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
        .unwrap()
        .0
        .link_id;
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_on_link_connected(h2, link2, 5) };
    let _ = drain_cmds(h2);
    feed_event_chunked(h2, link2, &make_attached("s-d", 1, 1, 0x5001, 0), 32, 10);
    feed_event_chunked(h2, link2, &make_audio_snapshot(1, 1, 0x5001, 0), 32, 11);
    let ev_d = drain_events(h2);
    let snap_d = ev_d
        .iter()
        .find(|e| e.contains("\"type\":\"state_snapshot\""))
        .unwrap();
    assert!(snap_d.contains("\"participants\":["), "{snap_d}");
    assert!(!snap_d.contains("\"upserted\""), "{snap_d}");
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h2) };
}

#[test]
fn custom_event_reliable_and_unreliable_all_transports() {
    // Null handle / args / unattached rejection.
    let valid_name = CString::new("ping").unwrap();
    assert_eq!(
        // SAFETY: The event name and data are null or owned by the test for the call.
        unsafe { qa_signal_send_event(ptr::null_mut(), valid_name.as_ptr(), ptr::null(), 0, true) },
        -1
    );
    let cfg_unjoined = default_cfg(1);
    // SAFETY: The config storage and any codec array live through this call.
    let hunj = unsafe { qa_signal_new(&cfg_unjoined) };
    assert_eq!(
        // SAFETY: The event name and data are null or owned by the test for the call.
        unsafe { qa_signal_send_event(hunj, ptr::null(), ptr::null(), 0, true) },
        -1
    );
    assert_eq!(
        // SAFETY: The event name and data are null or owned by the test for the call.
        unsafe { qa_signal_send_event(hunj, valid_name.as_ptr(), ptr::null(), 4, true) },
        -1
    );
    assert_eq!(
        // SAFETY: The event name and data are null or owned by the test for the call.
        unsafe { qa_signal_send_event(hunj, valid_name.as_ptr(), ptr::null(), 0, true) },
        -2
    );
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(hunj) };

    // Test modes: 1 = QUIC, 2 = TCP, 3 = WS
    for mode in [1u32, 2u32, 3u32] {
        let cfg = default_cfg(mode);
        // SAFETY: The config storage and any codec array live through this call.
        let h = unsafe { qa_signal_new(&cfg) };
        assert!(!h.is_null());
        let url = if mode == 3 {
            "wss://sfu.example.com/signal/v2"
        } else {
            "sfu.example.com:4433"
        };
        let u = CString::new(url).unwrap();
        let cid = CString::new("default:custom-ev").unwrap();
        let tok = b"jwt-ev";
        assert_eq!(
            // SAFETY: The test owns the handle and keeps join arguments live through the call.
            unsafe {
                qa_signal_join(
                    h,
                    u.as_ptr(),
                    cid.as_ptr(),
                    tok.as_ptr(),
                    tok.len(),
                    ptr::null(),
                    0,
                )
            },
            0
        );
        let cmds = drain_cmds(h);
        let link_id = cmds
            .iter()
            .find(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
            .unwrap()
            .0
            .link_id;
        // SAFETY: The test owns the live handle for this call.
        unsafe { qa_signal_on_link_connected(h, link_id, 5) };
        let _ = drain_cmds(h);

        let attached = make_attached("s-ev", 1, 1, 0x6001, 0);
        if mode == 3 {
            let mut raw = Vec::new();
            attached.encode_frame_into(&mut raw).unwrap();
            // SAFETY: The message storage stays live for the call.
            unsafe { qa_signal_on_ws_message(h, link_id, raw.as_ptr(), raw.len(), 10) };
        } else {
            feed_event_chunked(h, link_id, &attached, 32, 10);
        }
        let _ = drain_cmds(h);
        let _ = drain_events(h);

        // Bounds checks while attached.
        let empty = CString::new("").unwrap();
        let long_name = CString::new("n".repeat(65)).unwrap();
        let ok_name = CString::new("evt.test\"1").unwrap();
        let too_big_rel = vec![0xAAu8; media_signal::proto::MAX_CUSTOM_EVENT_DATA + 1];
        let too_big_unrel = vec![0xBBu8; 1101];
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe { qa_signal_send_event(h, empty.as_ptr(), b"x".as_ptr(), 1, true) },
            -1
        );
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe { qa_signal_send_event(h, empty.as_ptr(), b"x".as_ptr(), 1, false) },
            -1
        );
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe { qa_signal_send_event(h, long_name.as_ptr(), b"x".as_ptr(), 1, true) },
            -1
        );
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe { qa_signal_send_event(h, long_name.as_ptr(), b"x".as_ptr(), 1, false) },
            -1
        );
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe {
                qa_signal_send_event(
                    h,
                    ok_name.as_ptr(),
                    too_big_rel.as_ptr(),
                    too_big_rel.len(),
                    true,
                )
            },
            -1
        );
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe {
                qa_signal_send_event(h, ok_name.as_ptr(), too_big_unrel.as_ptr(), 1101, false)
            },
            -1
        );

        // Outbound reliable with empty data (NULL pointer) and binary data.
        let max_name = CString::new("a".repeat(64)).unwrap();
        let rel_payload = vec![0x00u8, 0xff, 0x10, b'"', b'\\'];
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe { qa_signal_send_event(h, max_name.as_ptr(), ptr::null(), 0, true) },
            QA_SIGNAL_OK
        );
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe {
                qa_signal_send_event(
                    h,
                    ok_name.as_ptr(),
                    rel_payload.as_ptr(),
                    rel_payload.len(),
                    true,
                )
            },
            QA_SIGNAL_OK
        );

        // Outbound unreliable (max 1100 bytes).
        let unrel_payload = vec![0x42u8; 1100];
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe {
                qa_signal_send_event(
                    h,
                    ok_name.as_ptr(),
                    unrel_payload.as_ptr(),
                    unrel_payload.len(),
                    false,
                )
            },
            QA_SIGNAL_OK
        );

        let out_cmds = drain_cmds(h);
        let mut saw_empty_rel = false;
        let mut saw_rel = false;
        let mut saw_unrel = false;
        for (c, bytes) in out_cmds {
            match (mode, c.kind) {
                (1, QA_SIGNAL_CMD_SEND_DATAGRAM) => {
                    assert_eq!(bytes[0], FLOW_EPHEMERAL as u8);
                    let ev = media_signal::proto::decode_custom_event(&bytes[1..], false).unwrap();
                    assert_eq!(
                        ev,
                        CustomEvent {
                            name: "evt.test\"1".into(),
                            data: unrel_payload.clone(),
                        }
                    );
                    saw_unrel = true;
                }
                (1, QA_SIGNAL_CMD_SEND_STREAM) | (2, QA_SIGNAL_CMD_SEND_STREAM) => {
                    let payload = match decode_uvarint(&bytes) {
                        UvarintRead::Complete(len, n) => {
                            assert_eq!(len as usize, bytes.len() - n);
                            &bytes[n..]
                        }
                        other => panic!("bad varint: {other:?}"),
                    };
                    if mode == 2 && payload.first() == Some(&(FLOW_EPHEMERAL as u8)) {
                        let ev =
                            media_signal::proto::decode_custom_event(&payload[1..], false).unwrap();
                        assert_eq!(
                            ev,
                            CustomEvent {
                                name: "evt.test\"1".into(),
                                data: unrel_payload.clone(),
                            }
                        );
                        saw_unrel = true;
                    } else {
                        match SfuRequest::decode(payload).unwrap().unwrap() {
                            SfuRequest::CustomEvent(ev)
                                if ev.name == "a".repeat(64) && ev.data.is_empty() =>
                            {
                                saw_empty_rel = true;
                            }
                            SfuRequest::CustomEvent(ev)
                                if ev.name == "evt.test\"1" && ev.data == rel_payload =>
                            {
                                saw_rel = true;
                            }
                            other => panic!("unexpected req on mode {mode}: {other:?}"),
                        }
                    }
                }
                (3, QA_SIGNAL_CMD_SEND_STREAM) => {
                    if bytes.first() == Some(&(FLOW_EPHEMERAL as u8)) {
                        let ev =
                            media_signal::proto::decode_custom_event(&bytes[1..], false).unwrap();
                        assert_eq!(
                            ev,
                            CustomEvent {
                                name: "evt.test\"1".into(),
                                data: unrel_payload.clone(),
                            }
                        );
                        saw_unrel = true;
                    } else {
                        match SfuRequest::decode(&bytes).unwrap().unwrap() {
                            SfuRequest::CustomEvent(ev)
                                if ev.name == "a".repeat(64) && ev.data.is_empty() =>
                            {
                                saw_empty_rel = true;
                            }
                            SfuRequest::CustomEvent(ev)
                                if ev.name == "evt.test\"1" && ev.data == rel_payload =>
                            {
                                saw_rel = true;
                            }
                            other => panic!("unexpected req on ws: {other:?}"),
                        }
                    }
                }
                _ => panic!("unexpected cmd mode={mode} kind={}", c.kind),
            }
        }
        assert!(
            saw_empty_rel && saw_rel && saw_unrel,
            "mode={mode} empty={saw_empty_rel} rel={saw_rel} unrel={saw_unrel}"
        );

        // Inbound reliable CustomEvent.
        let in_rel = CustomEvent {
            name: "chat\"\\msg".into(),
            data: b"\x00\x01\xfe\xffhello".to_vec(),
        };
        let in_rel_ev = SfuEvent::CustomEvent(in_rel.clone());
        if mode == 3 {
            let mut raw = Vec::new();
            in_rel_ev.encode_frame_into(&mut raw).unwrap();
            // SAFETY: The message storage stays live for the call.
            unsafe { qa_signal_on_ws_message(h, link_id, raw.as_ptr(), raw.len(), 20) };
        } else {
            feed_event_chunked(h, link_id, &in_rel_ev, 16, 20);
        }
        let cmds_rel = drain_cmds(h);
        assert_eq!(cmds_rel.len(), 1, "mode={mode}");
        assert_eq!(
            cmds_rel[0].0.kind, QA_SIGNAL_CMD_CUSTOM_EVENT,
            "mode={mode}"
        );
        let got_rel = media_signal::proto::decode_custom_event(&cmds_rel[0].1, true).unwrap();
        assert_eq!(got_rel, in_rel, "mode={mode}");
        assert!(
            drain_events(h).is_empty(),
            "mode={mode}: CustomEvent must be binary CMD, not JSON"
        );

        // Inbound FLOW_EPHEMERAL CustomEvent via qa_signal_classify_datagram.
        let in_eph = CustomEvent {
            name: "cursor".into(),
            data: vec![1, 2, 3, 4, 5],
        };
        let mut eph_payload = Vec::new();
        media_signal::proto::encode_custom_event_payload_into(
            &in_eph.name,
            &in_eph.data,
            false,
            &mut eph_payload,
        )
        .unwrap();
        let mut eph_dg = Vec::new();
        encode_flow_into(FLOW_EPHEMERAL, &eph_payload, &mut eph_dg).unwrap();
        let mut dg_out = QASignalDatagramResult {
            kind: 0,
            link_id: 0,
            generation: 0,
            ssrc: 0,
            payload_type: 0,
            has_route: false,
            _pad: [0; 2],
            route: QASignalTrackRoute::default(),
            payload: ptr::null(),
            payload_len: 0,
        };
        // SAFETY: The datagram and result storage remain live throughout classification.
        let kind = unsafe {
            qa_signal_classify_datagram(h, link_id, eph_dg.as_ptr(), eph_dg.len(), &mut dg_out)
        };
        assert_eq!(kind, QA_SIGNAL_DG_CUSTOM_EVENT, "mode={mode}");
        assert_eq!(dg_out.kind, QA_SIGNAL_DG_CUSTOM_EVENT, "mode={mode}");
        let cmds_eph = drain_cmds(h);
        assert_eq!(cmds_eph.len(), 1, "mode={mode}");
        assert_eq!(
            cmds_eph[0].0.kind, QA_SIGNAL_CMD_CUSTOM_EVENT,
            "mode={mode}"
        );
        let got_eph = media_signal::proto::decode_custom_event(&cmds_eph[0].1, false).unwrap();
        assert_eq!(got_eph, in_eph, "mode={mode}");
        assert!(drain_events(h).is_empty(), "mode={mode}");

        // Closed handle rejects with -3.
        // SAFETY: The test owns the live handle for this call.
        unsafe { qa_signal_leave(h, 30) };
        let _ = drain_cmds(h);
        let _ = drain_events(h);
        assert_eq!(
            // SAFETY: The event name and data are null or owned by the test for the call.
            unsafe { qa_signal_send_event(h, ok_name.as_ptr(), b"x".as_ptr(), 1, true) },
            -3
        );
        // SAFETY: The test releases its handle once after the last use.
        unsafe { qa_signal_free(h) };
    }
}

fn dialed(h: *mut QASignal) -> Vec<u32> {
    drain_cmds(h)
        .iter()
        .filter(|(c, _)| c.kind == QA_SIGNAL_CMD_DIAL)
        .map(|(c, _)| c.link_id)
        .collect()
}

#[test]
fn network_path_and_viability_reach_the_engine() {
    let wifi = CString::new("en0").unwrap();
    let cell = CString::new("pdp_ip0").unwrap();
    let addrs = CString::new("10.0.0.2,10.0.0.3").unwrap();
    let fewer = CString::new("10.0.0.3").unwrap();
    let bad_utf8 = CString::new(vec![0xff, 0xfe]).unwrap();
    let null = ptr::null();
    let attached = make_attached("s1", 1, 0, 0, 0);

    // Null handles and arguments are ignored.
    // SAFETY: The optional network strings remain live through the call.
    unsafe {
        qa_signal_network_path(ptr::null_mut(), true, wifi.as_ptr(), null, 0);
        qa_signal_on_link_viability(ptr::null_mut(), 1, false, 0);
    }

    // The path is the baseline, so reporting it changes nothing; losing an address does.
    let (h, link) = new_and_join_quic("sfu.example.com:4433", b"jwt", 0);
    feed_event_chunked(h, link, &attached, 32, 10);
    let _ = drain_cmds(h);
    // SAFETY: The optional network strings remain live through the call.
    unsafe {
        qa_signal_network_path(h, true, wifi.as_ptr(), addrs.as_ptr(), 1_000);
        qa_signal_network_path(h, true, wifi.as_ptr(), addrs.as_ptr(), 1_001);
    }
    assert!(dialed(h).is_empty());
    // SAFETY: The optional network strings remain live through the call.
    unsafe { qa_signal_network_path(h, true, wifi.as_ptr(), fewer.as_ptr(), 1_002) };
    assert_eq!(dialed(h).len(), 1);
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_state(h) }, 3, "handover");
    // Invalid text reads as unknown, never as undefined behavior.
    // SAFETY: The optional network strings remain live through the call.
    unsafe {
        qa_signal_network_path(h, true, bad_utf8.as_ptr(), bad_utf8.as_ptr(), 1_003);
        qa_signal_network_path(h, false, null, null, 1_004);
        qa_signal_free(h);
    }

    // An unviable, silent link is dropped after the grace period. Unknown links are ignored.
    let (h, link) = new_and_join_quic("sfu.example.com:4433", b"jwt", 0);
    feed_event_chunked(h, link, &attached, 32, 10);
    let _ = drain_cmds(h);
    // SAFETY: The test owns the live handle for this call.
    unsafe {
        qa_signal_on_link_viability(h, 9_999, false, 10_000);
        qa_signal_tick(h, 20_000);
    }
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_state(h) }, 2, "attached");
    // SAFETY: The test owns the live handle for this call.
    unsafe {
        qa_signal_on_link_viability(h, link, false, 20_000);
        qa_signal_tick(h, 24_999);
    }
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_state(h) }, 2, "attached");
    // SAFETY: The test owns the live handle for this call.
    unsafe { qa_signal_tick(h, 25_000) };
    // SAFETY: The test owns the live handle for this call.
    assert_eq!(unsafe { qa_signal_state(h) }, 4, "reconnecting");
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };

    // A path reported before the join is its baseline.
    let cfg = default_cfg(1); // QUIC
                              // SAFETY: Config storage lives through this call.
    let h = unsafe { qa_signal_new(&cfg) };
    let url = CString::new("sfu.example.com:4433").unwrap();
    let cid = CString::new("default:1").unwrap();
    // SAFETY: The optional network strings remain live through the call.
    unsafe {
        qa_signal_network_path(h, true, wifi.as_ptr(), null, 0);
        qa_signal_on_link_viability(h, 1, false, 0);
        assert_eq!(
            qa_signal_join(h, url.as_ptr(), cid.as_ptr(), b"jwt".as_ptr(), 3, null, 0),
            0
        );
    }
    assert_eq!(dialed(h).len(), 1);
    // SAFETY: The optional network strings remain live through the call.
    unsafe {
        qa_signal_network_path(h, true, wifi.as_ptr(), null, 500);
        qa_signal_tick(h, 500);
    }
    assert!(dialed(h).is_empty(), "same network as before the join");
    // SAFETY: The optional network strings remain live through the call.
    unsafe { qa_signal_network_path(h, true, cell.as_ptr(), null, 501) };
    assert_eq!(dialed(h).len(), 1);
    // SAFETY: The test releases its handle once after the last use.
    unsafe { qa_signal_free(h) };
}

#[test]
fn preconnect_reuses_idle_engine_preserves_pending_state_and_closes() {
    let cfg = default_cfg(3); // WS
                              // SAFETY: Config storage lives through this call.
    let h = unsafe { qa_signal_new(&cfg) };
    let url = CString::new("wss://sfu.example.com/signal/v2").unwrap();
    let bad_url = CString::new("http://invalid.example.com/signal/v2").unwrap();
    let cid = CString::new("default:preconn").unwrap();
    let wifi = CString::new("wifi").unwrap();
    let empty = CString::new("").unwrap();
    let null = core::ptr::null();

    // Null, empty, and invalid URLs fail without leaving a half-initialized engine.
    // SAFETY: All pointers are null or live NUL-terminated C strings.
    unsafe {
        assert_eq!(
            qa_signal_preconnect(core::ptr::null_mut(), url.as_ptr(), 0),
            -1
        );
        assert_eq!(qa_signal_preconnect(h, null, 0), -1);
        assert_eq!(qa_signal_preconnect(h, empty.as_ptr(), 0), -1);
        qa_signal_network_path(h, true, wifi.as_ptr(), null, 0);
        assert_eq!(qa_signal_preconnect(h, bad_url.as_ptr(), 1), -1);
        assert_eq!(qa_signal_preconnect(h, url.as_ptr(), 2), 0);
        assert_eq!(qa_signal_state(h), 0); // Idle
    }
    let dials = dialed(h);
    assert_eq!(dials.len(), 1);
    let dial_id = dials[0];

    // Joining reuses the preconnected link without a second Dial.
    // SAFETY: All pointers are live for this call.
    unsafe {
        qa_signal_on_link_connected(h, dial_id, 10);
        assert_eq!(qa_signal_state(h), 0); // Idle
        assert_eq!(
            qa_signal_join(h, url.as_ptr(), cid.as_ptr(), b"jwt".as_ptr(), 3, null, 20),
            0
        );
    }
    assert!(dialed(h).is_empty(), "join must reuse warm preconnect link");
    // SAFETY: Handle is live and owned by this test.
    unsafe { qa_signal_free(h) };

    // network_changed and leave while idle close the preconnect link; closed returns -2.
    // SAFETY: Config storage lives through this call.
    let h2 = unsafe { qa_signal_new(&cfg) };
    // SAFETY: All pointers are live for this call.
    unsafe {
        assert_eq!(qa_signal_preconnect(h2, url.as_ptr(), 0), 0);
        let id1 = dialed(h2)[0];
        qa_signal_network_changed(h2, 1);
        let mut saw_close1 = false;
        loop {
            let mut cmd = empty_cmd();
            let kind = qa_signal_poll_command(h2, &mut cmd);
            if kind == QA_SIGNAL_CMD_NONE {
                break;
            }
            if kind == QA_SIGNAL_CMD_CLOSE_LINK && cmd.link_id == id1 {
                saw_close1 = true;
            }
        }
        assert!(
            saw_close1,
            "network_changed must close idle preconnect link"
        );

        assert_eq!(qa_signal_preconnect(h2, url.as_ptr(), 2), 0);
        let id2 = dialed(h2)[0];
        qa_signal_leave(h2, 5);
        assert_eq!(qa_signal_state(h2), 5); // Closed
        let mut saw_close2 = false;
        loop {
            let mut cmd = empty_cmd();
            let kind = qa_signal_poll_command(h2, &mut cmd);
            if kind == QA_SIGNAL_CMD_NONE {
                break;
            }
            if kind == QA_SIGNAL_CMD_CLOSE_LINK && cmd.link_id == id2 {
                saw_close2 = true;
            }
        }
        assert!(saw_close2, "leave must close unused preconnect link");
        assert_eq!(qa_signal_preconnect(h2, url.as_ptr(), 6), -2);
        qa_signal_free(h2);
    }

    // A failed qa_signal_join that closes the engine (empty token, no provider)
    // must not poison a subsequent retry with a valid token.
    let mut cfg_no_tok = default_cfg(3);
    cfg_no_tok.has_token_provider = false;
    // SAFETY: Config storage lives through this call.
    let h3 = unsafe { qa_signal_new(&cfg_no_tok) };
    // SAFETY: All pointers are live for this call.
    unsafe {
        assert_eq!(
            qa_signal_join(
                h3,
                url.as_ptr(),
                cid.as_ptr(),
                core::ptr::null(),
                0,
                null,
                1
            ),
            -5
        );
        assert_eq!(
            qa_signal_join(h3, url.as_ptr(), cid.as_ptr(), b"jwt".as_ptr(), 3, null, 2),
            0
        );
        assert_eq!(dialed(h3).len(), 1);
        qa_signal_free(h3);
    }
}
