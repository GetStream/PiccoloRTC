/*
 * Sanitizer verification suite for qa_signal.h (C ABI v2) and, on Apple
 * platforms, PiccoloFloatRing (ios/PiccoloTransportBridge/PiccoloTransportBridge.m).
 *
 * Built and executed under both ASan+UBSan and TSan by tools/test-sanitizers.sh.
 */
#include "qa_signal.h"
#include "qa_opus.h"

#ifdef __APPLE__
#import <Foundation/Foundation.h>
#import "PiccoloTransportBridge.h"
#endif

#include <math.h>
#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(expr)                                                               \
    do {                                                                          \
        if (!(expr)) {                                                            \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #expr);       \
            abort();                                                              \
        }                                                                         \
    } while (0)

#define POISON(obj) memset(&(obj), 0xAA, sizeof(obj))

/* ------------------------------------------------------------------------- */
/* Minimal proto3 / LEB128 builder for driving the sans-IO engine            */
/* ------------------------------------------------------------------------- */

typedef struct {
    uint8_t *buf;
    size_t len;
    size_t cap;
} Buf;

static void buf_reserve(Buf *b, size_t extra) {
    if (b->len + extra <= b->cap) {
        return;
    }
    size_t next = b->cap ? b->cap * 2 : 256;
    while (next < b->len + extra) {
        next *= 2;
    }
    uint8_t *p = (uint8_t *)realloc(b->buf, next);
    CHECK(p != NULL);
    b->buf = p;
    b->cap = next;
}

static void buf_push(Buf *b, uint8_t v) {
    buf_reserve(b, 1);
    b->buf[b->len++] = v;
}

static void buf_bytes(Buf *b, const void *src, size_t n) {
    if (n == 0) {
        return;
    }
    buf_reserve(b, n);
    memcpy(b->buf + b->len, src, n);
    b->len += n;
}

static void buf_free(Buf *b) {
    free(b->buf);
    b->buf = NULL;
    b->len = 0;
    b->cap = 0;
}

static void pb_varint(Buf *b, uint64_t v) {
    while (v >= 0x80u) {
        buf_push(b, (uint8_t)((v & 0x7fu) | 0x80u));
        v >>= 7;
    }
    buf_push(b, (uint8_t)v);
}

static void pb_tag(Buf *b, uint32_t field, uint32_t wt) {
    pb_varint(b, ((uint64_t)field << 3) | (uint64_t)wt);
}

static void pb_u32(Buf *b, uint32_t field, uint32_t v) {
    if (v != 0) {
        pb_tag(b, field, 0);
        pb_varint(b, v);
    }
}

static void pb_bool(Buf *b, uint32_t field, bool v) {
    if (v) {
        pb_tag(b, field, 0);
        buf_push(b, 1);
    }
}

static void pb_fixed32(Buf *b, uint32_t field, uint32_t v) {
    if (v != 0) {
        pb_tag(b, field, 5);
        uint8_t le[4] = {
            (uint8_t)(v & 0xffu),
            (uint8_t)((v >> 8) & 0xffu),
            (uint8_t)((v >> 16) & 0xffu),
            (uint8_t)((v >> 24) & 0xffu),
        };
        buf_bytes(b, le, 4);
    }
}

static void pb_msg(Buf *b, uint32_t field, const Buf *inner) {
    pb_tag(b, field, 2);
    pb_varint(b, inner->len);
    buf_bytes(b, inner->buf, inner->len);
}

static void pb_str(Buf *b, uint32_t field, const char *s) {
    size_t n = strlen(s);
    if (n > 0) {
        pb_tag(b, field, 2);
        pb_varint(b, n);
        buf_bytes(b, s, n);
    }
}

static void feed_varint_event(QASignal *h, uint32_t link_id, const Buf *ev, uint64_t now_ms) {
    Buf frame = {0};
    pb_varint(&frame, ev->len);
    buf_bytes(&frame, ev->buf, ev->len);
    qa_signal_on_stream_bytes(h, link_id, frame.buf, frame.len, now_ms);
    buf_free(&frame);
}

static void build_attached_ev(Buf *out,
                              const char *session_id,
                              uint32_t epoch,
                              uint32_t ssrc,
                              uint32_t rtx_ssrc) {
    Buf it = {0};
    pb_u32(&it, 1, 42);
    pb_u32(&it, 2, 2);
    pb_u32(&it, 3, 7);
    pb_fixed32(&it, 5, ssrc);
    pb_fixed32(&it, 6, rtx_ssrc);

    Buf its = {0};
    pb_bool(&its, 1, true);
    pb_msg(&its, 2, &it);

    Buf su = {0};
    pb_msg(&su, 4, &its);
    pb_str(&su, 5, "res-tok");
    pb_u32(&su, 6, 60);

    Buf att = {0};
    pb_str(&att, 1, session_id);
    pb_str(&att, 2, "res-tok");
    pb_u32(&att, 3, 60);
    pb_u32(&att, 4, 1);
    pb_fixed32(&att, 5, epoch);
    pb_msg(&att, 8, &su);

    buf_push(out, 0x20); /* FRAME_ATTACHED */
    buf_bytes(out, att.buf, att.len);

    buf_free(&it);
    buf_free(&its);
    buf_free(&su);
    buf_free(&att);
}

static void build_snapshot_ev(Buf *out,
                              uint32_t epoch,
                              uint32_t version,
                              uint32_t pid,
                              const char *user_id,
                              const char *session_id,
                              uint32_t ssrc,
                              uint32_t rtx_ssrc) {
    Buf enc = {0};
    pb_u32(&enc, 1, 1); /* Opus */
    pb_u32(&enc, 2, 111);
    pb_u32(&enc, 3, 112);
    pb_u32(&enc, 5, 48000);
    pb_u32(&enc, 6, 1);

    Buf layer = {0};
    pb_fixed32(&layer, 1, ssrc);
    pb_fixed32(&layer, 2, rtx_ssrc);

    Buf track = {0};
    pb_u32(&track, 1, 7);
    pb_u32(&track, 2, 1); /* Audio */
    pb_msg(&track, 5, &enc);
    pb_msg(&track, 6, &layer);

    Buf tl = {0};
    pb_msg(&tl, 1, &track);

    Buf part = {0};
    pb_u32(&part, 1, pid);
    pb_str(&part, 3, user_id);
    pb_str(&part, 4, session_id);
    pb_msg(&part, 5, &tl);

    Buf cs = {0};
    pb_fixed32(&cs, 1, epoch);
    pb_u32(&cs, 2, version);
    pb_bool(&cs, 3, true);
    pb_msg(&cs, 10, &part);

    buf_push(out, 0x21); /* FRAME_CALL_STATE */
    buf_bytes(out, cs.buf, cs.len);

    buf_free(&enc);
    buf_free(&layer);
    buf_free(&track);
    buf_free(&tl);
    buf_free(&part);
    buf_free(&cs);
}

/* ------------------------------------------------------------------------- */
/* Apple-only PiccoloFloatRing tests (alignment, bounds, concurrent SPSC)   */
/* ------------------------------------------------------------------------- */

#ifdef __APPLE__
typedef struct {
    PiccoloFloatRing *ring;
    size_t total;
    size_t stride;
} RingCtx;

static void *ring_producer(void *arg) {
    RingCtx *ctx = (RingCtx *)arg;
    float src[128 * 2];
    size_t sent = 0;
    while (sent < ctx->total) {
        size_t chunk = ctx->total - sent;
        if (chunk > 128) {
            chunk = 128;
        }
        if (ctx->stride == 1) {
            for (size_t i = 0; i < chunk; i++) {
                src[i] = (float)(sent + i);
            }
        } else {
            for (size_t i = 0; i < chunk; i++) {
                src[i * 2] = (float)(sent + i);
                src[i * 2 + 1] = -999.0f;
            }
        }
        size_t off = 0;
        while (off < chunk) {
            size_t n = PiccoloFloatRingWrite(
                ctx->ring,
                src + off * ctx->stride,
                chunk - off,
                ctx->stride);
            off += n;
            if (n == 0) {
                /* Wait briefly without sleeping long to keep TSan fast. */
                sched_yield();
            }
        }
        sent += chunk;
    }
    return NULL;
}

static void *ring_consumer(void *arg) {
    RingCtx *ctx = (RingCtx *)arg;
    float dst[113];
    size_t got = 0;
    while (got < ctx->total) {
        size_t n = PiccoloFloatRingRead(ctx->ring, dst, 113);
        if (n == 0) {
            sched_yield();
            continue;
        }
        for (size_t i = 0; i < n; i++) {
            CHECK(dst[i] == (float)(got + i));
        }
        got += n;
    }
    return NULL;
}

static void test_float_ring(void) {
    CHECK(PiccoloFloatRingCreate(0) == NULL);
    PiccoloFloatRingDestroy(NULL);

    PiccoloFloatRing *ring = PiccoloFloatRingCreate(100);
    CHECK(ring != NULL);
    CHECK(((uintptr_t)ring % 64u) == 0u);
    CHECK(PiccoloFloatRingAvailable(ring) == 0);
    CHECK(PiccoloFloatRingTakeOverflowCount(ring) == 0);

    /* Bounds & overflow: next pow2(100) == 128. */
    float samples[200];
    for (size_t i = 0; i < 200; i++) {
        samples[i] = (float)(i + 1);
    }
    CHECK(PiccoloFloatRingWrite(ring, samples, 0, 1) == 0);
    CHECK(PiccoloFloatRingWrite(ring, samples, 10, 0) == 0);
    CHECK(PiccoloFloatRingWrite(ring, samples, 200, 1) == 128);
    CHECK(PiccoloFloatRingAvailable(ring) == 128);
    CHECK(PiccoloFloatRingTakeOverflowCount(ring) == 1);
    CHECK(PiccoloFloatRingWrite(ring, samples, 1, 1) == 0);
    CHECK(PiccoloFloatRingTakeOverflowCount(ring) == 1);

    float out[200];
    CHECK(PiccoloFloatRingRead(ring, out, 64) == 64);
    for (size_t i = 0; i < 64; i++) {
        CHECK(out[i] == (float)(i + 1));
    }
    CHECK(PiccoloFloatRingAvailable(ring) == 64);

    PiccoloFloatRingReset(ring);
    CHECK(PiccoloFloatRingAvailable(ring) == 0);
    CHECK(PiccoloFloatRingTakeOverflowCount(ring) == 0);

    /* Concurrent SPSC wraparound: 250k samples at stride 1 and stride 2. */
    for (size_t stride = 1; stride <= 2; stride++) {
        PiccoloFloatRingReset(ring);
        RingCtx ctx = {
            .ring = ring,
            .total = 250000,
            .stride = stride,
        };
        pthread_t tp, tc;
        CHECK(pthread_create(&tp, NULL, ring_producer, &ctx) == 0);
        CHECK(pthread_create(&tc, NULL, ring_consumer, &ctx) == 0);
        CHECK(pthread_join(tp, NULL) == 0);
        CHECK(pthread_join(tc, NULL) == 0);
        CHECK(PiccoloFloatRingAvailable(ring) == 0);
    }

    PiccoloFloatRingDestroy(ring);
}
#endif

/* ------------------------------------------------------------------------- */
/* Full qa_signal.h C ABI tests with 0xAA-poisoned out-params                */
/* ------------------------------------------------------------------------- */

static QASignalConfig make_cfg(uint32_t transport_mode, bool want_snaps, bool want_deltas) {
    QASignalConfig cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.struct_size = (uint32_t)sizeof(cfg);
    cfg.transport_mode = transport_mode;
    cfg.include_metadata = true;
    cfg.e2ee = false;
    cfg.allow_cross_host_migrate = false;
    cfg.has_token_provider = false;
    cfg.wants_state_snapshots = want_snaps;
    cfg.wants_state_deltas = want_deltas;
    cfg.reconnect_backoff_ms = 50;
    cfg.max_backoff_ms = 200;
    cfg.attach_timeout_ms = 1000;
    cfg.token_timeout_ms = 500;
    return cfg;
}

static uint32_t drain_and_find_dial(QASignal *h) {
    uint32_t dial_id = 0;
    for (;;) {
        QASignalCommand cmd;
        POISON(cmd);
        int32_t kind = qa_signal_poll_command(h, &cmd);
        if (kind == QA_SIGNAL_CMD_NONE) {
            break;
        }
        CHECK(cmd.kind == kind);
        if (kind == QA_SIGNAL_CMD_DIAL) {
            dial_id = cmd.link_id;
        }
    }
    return dial_id;
}

static void drain_cmds(QASignal *h) {
    for (;;) {
        QASignalCommand cmd;
        POISON(cmd);
        if (qa_signal_poll_command(h, &cmd) == QA_SIGNAL_CMD_NONE) {
            break;
        }
    }
}

static void test_signal_c_abi_and_regressions(void) {
    CHECK(qa_signal_abi_version() == QA_SIGNAL_ABI_VERSION);

    /* Stateless RTP round-trip with 0xAA-poisoned out-params. */
    uint8_t rtp_buf[256];
    const uint8_t payload[5] = {0xde, 0xad, 0xbe, 0xef, 0x01};
    size_t rtp_len = qa_signal_pack_rtp(
        111, true, 1234, 96000, 0x11223344u, payload, sizeof(payload), rtp_buf, sizeof(rtp_buf));
    CHECK(rtp_len == 12 + sizeof(payload));

    uint8_t pt;
    bool marker;
    uint16_t seq;
    uint32_t ts, ssrc;
    size_t p_off, p_len;
    POISON(pt);
    POISON(marker);
    POISON(seq);
    POISON(ts);
    POISON(ssrc);
    POISON(p_off);
    POISON(p_len);
    CHECK(qa_signal_parse_rtp(
        rtp_buf, rtp_len, &pt, &marker, &seq, &ts, &ssrc, &p_off, &p_len));
    CHECK(pt == 111 && marker && seq == 1234 && ts == 96000 && ssrc == 0x11223344u);
    CHECK(p_off == 12 && p_len == sizeof(payload));
    CHECK(memcmp(rtp_buf + p_off, payload, sizeof(payload)) == 0);

    QASignalTrackRxStats tx_stats[2];
    memset(tx_stats, 0, sizeof(tx_stats));
    tx_stats[0].track_id = 7;
    tx_stats[0].source_epoch = 1;
    tx_stats[0].played_ms = 5000;
    tx_stats[0].concealed_ms = 40;
    tx_stats[1].track_id = 9;
    tx_stats[1].source_epoch = 1;
    tx_stats[1].played_ms = 3000;
    QASignalAudioHealthStats health = {.max_glitch_ms = 120, .uplink_drops = 2};

    /* Full engine lifecycle over TCP (tests stats, tunneled media, R7 RTCP limit, CustomEvent bounds). */
    QASignalConfig cfg = make_cfg(QA_SIGNAL_TRANSPORT_TCP, false, false);
    QASignal *h = qa_signal_new(&cfg);
    CHECK(h != NULL);

    CHECK(qa_signal_active_link_id(h) == 0);

    const uint8_t tok[3] = {'t', 'o', 'k'};
    CHECK(qa_signal_join(h, "sfu.example.com:4433", "default:san", tok, sizeof(tok), NULL, 0) == 0);
    uint32_t link_id = drain_and_find_dial(h);
    CHECK(link_id != 0);

    qa_signal_on_link_connected(h, link_id, 5);
    drain_cmds(h);

    Buf att = {0};
    build_attached_ev(&att, "sess-san", 1, 0x11223344u, 0x55667788u);
    feed_varint_event(h, link_id, &att, 10);
    buf_free(&att);

    CHECK(qa_signal_active_link_id(h) == link_id);
    CHECK(qa_signal_media_capable(h));

    CHECK(qa_signal_send_stats(h, 42, true, tx_stats, 2, &health));
    /* R6: duplicate track_id rejected on encode. */
    QASignalTrackRxStats dup_stats[2] = {tx_stats[0], tx_stats[0]};
    CHECK(!qa_signal_send_stats(h, 43, false, dup_stats, 2, &health));

    Buf snap1 = {0};
    build_snapshot_ev(&snap1, 1, 5, 2, "alice", "sess-alice", 0x11223344u, 0x55667788u);
    feed_varint_event(h, link_id, &snap1, 15);
    buf_free(&snap1);

    QASignalTrackRoute route;
    POISON(route);
    CHECK(qa_signal_resolve_ssrc(h, 0x11223344u, &route));
    CHECK(route.participant_id == 2 && route.track_id == 7 && route.receiver_id == 42);

    POISON(route);
    CHECK(qa_signal_resolve_ssrc_media(h, 0x11223344u, 111, &route));
    CHECK(route.participant_id == 2 && route.track_id == 7 && route.payload_type == 111 && !route.is_rtx);

    /* R7: RTCP 1400B tunnel limit enforced over TCP. */
    drain_cmds(h);
    uint8_t rtcp_ok[1400];
    uint8_t rtcp_big[1401];
    memset(rtcp_ok, 0x80, sizeof(rtcp_ok));
    memset(rtcp_big, 0x80, sizeof(rtcp_big));
    CHECK(qa_signal_send_rtcp(h, rtcp_ok, sizeof(rtcp_ok)));
    CHECK(!qa_signal_send_rtcp(h, rtcp_big, sizeof(rtcp_big)));
    drain_cmds(h);

    /* CustomEvent bounds (reliable max 256 KiB, 0x30-fragmented above 4 KiB on TCP;
     * unreliable max 1100; name 1..=64). */
    char name65[66];
    memset(name65, 'n', 65);
    name65[65] = '\0';
    enum { BIG_EV_LEN = 256 * 1024 + 1 };
    uint8_t *big_ev = malloc(BIG_EV_LEN);
    CHECK(big_ev != NULL);
    memset(big_ev, 0x42, BIG_EV_LEN);
    CHECK(qa_signal_send_event(h, "", NULL, 0, true) == -1);
    CHECK(qa_signal_send_event(h, name65, NULL, 0, true) == -1);
    CHECK(qa_signal_send_event(h, "ev.u", big_ev, 1101, false) == -1);
    CHECK(qa_signal_send_event(h, "ev.r", big_ev, BIG_EV_LEN, true) == -1);
    CHECK(qa_signal_send_event(h, "ev.ok", big_ev, 1100, false) == QA_SIGNAL_OK);
    CHECK(qa_signal_send_event(h, "ev.ok", big_ev, 4096, true) == QA_SIGNAL_OK);
    CHECK(qa_signal_send_event(h, "ev.ok", big_ev, BIG_EV_LEN - 1, true) == QA_SIGNAL_OK);
    free(big_ev);
    drain_cmds(h);

    /* Inbound tunneled RTP frame + poisoned qa_signal_poll_tunneled_media / qa_signal_classify_datagram. */
    Buf tun = {0};
    pb_varint(&tun, 1 + rtp_len);
    buf_push(&tun, QA_SIGNAL_FLOW_RTP);
    buf_bytes(&tun, rtp_buf, rtp_len);
    qa_signal_on_stream_bytes(h, link_id, tun.buf, tun.len, 25);
    buf_free(&tun);

    uint32_t out_link_id;
    uint8_t tun_buf[1500];
    POISON(out_link_id);
    memset(tun_buf, 0xAA, sizeof(tun_buf));
    /* Null/undersized probes return required length without touching out_link_id or popping. */
    CHECK(qa_signal_poll_tunneled_media(h, &out_link_id, NULL, 0) == 1 + rtp_len);
    uint8_t tiny_tun[4];
    memset(tiny_tun, 0x55, sizeof(tiny_tun));
    CHECK(qa_signal_poll_tunneled_media(h, &out_link_id, tiny_tun, sizeof(tiny_tun)) == 1 + rtp_len);
    CHECK(tiny_tun[0] == 0x55);
    size_t got_tun = qa_signal_poll_tunneled_media(h, &out_link_id, tun_buf, sizeof(tun_buf));
    CHECK(got_tun == 1 + rtp_len);
    CHECK(out_link_id == link_id);

    QASignalDatagramResult dg_res;
    POISON(dg_res);
    CHECK(qa_signal_classify_datagram(h, link_id, tun_buf, got_tun, &dg_res) == QA_SIGNAL_DG_RTP);
    CHECK(dg_res.kind == QA_SIGNAL_DG_RTP);
    CHECK(dg_res.link_id == link_id);
    CHECK(dg_res.ssrc == 0x11223344u);
    CHECK(dg_res.payload_type == 111);
    CHECK(dg_res.payload == tun_buf + 1);
    CHECK(dg_res.payload_len == rtp_len);

    /* Empty poll returns 0 cleanly. */
    CHECK(qa_signal_poll_tunneled_media(h, &out_link_id, tun_buf, sizeof(tun_buf)) == 0);

    qa_signal_leave(h, 30);
    qa_signal_free(h);
}

/* Both strings are copied: the caller may free or reuse them at once. */
static void test_network_signals(void) {
    qa_signal_network_path(NULL, true, "en0", NULL, 0);
    qa_signal_on_link_viability(NULL, 1, false, 0);

    QASignalConfig cfg = make_cfg(QA_SIGNAL_TRANSPORT_TCP, false, false);
    QASignal *h = qa_signal_new(&cfg);
    CHECK(h != NULL);
    char *network = strdup("en0");
    char *addresses = strdup("10.0.0.2,10.0.0.3");
    qa_signal_network_path(h, true, network, addresses, 0);
    free(network);
    free(addresses);
    const uint8_t tok[3] = {'t', 'o', 'k'};
    CHECK(qa_signal_join(h, "sfu.example.com:4433", "default:san", tok, sizeof(tok), NULL, 0) == 0);
    uint32_t first = drain_and_find_dial(h);
    CHECK(first != 0);

    qa_signal_network_path(h, true, "en0", "10.0.0.2,10.0.0.3", 500);
    CHECK(drain_and_find_dial(h) == 0);
    qa_signal_network_path(h, false, NULL, NULL, 600);
    qa_signal_network_path(h, true, "pdp_ip0", NULL, 700);
    uint32_t second = drain_and_find_dial(h);
    CHECK(second != 0 && second != first);
    qa_signal_on_link_viability(h, second, false, 800);
    qa_signal_on_link_viability(h, second, true, 900);
    qa_signal_free(h);
}

static float pcm_rms(const float *pcm, size_t n) {
    double sum = 0.0;
    for (size_t i = 0; i < n; i++) {
        CHECK(isfinite(pcm[i]));
        sum += (double)pcm[i] * (double)pcm[i];
    }
    return (float)sqrt(sum / (double)n);
}

static void test_opus_c_abi(void) {
    /* Invalid args & NULL safety across all 10 qa_opus_* entrypoints. */
    qa_opus_encoder_destroy(NULL);
    qa_opus_decoder_destroy(NULL);
    CHECK(qa_opus_encoder_create(44100, 1, 24000) == NULL);
    CHECK(qa_opus_encoder_create(48000, 3, 24000) == NULL);
    CHECK(qa_opus_encoder_create(48000, 1, 100) == NULL);
    CHECK(qa_opus_decoder_create(44100, 1) == NULL);
    CHECK(qa_opus_decoder_create(48000, 0) == NULL);
    CHECK(qa_opus_encoder_set_bitrate(NULL, 24000) < 0);
    CHECK(qa_opus_encoder_set_dtx(NULL, 1) < 0);
    CHECK(qa_opus_encoder_set_packet_loss_perc(NULL, 10) < 0);
    CHECK(qa_opus_encode_float(NULL, NULL, 960, NULL, 1275) < 0);
    CHECK(qa_opus_decode_float(NULL, NULL, 0, NULL, 960, 0) < 0);
    CHECK(qa_opus_decoder_reset(NULL) < 0);

    QAOpusEncoder *enc = qa_opus_encoder_create(48000, 1, 32000);
    QAOpusDecoder *dec = qa_opus_decoder_create(48000, 1);
    CHECK(enc != NULL && dec != NULL);
    CHECK(qa_opus_encoder_set_bitrate(enc, 100) < 0);
    CHECK(qa_opus_encoder_set_bitrate(enc, 32000) == 0);
    CHECK(qa_opus_encoder_set_packet_loss_perc(enc, 200) == 0); /* clamped to 50 */
    CHECK(qa_opus_encoder_set_packet_loss_perc(enc, 10) == 0);
    CHECK(qa_opus_encoder_set_dtx(enc, 0) == 0);

    float pcm[960];
    float out[960];
    uint8_t pkts[16][1275];
    int32_t lens[16];
    for (int f = 0; f < 16; f++) {
        for (int i = 0; i < 960; i++) {
            double t = (double)(f * 960 + i) / 48000.0;
            pcm[i] = 0.6f * (float)sin(2.0 * 3.14159265358979323846 * 440.0 * t);
        }
        lens[f] = qa_opus_encode_float(enc, pcm, 960, pkts[f], 1275);
        CHECK(lens[f] > 0 && lens[f] <= 1275);
    }

    /* Decode with NULL/bad combos rejected. */
    CHECK(qa_opus_decode_float(dec, NULL, 1, out, 960, 0) < 0);
    CHECK(qa_opus_decode_float(dec, NULL, 0, out, 960, 1) < 0);
    CHECK(qa_opus_decode_float(dec, pkts[0], 0, out, 960, 0) < 0);

    /* Round-trip frames 0..9, then recover lost frame 10 via LBRR FEC from packet 11. */
    float max_rms = 0.0f;
    for (int f = 0; f < 10; f++) {
        int32_t n = qa_opus_decode_float(dec, pkts[f], lens[f], out, 960, 0);
        CHECK(n == 960);
        float r = pcm_rms(out, 960);
        if (r > max_rms) max_rms = r;
    }
    CHECK(max_rms > 0.1f);

    CHECK(qa_opus_decode_float(dec, pkts[11], lens[11], out, 960, 1) == 960);
    CHECK(pcm_rms(out, 960) > 0.05f);

    /* Negative control: at 0% expected loss the encoder adds no FEC, so decode_fec=1 must fail instead of running PLC. */
    QAOpusEncoder *enc_no_fec = qa_opus_encoder_create(48000, 1, 32000);
    CHECK(enc_no_fec != NULL);
    CHECK(qa_opus_encoder_set_packet_loss_perc(enc_no_fec, 0) == 0);
    CHECK(qa_opus_encoder_set_dtx(enc_no_fec, 0) == 0);
    uint8_t pkt_no_fec[1275];
    int32_t len_no_fec = 0;
    for (int f = 0; f < 6; f++) {
        len_no_fec = qa_opus_encode_float(enc_no_fec, pcm, 960, pkt_no_fec, 1275);
        CHECK(len_no_fec > 0);
    }
    CHECK(qa_opus_decode_float(dec, pkt_no_fec, len_no_fec, out, 960, 1) < 0);
    qa_opus_encoder_destroy(enc_no_fec);

    CHECK(qa_opus_decode_float(dec, pkts[11], lens[11], out, 960, 0) == 960);

    /* Native Opus PLC after tone produces finite non-zero concealed PCM. */
    CHECK(qa_opus_decode_float(dec, NULL, 0, out, 960, 0) == 960);
    CHECK(pcm_rms(out, 960) > 0.02f);

    /* DTX toggle on silence. */
    float silence[960];
    memset(silence, 0, sizeof(silence));
    uint8_t dtx_buf[1275];
    int small_off = 0, small_on = 0;
    CHECK(qa_opus_encoder_set_dtx(enc, 0) == 0);
    for (int f = 0; f < 60; f++) {
        int32_t n = qa_opus_encode_float(enc, silence, 960, dtx_buf, 1275);
        CHECK(n > 0);
        if (n <= 2) small_off++;
    }
    CHECK(qa_opus_encoder_set_dtx(enc, 1) == 0);
    for (int f = 0; f < 60; f++) {
        int32_t n = qa_opus_encode_float(enc, silence, 960, dtx_buf, 1275);
        CHECK(n > 0);
        if (n <= 2) small_on++;
    }
    CHECK(small_off == 0 && small_on > 10);

    CHECK(qa_opus_decoder_reset(dec) == 0);
    qa_opus_decoder_destroy(dec);
    qa_opus_encoder_destroy(enc);
}

/* ------------------------------------------------------------------------- */
/* Unified QAMedia C ABI tests backed by real libopus vtable + 0xAA poison   */
/* ------------------------------------------------------------------------- */

static void *vt_enc_create(int32_t sr, int32_t ch, int32_t bps) {
    return (void *)qa_opus_encoder_create(sr, ch, bps);
}
static void vt_enc_destroy(void *p) { qa_opus_encoder_destroy((QAOpusEncoder *)p); }
static int32_t vt_enc_bitrate(void *p, int32_t v) { return qa_opus_encoder_set_bitrate((QAOpusEncoder *)p, v); }
static int32_t vt_enc_dtx(void *p, int32_t v) { return qa_opus_encoder_set_dtx((QAOpusEncoder *)p, v); }
static int32_t vt_enc_loss(void *p, int32_t v) { return qa_opus_encoder_set_packet_loss_perc((QAOpusEncoder *)p, v); }
static int32_t vt_enc_float(void *p, const float *pcm, int32_t n, uint8_t *out, int32_t cap) {
    return qa_opus_encode_float((QAOpusEncoder *)p, pcm, n, out, cap);
}
static void *vt_dec_create(int32_t sr, int32_t ch) { return (void *)qa_opus_decoder_create(sr, ch); }
static void vt_dec_destroy(void *p) { qa_opus_decoder_destroy((QAOpusDecoder *)p); }
static int32_t vt_dec_float(void *p, const uint8_t *pkt, int32_t plen, float *out, int32_t n, int32_t fec) {
    return qa_opus_decode_float((QAOpusDecoder *)p, pkt, plen, out, n, fec);
}
static int32_t vt_dec_reset(void *p) { return qa_opus_decoder_reset((QAOpusDecoder *)p); }

typedef struct {
    uint8_t pkts[8][1500];
    size_t lens[8];
    size_t count;
} EmitCapture;

static bool capture_emit(void *ctx, const uint8_t *data, size_t len) {
    EmitCapture *cap = (EmitCapture *)ctx;
    CHECK(len > 0 && len <= 1500);
    if (cap->count < 8) {
        memcpy(cap->pkts[cap->count], data, len);
        cap->lens[cap->count] = len;
        cap->count++;
    }
    return true;
}

static void test_media_c_abi(void) {
    qa_signal_media_free(NULL);
    CHECK(qa_signal_media_new(NULL, 32000) == NULL);

    QAMediaCodecVTable vt = {
        .struct_size = (uint32_t)sizeof(QAMediaCodecVTable),
        .encoder_create = vt_enc_create,
        .encoder_destroy = vt_enc_destroy,
        .encoder_set_bitrate = vt_enc_bitrate,
        .encoder_set_dtx = vt_enc_dtx,
        .encoder_set_packet_loss_perc = vt_enc_loss,
        .encode_float = vt_enc_float,
        .decoder_create = vt_dec_create,
        .decoder_destroy = vt_dec_destroy,
        .decode_float = vt_dec_float,
        .decoder_reset = vt_dec_reset,
    };
    QAMediaCodecVTable bad_vt = vt;
    bad_vt.struct_size = 4;
    CHECK(qa_signal_media_new(&bad_vt, 32000) == NULL);

    QAMedia *m = qa_signal_media_new(&vt, 32000);
    CHECK(m != NULL);
    CHECK(!qa_signal_media_configure_tx(m, NULL));

    QAMediaTxConfig tx = {
        .struct_size = (uint32_t)sizeof(QAMediaTxConfig),
        .ssrc = 0x1001u,
        .rtx_ssrc = 0x1002u,
        .payload_type = 111,
        .rtx_pt = 112,
        .red_pt = 63,
        .red = true,
        .rtx = true,
        .publish = true,
        .dtx = false,
        .preserve_clock = false,
        .bitrate_bps = 32000,
        .initial_seq = 1,
        .initial_rtx_seq = 10,
        .initial_ts = 960,
    };
    CHECK(qa_signal_media_configure_tx(m, &tx));

    float pcm[960];
    for (int i = 0; i < 960; i++) {
        pcm[i] = 0.5f * (float)sin(2.0 * 3.14159265358979323846 * 440.0 * (double)i / 48000.0);
    }
    EmitCapture tx_cap = {0};
    float tx_rms = qa_signal_media_encode_frame(m, pcm, 960, true, 1200, 1000, &tx_cap, capture_emit);
    CHECK(tx_rms > 0.2f);
    CHECK(tx_cap.count == 1);
    CHECK((tx_cap.pkts[0][1] & 0x7fu) == 111);

    /* Compound RR + Generic NACK requesting seq 1 on ssrc 0x1001 -> RTX on 0x1002 (PT 112). */
    uint8_t nack[24] = {
        0x80, 201, 0, 1, 0, 0, 0x99, 0x99,
        0x81, 205, 0, 3, 0, 0, 0x99, 0x99,
        0x00, 0x00, 0x10, 0x01,
        0x00, 0x01, 0x00, 0x00,
    };
    EmitCapture rtx_cap = {0};
    qa_signal_media_ingest_rtcp(m, nack, sizeof(nack), true, 40, 1020, &rtx_cap, capture_emit);
    CHECK(rtx_cap.count == 1);
    CHECK((rtx_cap.pkts[0][1] & 0x7fu) == 112);

    /* Feed 3 frames from remote ssrc 0x5555 and render one 20 ms frame. */
    QAMediaRxMeta meta = {
        .struct_size = (uint32_t)sizeof(QAMediaRxMeta),
        .receiver_id = 42,
        .participant_id = 2,
        .track_id = 1,
        .generation = 1,
        .current_gen = 1,
        .is_rtx = false,
        .is_red = false,
        .is_quic = false,
        .rtt_ms = 0,
        .fallback_rtx_primary_ssrc = 0,
        .session_key = "peer-san",
    };
    uint8_t rx_pkt[1500];
    memcpy(rx_pkt, tx_cap.pkts[0], tx_cap.lens[0]);
    rx_pkt[8] = 0x00; rx_pkt[9] = 0x00; rx_pkt[10] = 0x55; rx_pkt[11] = 0x55;
    for (uint16_t i = 0; i < 3; i++) {
        rx_pkt[2] = (uint8_t)(i >> 8);
        rx_pkt[3] = (uint8_t)(i & 0xffu);
        uint32_t ts = (uint32_t)i * 960u;
        rx_pkt[4] = (uint8_t)(ts >> 24);
        rx_pkt[5] = (uint8_t)(ts >> 16);
        rx_pkt[6] = (uint8_t)(ts >> 8);
        rx_pkt[7] = (uint8_t)(ts & 0xffu);
        qa_signal_media_ingest_rtp(m, rx_pkt, tx_cap.lens[0], &meta, (uint64_t)i * 20u, (uint64_t)i * 20u, NULL, NULL);
    }
    float out_pcm[960];
    POISON(out_pcm);
    float rx_rms = qa_signal_media_render_frame(m, 60, out_pcm, 960);
    CHECK(rx_rms > 0.05f);

    /* Poisoned stats out-params must be completely overwritten. */
    QAMediaTrackStats stats[4];
    QAMediaHealthStats health;
    POISON(stats);
    POISON(health);
    size_t n_stats = qa_signal_media_stats(m, stats, 4, &health);
    CHECK(n_stats == 1);
    CHECK(qa_signal_media_stats(m, stats, SIZE_MAX, &health) == 0);
    CHECK(qa_signal_media_stats(m, stats, 4, (QAMediaHealthStats *)(void *)stats) == 0);
    CHECK(stats[0].track_id == 42);
    CHECK(stats[0].played_ms == 20);
    CHECK(health.uplink_drops == 0);

    qa_signal_media_set_audio_level_interval_ms(m, 100);
    EmitCapture lvl_cap = {0};
    (void)qa_signal_media_encode_frame(m, pcm, 960, false, 0, 120, &lvl_cap, capture_emit);
    QAMediaAudioLevel levels[4];
    POISON(levels);
    CHECK(qa_signal_media_poll_audio_levels(NULL, 160, false, levels, 4) == 0);
    CHECK(qa_signal_media_poll_audio_levels(m, 160, false, NULL, 4) == 0);
    CHECK(qa_signal_media_poll_audio_levels(m, 160, false, levels, 0) == 0);
    size_t n_levels = qa_signal_media_poll_audio_levels(m, 160, false, levels, 4);
    CHECK(n_levels >= 1);
    bool saw_local = false;
    for (size_t i = 0; i < n_levels; i++) {
        if (levels[i].is_local && levels[i].level > 0.0f && levels[i].ssrc == 0x1001u) {
            saw_local = true;
        }
    }
    CHECK(saw_local);
    qa_signal_media_set_audio_level_interval_ms(m, 0);
    CHECK(qa_signal_media_poll_audio_levels(m, 400, true, levels, 4) == 0);

    qa_signal_media_on_path_changed(m);
    qa_signal_media_reset_rebuffer(m);
    qa_signal_media_drop_session(m, "peer-san");
    qa_signal_media_clear_receivers(m);
    qa_signal_media_free(m);
}

int main(void) {
#ifdef __APPLE__
    @autoreleasepool {
        test_float_ring();
        test_signal_c_abi_and_regressions();
        test_network_signals();
        test_opus_c_abi();
        test_media_c_abi();
    }
#else
    test_signal_c_abi_and_regressions();
    test_network_signals();
    test_opus_c_abi();
    test_media_c_abi();
#endif
    printf("signal_ffi_san_test: PASS\n");
    return 0;
}
