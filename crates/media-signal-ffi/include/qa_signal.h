/*
 * qa_signal.h: C ABI v2 of the sans-IO Signal v2 + QUIC media core
 * (crates/media-signal-ffi), a thin #![no_std] shim over
 * media_signal::engine::SignalEngine.
 *
 * Threading: a handle is NOT thread-safe. Call every function for one handle
 * from a single serial context (e.g. one DispatchQueue).
 *
 * Time: `now_ms` is a monotonic millisecond clock chosen by the host (same
 * origin for every call on a handle).
 *
 * Loop: after any input or control call, drain qa_signal_poll_command() and
 * execute each command; drain qa_signal_poll_event() for JSON events. Call
 * qa_signal_tick() every 15 ms or so to drive deadlines, retries, and backoff.
 *
 * Zero-copy datagrams: qa_signal_classify_datagram() classifies Flows 0-3
 * with zero payload copies and zero heap allocations for RTP/RTCP; `payload`
 * borrows directly from the caller's `dg` buffer.
 *
 * Ownership: pointers passed in are borrowed for the duration of the call.
 * `QASignalCommand.data` stays valid until the next call on the handle.
 *
 * Errors/panics: the shipping (`bare` + `--profile size`) build aborts on
 * panic with no unwinding across this ABI. Null handles, invalid arguments,
 * and `e2ee: true` are rejected cleanly.
 */
#ifndef QA_SIGNAL_H
#define QA_SIGNAL_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define QA_SIGNAL_ABI_VERSION 2u
#define QA_SIGNAL_OK 0

#define QA_SIGNAL_FLOW_RTP 0u
#define QA_SIGNAL_FLOW_RTCP 1u
#define QA_SIGNAL_FLOW_STATS 2u
#define QA_SIGNAL_FLOW_EPHEMERAL 3u

typedef struct QASignal QASignal;

typedef enum {
    QA_SIGNAL_STATE_IDLE = 0,
    QA_SIGNAL_STATE_CONNECTING = 1,
    QA_SIGNAL_STATE_ATTACHED = 2,
    QA_SIGNAL_STATE_HANDOVER = 3,
    QA_SIGNAL_STATE_RECONNECTING = 4,
    QA_SIGNAL_STATE_CLOSED = 5,
} QASignalState;

typedef enum {
    QA_SIGNAL_TRANSPORT_AUTO = 0, /* QUIC -> TLS/TCP -> WSS fallback */
    QA_SIGNAL_TRANSPORT_QUIC = 1, /* ALPN stream-sfu-v2, bidi stream 0 + datagrams */
    QA_SIGNAL_TRANSPORT_TCP = 2,  /* ALPN stream-sfu-v2 over TLS 1.3 */
    QA_SIGNAL_TRANSPORT_WS = 3,   /* Binary WebSocket (/signal/v2) */
} QASignalTransport;

typedef enum {
    QA_SIGNAL_CMD_NONE = 0,
    QA_SIGNAL_CMD_DIAL = 1,          /* Dial `url` (`data`/`len`) over `transport` as `link_id`. */
    QA_SIGNAL_CMD_SEND_STREAM = 2,   /* Write bytes (`data`/`len`) to `link_id` reliable stream/WS. */
    QA_SIGNAL_CMD_SEND_DATAGRAM = 3, /* Send QUIC datagram (`data`/`len`) on `link_id`. */
    QA_SIGNAL_CMD_CLOSE_LINK = 4,    /* Close/cancel `link_id` (flush queued stream bytes if any). */
    QA_SIGNAL_CMD_REQUEST_TOKEN = 5, /* Fetch a fresh JWT for `req_id`; reason in `data`/`len`. */
    QA_SIGNAL_CMD_SEND_UNI_STREAM = 8, /* Write FIN-terminated `[type][payload]` (`data`/`len`) on a lower-priority QUIC uni-stream. */
    QA_SIGNAL_CMD_CUSTOM_EVENT = 9,  /* Decoded binary CustomEvent `[u8 name_len][utf8 name][data]` (`data`/`len`). */
} QASignalCommandKind;

typedef enum {
    QA_SIGNAL_DG_NONE = 0,
    QA_SIGNAL_DG_RTP = 1,
    QA_SIGNAL_DG_RTCP = 2,
    QA_SIGNAL_DG_STATS = 3,
    QA_SIGNAL_DG_CUSTOM_EVENT = 4,
} QASignalDatagramKind;

typedef enum {
    QA_SIGNAL_TRACK_UNSPECIFIED = 0,
    QA_SIGNAL_TRACK_AUDIO = 1,
    QA_SIGNAL_TRACK_VIDEO = 2,
    QA_SIGNAL_TRACK_SCREEN_SHARE = 3,
    QA_SIGNAL_TRACK_SCREEN_SHARE_AUDIO = 4,
} QASignalTrackType;

typedef enum {
    QA_SIGNAL_CODEC_UNSPECIFIED = 0,
    QA_SIGNAL_CODEC_OPUS = 1,
    QA_SIGNAL_CODEC_VP8 = 2,
    QA_SIGNAL_CODEC_H264 = 3,
    QA_SIGNAL_CODEC_VP9 = 4,
    QA_SIGNAL_CODEC_AV1 = 5,
    QA_SIGNAL_CODEC_PCMU = 6,
    QA_SIGNAL_CODEC_PCMA = 7,
} QASignalCodecId;

typedef enum {
    QA_SIGNAL_CLOSE_UNSPECIFIED = 0,
    QA_SIGNAL_CLOSE_LEAVE = 1,
    QA_SIGNAL_CLOSE_REPLACED = 2,
    QA_SIGNAL_CLOSE_KICKED = 3,
    QA_SIGNAL_CLOSE_CALL_ENDED = 4,
    QA_SIGNAL_CLOSE_DRAIN = 5,
    QA_SIGNAL_CLOSE_RESUME_EXPIRED = 6,
    QA_SIGNAL_CLOSE_UNAUTHORIZED = 7,
    QA_SIGNAL_CLOSE_FORBIDDEN = 8,
    QA_SIGNAL_CLOSE_CALL_FULL = 9,
    QA_SIGNAL_CLOSE_E2EE_REQUIRED = 10,
    QA_SIGNAL_CLOSE_STALE_GENERATION = 11,
    QA_SIGNAL_CLOSE_INVALID = 12,
    QA_SIGNAL_CLOSE_UNAVAILABLE = 13,
} QASignalCloseCode;

typedef struct {
    uint32_t struct_size;            /* Must be sizeof(QASignalConfig). */
    uint32_t transport_mode;         /* QASignalTransport */
    bool include_metadata;
    bool e2ee;                       /* Fail-closed: true is rejected. */
    bool allow_cross_host_migrate;   /* Default false: enforces same-host JWT trust boundary. */
    bool has_token_provider;         /* Set true when the host answers REQUEST_TOKEN. */
    bool wants_state_snapshots;      /* Emit state_snapshot events on CallState commit. */
    bool wants_state_deltas;         /* Emit incremental state_delta events. */
    uint8_t _pad[2];
    uint32_t reconnect_backoff_ms;   /* 0 -> 100 ms */
    uint32_t max_backoff_ms;         /* 0 -> 5000 ms */
    uint32_t max_retries;            /* 0 -> unlimited */
    uint32_t attach_timeout_ms;      /* 0 -> 10000 ms */
    uint32_t token_timeout_ms;       /* 0 -> 10000 ms */
    uint32_t _pad2;
    const uint32_t *codecs;          /* Optional array of QASignalCodecId */
    size_t codecs_len;
} QASignalConfig;

typedef struct {
    uint32_t track_id;
    uint32_t track_type;       /* QASignalTrackType */
    bool muted;
    bool paused;
    uint8_t _pad[2];
    uint32_t codec;            /* QASignalCodecId */
    uint32_t payload_type;
    uint32_t rtx_payload_type;
    uint32_t red_payload_type;
    uint32_t clock_rate;
    uint32_t channels;
    bool dtx;
    uint8_t _pad2[3];
    uint32_t ssrc;
    uint32_t rtx_ssrc;
    const char *fmtp;          /* Optional NUL-terminated UTF-8 */
    const char *rid;           /* Optional NUL-terminated UTF-8 */
} QASignalTrackSpec;

typedef struct {
    uint32_t participant_id;
    uint32_t track_id;
    uint32_t track_type;       /* QASignalTrackType (fallback for 1-RTT Attach.subscribe) */
    uint32_t width;
    uint32_t height;
    uint32_t max_fps;
    const char *session_id;    /* Optional NUL-terminated UTF-8 (enables 1-RTT Attach.subscribe) */
    const char *rid;           /* Optional NUL-terminated UTF-8 */
} QASignalSubscription;

typedef struct {
    uint32_t participant_id;
    uint32_t track_id;
    uint32_t receiver_id;
    uint32_t layer_index;
    uint32_t track_type;       /* QASignalTrackType */
    uint32_t codec;            /* QASignalCodecId */
    uint8_t payload_type;
    bool is_rtx;
    bool is_red;
    uint8_t _pad;
} QASignalTrackRoute;

typedef struct {
    uint32_t track_id;
    uint32_t source_epoch;
    uint32_t played_ms;
    uint32_t concealed_ms;
    uint32_t underruns;
    uint32_t buffer_ms;
    uint32_t packets_lost;
    uint32_t packets_recovered;
} QASignalTrackRxStats;

typedef struct {
    uint32_t max_glitch_ms;
    uint32_t uplink_drops;
} QASignalAudioHealthStats;

typedef struct {
    int32_t kind;              /* QASignalCommandKind */
    uint32_t link_id;
    uint64_t req_id;           /* REQUEST_TOKEN correlation ID */
    uint32_t transport;        /* QASignalTransport (for DIAL / SEND_STREAM) */
    uint32_t _pad;
    const uint8_t *data;       /* Valid until next call on handle */
    size_t len;
} QASignalCommand;

typedef struct {
    int32_t kind;              /* QASignalDatagramKind */
    uint32_t link_id;
    uint32_t generation;
    uint32_t ssrc;
    uint8_t payload_type;
    bool has_route;
    uint8_t _pad[2];
    QASignalTrackRoute route;
    const uint8_t *payload;    /* Borrows directly from caller's `dg` buffer */
    size_t payload_len;
} QASignalDatagramResult;

uint32_t qa_signal_abi_version(void);

QASignal *qa_signal_new(const QASignalConfig *cfg);
void qa_signal_free(QASignal *h);

/* Warm the transport connection while idle so qa_signal_join skips handshake RTT.
 * Returns 0 on success, negative on invalid args/state. */
int32_t qa_signal_preconnect(QASignal *h, const char *url, uint64_t now_ms);
/* Lifecycle: return 0 on success, negative on invalid args/state. */
int32_t qa_signal_join(QASignal *h,
                       const char *url,
                       const char *call_cid,
                       const uint8_t *token,
                       size_t token_len,
                       const char *unified_session_id,
                       uint64_t now_ms);
/* Supply JWT matching outstanding REQUEST_TOKEN req_id. Stale IDs return false. */
bool qa_signal_supply_token(QASignal *h,
                            uint64_t req_id,
                            const uint8_t *token,
                            size_t token_len,
                            uint64_t now_ms);
/* Report token fetch failure matching outstanding REQUEST_TOKEN req_id. Stale IDs return false. */
bool qa_signal_fail_token(QASignal *h, uint64_t req_id, uint64_t now_ms);
/* The network may have changed for a reason the OS path does not show (app foregrounded, a
 * better path is available). Migrates, or redials whatever is in flight. */
void qa_signal_network_changed(QASignal *h, uint64_t now_ms);
/* Forward every OS default-network callback as is, including before qa_signal_join; the core
 * decides what is a change and pauses reconnects while offline. `network` identifies the
 * network (NULL when offline). `addresses` is a comma-separated set of its addresses and
 * interface names, or NULL when unknown. Both are NUL-terminated and copied. */
void qa_signal_network_path(QASignal *h,
                            bool online,
                            const char *network,
                            const char *addresses,
                            uint64_t now_ms);
void qa_signal_leave(QASignal *h, uint64_t now_ms);
void qa_signal_tick(QASignal *h, uint64_t now_ms);

/* Declarative Publish / Subscribe and mute control. */
int32_t qa_signal_publish(QASignal *h,
                          const QASignalTrackSpec *tracks,
                          size_t count,
                          uint64_t now_ms);
int32_t qa_signal_subscribe(QASignal *h,
                            const QASignalSubscription *subs,
                            size_t count,
                            uint64_t now_ms);
int32_t qa_signal_set_muted(QASignal *h, uint32_t track_id, bool muted, uint64_t now_ms);

/* Read-only state queries. */
uint32_t qa_signal_state(const QASignal *h);
uint32_t qa_signal_generation(const QASignal *h);
/* Returns 0 if none/idle, else QA_SIGNAL_TRANSPORT_QUIC/TCP/WS. */
uint32_t qa_signal_active_transport(const QASignal *h);
/* Returns the primary link_id (QUIC/TCP/WS) that accepts RTP, or 0: it is attached, or its Attach
 * declared tracks and Attached is still on its way. RTCP and stats always need Attached. */
uint32_t qa_signal_active_link_id(const QASignal *h);
/* True whenever qa_signal_active_link_id(h) != 0 (attached, or early RTP after Attach with tracks).
 * Non-RTP callers (RTCP, QST1 stats, public capabilities) must also check qa_signal_state(h). */
bool qa_signal_media_capable(const QASignal *h);
size_t qa_signal_active_url(const QASignal *h, char *buf, size_t cap);
bool qa_signal_resolve_ssrc(const QASignal *h, uint32_t ssrc, QASignalTrackRoute *out);
bool qa_signal_resolve_ssrc_media(const QASignal *h,
                                  uint32_t ssrc,
                                  uint8_t payload_type,
                                  QASignalTrackRoute *out);

/* Transport input callbacks. */
void qa_signal_on_link_connected(QASignal *h, uint32_t link_id, uint64_t now_ms);
void qa_signal_on_link_failed(QASignal *h, uint32_t link_id, uint32_t close_code, uint64_t now_ms);
/* Whether the OS can currently move data on link_id (NWConnection viability / waiting state).
 * The core closes the link if it stays unviable with nothing received. */
void qa_signal_on_link_viability(QASignal *h, uint32_t link_id, bool viable, uint64_t now_ms);
/* Incremental varint-framed stream bytes (QUIC stream 0 / TLS-TCP). */
void qa_signal_on_stream_bytes(QASignal *h,
                               uint32_t link_id,
                               const uint8_t *data,
                               size_t len,
                               uint64_t now_ms);
/* Single message-framed binary WebSocket payload (raw proto3, no varint prefix). */
void qa_signal_on_ws_message(QASignal *h,
                             uint32_t link_id,
                             const uint8_t *data,
                             size_t len,
                             uint64_t now_ms);
/* Single FIN-terminated `[type][payload]` frame received on an inbound QUIC uni-stream. */
void qa_signal_on_uni_frame(QASignal *h,
                            uint32_t link_id,
                            const uint8_t *data,
                            size_t len,
                            uint64_t now_ms);
/* Pop one queued inbound tunneled media frame (Flows 0-3) received over TCP/WS.
 * Returns 0 when empty or on null handle.
 * If buf is null or cap < frame length, nothing is written, the frame remains queued,
 * and the required frame byte length is returned (matching qa_signal_poll_event).
 * Callers should pass a reusable >= 1500-byte buffer. */
size_t qa_signal_poll_tunneled_media(QASignal *h,
                                     uint32_t *out_link_id,
                                     uint8_t *buf,
                                     size_t cap);
/* Zero-copy datagram/tunneled media classification (Flows 0-3). */
int32_t qa_signal_classify_datagram(QASignal *h,
                                    uint32_t link_id,
                                    const uint8_t *dg,
                                    size_t len,
                                    QASignalDatagramResult *out);

/* Outbound media frames (SEND_DATAGRAM on QUIC; SEND_STREAM on TCP/WS for RTP/RTCP/QST1). */
bool qa_signal_send_rtp(QASignal *h, const uint8_t *pkt, size_t len);
bool qa_signal_send_rtcp(QASignal *h, const uint8_t *pkt, size_t len);
bool qa_signal_send_stats(QASignal *h,
                          uint64_t seq,
                          bool is_final,
                          const QASignalTrackRxStats *tracks,
                          size_t count,
                          const QASignalAudioHealthStats *health);
/* Send a CustomEvent reliably on the ordered stream or unreliably on FLOW_EPHEMERAL.
 * Returns QA_SIGNAL_OK (0) on success, -1 on invalid args/bounds, -2 if not attached/unavailable,
 * or -3 if closed. `data` may be NULL when `data_len` is 0. */
int32_t qa_signal_send_event(QASignal *h,
                             const char *name,
                             const uint8_t *data,
                             size_t data_len,
                             bool reliable);

/* Poll next command (returns QASignalCommandKind; QA_SIGNAL_CMD_NONE when empty). */
int32_t qa_signal_poll_command(QASignal *h, QASignalCommand *out);

/* Poll next event as NUL-terminated compact JSON.
 * Returns 0 if empty, else JSON byte length (excluding NUL).
 * If length >= cap, nothing is written and the event remains queued. */
size_t qa_signal_poll_event(QASignal *h, char *buf, size_t cap);

/* Stateless framing helpers for Flows 0 and 1. */
size_t qa_signal_pack_rtp(uint8_t pt,
                          bool marker,
                          uint16_t seq,
                          uint32_t ts,
                          uint32_t ssrc,
                          const uint8_t *payload,
                          size_t payload_len,
                          uint8_t *out,
                          size_t out_cap);
bool qa_signal_parse_rtp(const uint8_t *pkt,
                         size_t len,
                         uint8_t *pt,
                         bool *marker,
                         uint16_t *seq,
                         uint32_t *ts,
                         uint32_t *ssrc,
                         size_t *payload_offset,
                         size_t *payload_len);
bool qa_signal_validate_rtcp(const uint8_t *pkt, size_t len);

/* Shared audio engine. Serialize calls per handle. Callbacks run synchronously
 * and must neither reenter nor free the handle. Packet pointers are borrowed
 * only until the callback returns. Keep codec functions live until free. */
typedef struct QAMedia QAMedia;

typedef bool (*QAMediaEmitFn)(void *ctx, const uint8_t *data, size_t len);

typedef struct {
    uint32_t struct_size;
    uint32_t _pad;
    void *(*encoder_create)(int32_t sample_rate, int32_t channels, int32_t bitrate_bps);
    void (*encoder_destroy)(void *enc);
    int32_t (*encoder_set_bitrate)(void *enc, int32_t bitrate_bps);
    int32_t (*encoder_set_dtx)(void *enc, int32_t enabled);
    int32_t (*encoder_set_packet_loss_perc)(void *enc, int32_t pct);
    int32_t (*encode_float)(void *enc,
                            const float *pcm,
                            int32_t frame_size,
                            uint8_t *out,
                            int32_t max_out_bytes);
    void *(*decoder_create)(int32_t sample_rate, int32_t channels);
    void (*decoder_destroy)(void *dec);
    int32_t (*decode_float)(void *dec,
                            const uint8_t *packet,
                            int32_t packet_len,
                            float *out_pcm,
                            int32_t frame_size,
                            int32_t decode_fec);
    int32_t (*decoder_reset)(void *dec);
} QAMediaCodecVTable;

typedef struct {
    uint32_t struct_size;
    uint32_t ssrc;
    uint32_t rtx_ssrc;
    uint8_t payload_type;
    uint8_t rtx_pt;
    uint8_t red_pt;
    bool red;
    bool rtx;
    bool publish;
    bool dtx;
    bool preserve_clock;
    uint32_t bitrate_bps;
    uint16_t initial_seq;
    uint16_t initial_rtx_seq;
    uint32_t initial_ts;
} QAMediaTxConfig;

typedef struct {
    uint32_t struct_size;
    uint32_t receiver_id;
    uint32_t participant_id;
    uint32_t track_id;
    uint32_t generation;
    uint32_t current_gen;
    bool is_rtx;
    bool is_red;
    bool is_quic;
    uint8_t _pad;
    uint32_t rtt_ms;
    uint32_t fallback_rtx_primary_ssrc;
    const char *session_key;
} QAMediaRxMeta;

typedef struct {
    uint32_t track_id;
    uint32_t source_epoch;
    uint32_t played_ms;
    uint32_t concealed_ms;
    uint32_t underruns;
    uint32_t buffer_ms;
    uint32_t packets_lost;
    uint32_t packets_recovered;
} QAMediaTrackStats;

typedef struct {
    uint32_t max_glitch_ms;
    uint32_t uplink_drops;
} QAMediaHealthStats;

typedef struct {
    uint32_t participant_id;
    uint32_t track_id;
    uint32_t ssrc;
    float level;
    uint8_t dbov;
    bool is_speaking;
    bool is_local;
    bool from_extension;
} QAMediaAudioLevel;

/* Media engine calls are not re-entrant: do not call qa_signal_media_* from emit callbacks. */
QAMedia *qa_signal_media_new(const QAMediaCodecVTable *vtable, uint32_t base_bitrate_bps);
void qa_signal_media_free(QAMedia *m);
bool qa_signal_media_configure_tx(QAMedia *m, const QAMediaTxConfig *cfg);
void qa_signal_media_set_muted(QAMedia *m, bool muted);
void qa_signal_media_set_bitrate(QAMedia *m, uint32_t bps);
void qa_signal_media_set_dtx(QAMedia *m, bool enabled);
void qa_signal_media_set_loss_hint(QAMedia *m, uint8_t pct);
void qa_signal_media_on_path_changed(QAMedia *m);
void qa_signal_media_reset_rebuffer(QAMedia *m);
void qa_signal_media_drop_session(QAMedia *m, const char *session_key);
void qa_signal_media_clear_receivers(QAMedia *m);
void qa_signal_media_note_uplink_drops(QAMedia *m, uint32_t count);
float qa_signal_media_encode_frame(QAMedia *m,
                                   const float *pcm,
                                   size_t pcm_len,
                                   bool is_quic,
                                   size_t max_datagram_bytes,
                                   uint64_t now_ms,
                                   void *emit_ctx,
                                   QAMediaEmitFn emit_rtp);
void qa_signal_media_ingest_rtp(QAMedia *m,
                                const uint8_t *pkt,
                                size_t pkt_len,
                                const QAMediaRxMeta *meta,
                                uint64_t arrival_ms,
                                uint64_t now_ms,
                                void *emit_ctx,
                                QAMediaEmitFn emit_rtcp);
void qa_signal_media_ingest_rtcp(QAMedia *m,
                                 const uint8_t *pkt,
                                 size_t pkt_len,
                                 bool is_quic,
                                 uint32_t rtt_ms,
                                 uint64_t now_ms,
                                 void *emit_ctx,
                                 QAMediaEmitFn emit_rtp);
void qa_signal_media_tick_rtcp(QAMedia *m,
                               uint64_t now_ms,
                               uint32_t rtt_ms,
                               void *emit_ctx,
                               QAMediaEmitFn emit_rtcp);
float qa_signal_media_render_frame(QAMedia *m,
                                   uint64_t now_ms,
                                   float *out_pcm,
                                   size_t out_len);
size_t qa_signal_media_stats(QAMedia *m,
                             QAMediaTrackStats *out_tracks,
                             size_t out_cap,
                             QAMediaHealthStats *out_health);
/* Set audio level callback interval in ms (0 disables; non-zero clamped to 20..=2000). */
void qa_signal_media_set_audio_level_interval_ms(QAMedia *m, uint32_t interval_ms);
/* Flush smoothed per-track audio levels (local + remote). When force is false,
 * flushes only once the configured interval has elapsed. Returns the total count
 * produced (at most 2 * 16 + 1 = 33), writing min(returned, out_cap) entries.
 * Returns 0 without flushing on invalid output args or when disabled/idle. */
size_t qa_signal_media_poll_audio_levels(QAMedia *m,
                                         uint64_t now_ms,
                                         bool force,
                                         QAMediaAudioLevel *out_levels,
                                         size_t out_cap);

#ifdef __cplusplus
}
#endif
#endif
