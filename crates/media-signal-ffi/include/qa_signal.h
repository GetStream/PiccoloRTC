/*
 * qa_signal.h — C ABI v1 of the sans-IO Signal v2 + QUIC media core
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
 * qa_signal_tick() at or before qa_signal_next_deadline_ms() (e.g. every
 * 15 ms) to drive deadlines, retries, and backoff.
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

#define QA_SIGNAL_ABI_VERSION 1u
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
    QA_SIGNAL_CMD_INBOUND_RTP = 6,   /* Routed Flow 0 RTP packet (populated route fields). */
    QA_SIGNAL_CMD_INBOUND_RTCP = 7,  /* Validated Flow 1 compound RTCP packet. */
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
    uint32_t generation;       /* INBOUND_RTP / INBOUND_RTCP */
    uint32_t ssrc;             /* INBOUND_RTP */
    uint32_t participant_id;   /* INBOUND_RTP (0 if unresolved) */
    uint32_t track_id;         /* INBOUND_RTP (0 if unresolved) */
    uint32_t receiver_id;      /* INBOUND_RTP */
    uint32_t layer_index;      /* INBOUND_RTP */
    uint32_t track_type;       /* INBOUND_RTP (QASignalTrackType) */
    uint32_t codec;            /* INBOUND_RTP (QASignalCodecId) */
    uint8_t payload_type;      /* INBOUND_RTP */
    bool is_rtx;               /* INBOUND_RTP */
    bool is_red;               /* INBOUND_RTP */
    uint8_t _pad;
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
/* Construct from strict RFC 8259 JSON object (rejects unknown fields, wrong types,
 * truncated/overflow integers, duplicate keys, and e2ee: true). */
QASignal *qa_signal_new_json(const char *config_json);
void qa_signal_free(QASignal *h);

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
void qa_signal_cursor(const QASignal *h, uint32_t *epoch, uint32_t *version);
/* Returns 0 if none/idle, else QA_SIGNAL_TRANSPORT_QUIC/TCP/WS. */
uint32_t qa_signal_active_transport(const QASignal *h);
/* Returns the active attached primary link_id (QUIC/TCP/WS), or 0 if not media-capable. */
uint32_t qa_signal_active_link_id(const QASignal *h);
bool qa_signal_media_capable(const QASignal *h);
size_t qa_signal_active_url(const QASignal *h, char *buf, size_t cap);
bool qa_signal_next_deadline_ms(const QASignal *h, uint64_t *out_ms);
bool qa_signal_resolve_ssrc(const QASignal *h, uint32_t ssrc, QASignalTrackRoute *out);
bool qa_signal_resolve_ssrc_media(const QASignal *h,
                                  uint32_t ssrc,
                                  uint8_t payload_type,
                                  QASignalTrackRoute *out);

/* Transport input callbacks. */
void qa_signal_on_link_connected(QASignal *h, uint32_t link_id, uint64_t now_ms);
void qa_signal_on_link_closed(QASignal *h, uint32_t link_id, uint64_t now_ms);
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
/* Raw QUIC datagram (Flows 0/1/2/3), enqueueing owned commands. */
void qa_signal_on_datagram(QASignal *h,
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

/* Synchronous CallState snapshot as NUL-terminated compact JSON (cached per epoch/version).
 * Returns JSON byte length (excluding NUL); if length >= cap, nothing is written. */
size_t qa_signal_snapshot_json(QASignal *h, char *buf, size_t cap);

/* Stateless framing helpers for Flows 0/1/2. */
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
size_t qa_signal_pack_red(uint8_t red_pt,
                          uint16_t seq,
                          uint32_t ts,
                          uint32_t ssrc,
                          uint8_t primary_pt,
                          bool marker,
                          const uint8_t *primary,
                          size_t primary_len,
                          uint8_t prev_pt,
                          uint16_t prev_ts_offset,
                          const uint8_t *prev,
                          size_t prev_len,
                          uint8_t *out,
                          size_t out_cap);
/* Returns block count (1 = primary only, 2 = redundant + primary, 0 = invalid). */
size_t qa_signal_unpack_red(const uint8_t *pkt,
                            size_t len,
                            uint8_t *primary_pt,
                            size_t *primary_off,
                            size_t *primary_len,
                            uint8_t *prev_pt,
                            uint16_t *prev_ts_offset,
                            size_t *prev_off,
                            size_t *prev_len);
bool qa_signal_validate_rtcp(const uint8_t *pkt, size_t len);
size_t qa_signal_encode_qst1(uint64_t seq,
                             bool is_final,
                             const QASignalTrackRxStats *tracks,
                             size_t count,
                             const QASignalAudioHealthStats *health,
                             uint8_t *out,
                             size_t out_cap);
bool qa_signal_decode_qst1(const uint8_t *data,
                           size_t len,
                           uint64_t *seq,
                           bool *is_final,
                           QASignalTrackRxStats *tracks_out,
                           size_t tracks_cap,
                           size_t *tracks_count,
                           QASignalAudioHealthStats *health_out);

#ifdef __cplusplus
}
#endif
#endif
