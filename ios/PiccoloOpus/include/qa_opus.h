#ifndef QA_OPUS_H
#define QA_OPUS_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct QAOpusEncoder QAOpusEncoder;
typedef struct QAOpusDecoder QAOpusDecoder;

/* Create a VOIP Opus encoder with in-band FEC on (10% expected loss) and DTX on. */
QAOpusEncoder *qa_opus_encoder_create(int32_t sample_rate, int32_t channels, int32_t bitrate_bps);
void qa_opus_encoder_destroy(QAOpusEncoder *enc);

int32_t qa_opus_encoder_set_bitrate(QAOpusEncoder *enc, int32_t bitrate_bps);
int32_t qa_opus_encoder_set_dtx(QAOpusEncoder *enc, int32_t enabled);
int32_t qa_opus_encoder_set_inband_fec(QAOpusEncoder *enc, int32_t enabled);
int32_t qa_opus_encoder_set_packet_loss_perc(QAOpusEncoder *enc, int32_t pct);

/* Encode one float32 frame; returns encoded byte count (> 0) or negative error code. */
int32_t qa_opus_encode_float(
    QAOpusEncoder *enc,
    const float *pcm,
    int32_t frame_size,
    uint8_t *out,
    int32_t max_out_bytes);

/* Create an Opus float decoder. */
QAOpusDecoder *qa_opus_decoder_create(int32_t sample_rate, int32_t channels);
void qa_opus_decoder_destroy(QAOpusDecoder *dec);

/*
 * Decode one Opus packet into float32 PCM.
 * When `packet == NULL && packet_len == 0`, runs native Opus PLC.
 * When `decode_fec != 0`, reconstructs the lost previous frame from `packet`'s LBRR data.
 * Returns decoded samples per channel (> 0) or negative error code.
 */
int32_t qa_opus_decode_float(
    QAOpusDecoder *dec,
    const uint8_t *packet,
    int32_t packet_len,
    float *out_pcm,
    int32_t frame_size,
    int32_t decode_fec);

int32_t qa_opus_decoder_reset(QAOpusDecoder *dec);

#ifdef __cplusplus
}
#endif

#endif /* QA_OPUS_H */
