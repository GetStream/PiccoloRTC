#include "qa_opus.h"

#include <stdlib.h>

#include "opus.h"

struct QAOpusEncoder {
    OpusEncoder *inner;
    int32_t frame_samples;
    int32_t channels;
};

struct QAOpusDecoder {
    OpusDecoder *inner;
    int32_t max_samples;
    int32_t channels;
    int32_t last_mode_celt;
};

static int valid_format(int32_t rate, int32_t channels) {
    return (channels == 1 || channels == 2) &&
           (rate == 8000 || rate == 12000 || rate == 16000 || rate == 24000 || rate == 48000);
}

static int valid_buffers(const float *pcm, size_t samples, const uint8_t *packet, size_t bytes) {
    const uintptr_t a = (uintptr_t)pcm;
    const uintptr_t b = (uintptr_t)packet;
    const size_t pcm_bytes = samples * sizeof(float);
    return pcm != NULL && a % _Alignof(float) == 0 && a <= UINTPTR_MAX - pcm_bytes &&
           b <= UINTPTR_MAX - bytes && (a + pcm_bytes <= b || b + bytes <= a);
}

QAOpusEncoder *qa_opus_encoder_create(int32_t sample_rate, int32_t channels, int32_t bitrate_bps) {
    if (!valid_format(sample_rate, channels) ||
        bitrate_bps < 500 || bitrate_bps > 512000) {
        return NULL;
    }

    int err = OPUS_OK;
    OpusEncoder *inner = opus_encoder_create(sample_rate, channels, OPUS_APPLICATION_VOIP, &err);
    if (inner == NULL || err != OPUS_OK) {
        if (inner != NULL) {
            opus_encoder_destroy(inner);
        }
        return NULL;
    }

    if (opus_encoder_ctl(inner, OPUS_SET_BITRATE(bitrate_bps)) != OPUS_OK ||
        opus_encoder_ctl(inner, OPUS_SET_SIGNAL(OPUS_SIGNAL_VOICE)) != OPUS_OK ||
        opus_encoder_ctl(inner, OPUS_SET_EXPERT_FRAME_DURATION(OPUS_FRAMESIZE_20_MS)) != OPUS_OK ||
        opus_encoder_ctl(inner, OPUS_SET_COMPLEXITY(9)) != OPUS_OK ||
        opus_encoder_ctl(inner, OPUS_SET_INBAND_FEC(1)) != OPUS_OK ||
        opus_encoder_ctl(inner, OPUS_SET_PACKET_LOSS_PERC(0)) != OPUS_OK ||
        opus_encoder_ctl(inner, OPUS_SET_DTX(1)) != OPUS_OK) {
        opus_encoder_destroy(inner);
        return NULL;
    }

    QAOpusEncoder *enc = (QAOpusEncoder *)malloc(sizeof(QAOpusEncoder));
    if (enc == NULL) {
        opus_encoder_destroy(inner);
        return NULL;
    }
    enc->inner = inner;
    enc->frame_samples = sample_rate / 50;
    enc->channels = channels;
    return enc;
}

void qa_opus_encoder_destroy(QAOpusEncoder *enc) {
    if (enc == NULL) {
        return;
    }
    opus_encoder_destroy(enc->inner);
    free(enc);
}

int32_t qa_opus_encoder_set_bitrate(QAOpusEncoder *enc, int32_t bitrate_bps) {
    if (enc == NULL || bitrate_bps < 500 || bitrate_bps > 512000) {
        return OPUS_BAD_ARG;
    }
    return (int32_t)opus_encoder_ctl(enc->inner, OPUS_SET_BITRATE(bitrate_bps));
}

int32_t qa_opus_encoder_set_dtx(QAOpusEncoder *enc, int32_t enabled) {
    if (enc == NULL) {
        return OPUS_BAD_ARG;
    }
    return (int32_t)opus_encoder_ctl(enc->inner, OPUS_SET_DTX(enabled ? 1 : 0));
}

int32_t qa_opus_encoder_set_packet_loss_perc(QAOpusEncoder *enc, int32_t pct) {
    if (enc == NULL) {
        return OPUS_BAD_ARG;
    }
    int32_t clamped = pct < 0 ? 0 : (pct > 50 ? 50 : pct);
    return (int32_t)opus_encoder_ctl(enc->inner, OPUS_SET_PACKET_LOSS_PERC(clamped));
}

int32_t qa_opus_encode_float(
    QAOpusEncoder *enc,
    const float *pcm,
    int32_t frame_size,
    uint8_t *out,
    int32_t max_out_bytes) {
    if (enc == NULL || out == NULL || frame_size != enc->frame_samples || max_out_bytes <= 0 ||
        !valid_buffers(pcm, (size_t)frame_size * enc->channels, out, (size_t)max_out_bytes)) {
        return OPUS_BAD_ARG;
    }
    return (int32_t)opus_encode_float(enc->inner, pcm, frame_size, out, max_out_bytes);
}

QAOpusDecoder *qa_opus_decoder_create(int32_t sample_rate, int32_t channels) {
    if (!valid_format(sample_rate, channels)) {
        return NULL;
    }

    int err = OPUS_OK;
    OpusDecoder *inner = opus_decoder_create(sample_rate, channels, &err);
    if (inner == NULL || err != OPUS_OK) {
        if (inner != NULL) {
            opus_decoder_destroy(inner);
        }
        return NULL;
    }

    QAOpusDecoder *dec = (QAOpusDecoder *)malloc(sizeof(QAOpusDecoder));
    if (dec == NULL) {
        opus_decoder_destroy(inner);
        return NULL;
    }
    dec->inner = inner;
    dec->max_samples = sample_rate * 120 / 1000;
    dec->channels = channels;
    dec->last_mode_celt = 0;
    return dec;
}

void qa_opus_decoder_destroy(QAOpusDecoder *dec) {
    if (dec == NULL) {
        return;
    }
    opus_decoder_destroy(dec->inner);
    free(dec);
}

int32_t qa_opus_decode_float(
    QAOpusDecoder *dec,
    const uint8_t *packet,
    int32_t packet_len,
    float *out_pcm,
    int32_t frame_size,
    int32_t decode_fec) {
    if (dec == NULL || frame_size <= 0 || frame_size > dec->max_samples || packet_len < 0 ||
        !valid_buffers(out_pcm, (size_t)frame_size * dec->channels, packet, (size_t)packet_len)) {
        return OPUS_BAD_ARG;
    }
    if ((packet == NULL) != (packet_len == 0) || (packet == NULL && decode_fec)) {
        return OPUS_BAD_ARG;
    }
    if (decode_fec && (dec->last_mode_celt || opus_packet_has_lbrr(packet, packet_len) <= 0)) {
        return OPUS_INVALID_PACKET;
    }
    const int32_t is_celt = (packet != NULL && packet_len > 0) ? ((packet[0] & 0x80) != 0) : dec->last_mode_celt;
    int32_t ret = (int32_t)opus_decode_float(
        dec->inner,
        packet,
        packet_len,
        out_pcm,
        frame_size,
        decode_fec ? 1 : 0);
    if (ret > 0 && !decode_fec && packet != NULL && packet_len > 0) {
        dec->last_mode_celt = is_celt;
    }
    return ret;
}

int32_t qa_opus_decoder_reset(QAOpusDecoder *dec) {
    if (dec == NULL) {
        return OPUS_BAD_ARG;
    }
    int32_t ret = (int32_t)opus_decoder_ctl(dec->inner, OPUS_RESET_STATE);
    if (ret == OPUS_OK) {
        dec->last_mode_celt = 0;
    }
    return ret;
}
