#include "qa_opus.h"

#include <stdlib.h>

#include "opus.h"

struct QAOpusEncoder {
    OpusEncoder *inner;
};

struct QAOpusDecoder {
    OpusDecoder *inner;
};

QAOpusEncoder *qa_opus_encoder_create(int32_t sample_rate, int32_t channels, int32_t bitrate_bps) {
    if ((sample_rate != 8000 && sample_rate != 12000 && sample_rate != 16000 &&
         sample_rate != 24000 && sample_rate != 48000) ||
        (channels != 1 && channels != 2) ||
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
    int32_t clamped = pct < 0 ? 0 : (pct > 100 ? 100 : pct);
    return (int32_t)opus_encoder_ctl(enc->inner, OPUS_SET_PACKET_LOSS_PERC(clamped));
}

int32_t qa_opus_encode_float(
    QAOpusEncoder *enc,
    const float *pcm,
    int32_t frame_size,
    uint8_t *out,
    int32_t max_out_bytes) {
    if (enc == NULL || pcm == NULL || out == NULL || frame_size <= 0 || max_out_bytes <= 0) {
        return OPUS_BAD_ARG;
    }
    return (int32_t)opus_encode_float(enc->inner, pcm, frame_size, out, max_out_bytes);
}

QAOpusDecoder *qa_opus_decoder_create(int32_t sample_rate, int32_t channels) {
    if ((sample_rate != 8000 && sample_rate != 12000 && sample_rate != 16000 &&
         sample_rate != 24000 && sample_rate != 48000) ||
        (channels != 1 && channels != 2)) {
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
    if (dec == NULL || out_pcm == NULL || frame_size <= 0 || packet_len < 0) {
        return OPUS_BAD_ARG;
    }
    if (packet == NULL) {
        if (packet_len != 0 || decode_fec != 0) {
            return OPUS_BAD_ARG;
        }
        return (int32_t)opus_decode_float(dec->inner, NULL, 0, out_pcm, frame_size, 0);
    }
    if (packet_len == 0) {
        return OPUS_BAD_ARG;
    }
    if (decode_fec && opus_packet_has_lbrr(packet, packet_len) <= 0) {
        return OPUS_INVALID_PACKET;
    }
    return (int32_t)opus_decode_float(
        dec->inner,
        packet,
        packet_len,
        out_pcm,
        frame_size,
        decode_fec ? 1 : 0);
}

int32_t qa_opus_decoder_reset(QAOpusDecoder *dec) {
    if (dec == NULL) {
        return OPUS_BAD_ARG;
    }
    return (int32_t)opus_decoder_ctl(dec->inner, OPUS_RESET_STATE);
}
