#!/usr/bin/env python3
"""Objective audio quality, latency, and dropout scorer for Piccolo vs WebRTC."""

import argparse
import json
import math
import statistics
import sys
from pathlib import Path
import numpy as np
from scipy.signal import correlate, resample_poly
from pesq import pesq
from pystoi import stoi

_BENCH_ROOT = str(Path(__file__).resolve().parent.parent)
if _BENCH_ROOT not in sys.path:
    sys.path.insert(0, _BENCH_ROOT)

from audio_dsp import (
    active_dropout_stats,
    analyze_span_artifacts,
    best_ncc_lag as _best_ncc_lag,
    detect_sentence_spans,
    frame_rms_db,
    read_wav_f64,
    slice_with_pad,
)
from generate_ref import make_chirp


def read_wav_f32(path: str) -> tuple[int, np.ndarray]:
    sr, data = read_wav_f64(path)
    return sr, data.astype(np.float32)


def find_chirp(
    sig: np.ndarray, chirp: np.ndarray, search_start: int, search_end: int
) -> tuple[int, float, float, float]:
    """Find chirp via O(N) normalized cross-correlation (NCC) and amplitude ratio.

    Returns (sample_idx, snr_db, ncc, amp_ratio).
    """
    lo = max(0, search_start)
    hi = min(sig.size, search_end)
    m = chirp.size
    if hi - lo < m:
        return -1, -99.0, 0.0, 0.0
    seg = sig[lo:hi].astype(np.float64)
    c = chirp.astype(np.float64)
    xcorr = np.abs(correlate(seg, c, mode="valid", method="fft"))
    if xcorr.size == 0:
        return -1, -99.0, 0.0, 0.0
    c_energy = float(np.dot(c, c)) + 1e-12
    c_norm = math.sqrt(c_energy)
    # Sliding local energy of `seg` over window length `m` via cumulative sum.
    sq = seg * seg
    csum = np.empty(sq.size + 1, dtype=np.float64)
    csum[0] = 0.0
    np.cumsum(sq, out=csum[1:])
    local_energy = np.maximum(csum[m:] - csum[:-m], 0.0)
    denom = np.sqrt(local_energy) * c_norm + 1e-12
    ncc_arr = xcorr / denom
    # Score by NCC, ignoring near-silent windows where amp_ratio is tiny.
    amp_arr = xcorr / c_energy
    masked_ncc = np.where(amp_arr >= 0.05, ncc_arr, 0.0)
    idx = int(np.argmax(masked_ncc))
    ncc = float(ncc_arr[idx])
    amp_ratio = float(amp_arr[idx])
    peak = float(xcorr[idx])
    noise_floor = float(np.median(xcorr)) + 1e-12
    snr_db = 20.0 * math.log10((peak + 1e-12) / noise_floor)
    return lo + idx, round(snr_db, 2), round(ncc, 4), round(amp_ratio, 4)


def log_spectral_distance_db(ref: np.ndarray, deg: np.ndarray, sr: int) -> float:
    n_fft = 1024
    hop = 512
    win = np.hanning(n_fft)
    vals = []
    min_len = min(ref.size, deg.size)
    for start in range(0, min_len - n_fft + 1, hop):
        r = ref[start : start + n_fft]
        d = deg[start : start + n_fft]
        if np.sqrt(np.mean(r * r)) < 1e-3:
            continue
        rm = np.abs(np.fft.rfft(r * win))
        dm = np.abs(np.fft.rfft(d * win))
        rl = 20.0 * np.log10(rm + 1e-5)
        dl = 20.0 * np.log10(dm + 1e-5)
        vals.append(float(np.sqrt(np.mean((rl - dl) ** 2))))
    return round(float(np.mean(vals)), 3) if vals else float("nan")


def segmental_snr_db(ref: np.ndarray, deg: np.ndarray, sr: int) -> float:
    frame = int(0.02 * sr)
    vals = []
    min_len = min(ref.size, deg.size)
    for start in range(0, min_len - frame + 1, frame):
        r = ref[start : start + frame]
        d = deg[start : start + frame]
        e_sig = float(np.sum(r * r))
        if e_sig / frame < 1e-5:
            continue
        e_err = float(np.sum((r - d) ** 2))
        snr = 10.0 * math.log10((e_sig + 1e-12) / (e_err + 1e-12))
        vals.append(max(-10.0, min(35.0, snr)))
    return round(float(np.mean(vals)), 2) if vals else float("nan")


def align_speech_offset(ref_seg: np.ndarray, deg_window: np.ndarray, sr: int) -> tuple[int, float]:
    """Coarse-to-fine NCC alignment returning (sample_offset_in_deg_window, refined_ncc)."""
    if deg_window.size <= ref_seg.size or ref_seg.size == 0:
        return 0, 0.0
    factor = max(1, sr // 8000)
    r8 = resample_poly(ref_seg, 1, factor)
    d8 = resample_poly(deg_window, 1, factor)
    if d8.size < r8.size or r8.size == 0:
        return 0, 0.0
    idx8, coarse_ncc = _best_ncc_lag(r8, d8)
    coarse = idx8 * factor
    # Refine within +/- 20 ms at full sample rate using NCC.
    refine_pad = int(0.02 * sr)
    r_lo = max(0, coarse - refine_pad)
    r_hi = min(deg_window.size, coarse + ref_seg.size + refine_pad)
    if r_hi - r_lo < ref_seg.size:
        return coarse, round(coarse_ncc, 4)
    best_local, fine_ncc = _best_ncc_lag(ref_seg, deg_window[r_lo:r_hi])
    return r_lo + best_local, round(fine_ncc, 4)


def compute_blackout_recovery_ms(
    out: np.ndarray, sr: int, recv_start_unix_ms: float | None, blackout_end_unix_ms: float | None,
    ref_speech: np.ndarray, speech_offset: int = 0,
) -> float | None:
    if recv_start_unix_ms is None or blackout_end_unix_ms is None:
        return None
    if blackout_end_unix_ms < recv_start_unix_ms:
        return None
    start_sample = int(round((blackout_end_unix_ms - recv_start_unix_ms) * sr / 1000.0))
    if start_sample >= out.size:
        return None
    win = int(0.02 * sr)
    hop = int(0.005 * sr)
    threshold = 10.0 ** (-35.0 / 20.0)  # -35 dBFS (~0.0178)
    # Require two disjoint consecutive 20 ms windows >= threshold (40 ms sustained)
    # so a single impulse can never trigger false recovery.
    limit = min(out.size - 2 * win, start_sample + int(5.0 * sr))
    radius = int(1.0 * sr)
    for pos in range(start_sample, limit + 1, hop):
        candidate = out[pos : pos + 2 * win]
        if np.any(np.mean(candidate.reshape(2, win) ** 2, axis=1) < threshold ** 2):
            continue
        c64 = candidate.astype(np.float64)
        c_energy = float(np.dot(c64, c64))
        c_ac = c64 - float(np.mean(c64))
        c_var = float(np.dot(c_ac, c_ac))
        # Reject constant DC or near-flat segments.
        if c_var <= 1e-8 or c_var < 0.05 * c_energy:
            continue
        # Search within +/- 1000 ms of the expected speech position to tolerate playout delay changes.
        center = pos - speech_offset
        lo = max(0, center - radius)
        hi = min(ref_speech.size, center + radius + 2 * win)
        if hi - lo < candidate.size:
            continue
        ref_win = ref_speech[lo:hi].astype(np.float64)
        # Compute AC-centered NCC across sliding windows in ref_win.
        m = c_ac.size
        csum_r = np.empty(ref_win.size + 1, dtype=np.float64)
        csum_r[0] = 0.0
        np.cumsum(ref_win, out=csum_r[1:])
        win_sum = csum_r[m:] - csum_r[:-m]
        csum_r2 = np.empty(ref_win.size + 1, dtype=np.float64)
        csum_r2[0] = 0.0
        np.cumsum(ref_win * ref_win, out=csum_r2[1:])
        win_e = np.maximum(csum_r2[m:] - csum_r2[:-m], 0.0)
        win_var = np.maximum(win_e - (win_sum * win_sum) / m, 0.0)
        xc_ac = correlate(ref_win, c_ac, mode="valid", method="fft")
        ncc_arr = xc_ac / (np.sqrt(win_var) * math.sqrt(c_var) + 1e-12)
        valid = (
            (win_var > 1e-8)
            & (win_var >= 0.05 * win_e)
            & (win_e >= 0.1 * c_energy)
            & (c_energy >= 0.1 * win_e)
            & (win_var >= 0.1 * c_var)
            & (c_var >= 0.1 * win_var)
        )
        masked = np.where(valid, ncc_arr, -1.0)
        lag = int(np.argmax(masked))
        ncc_ac = float(masked[lag])
        if ncc_ac >= 0.25:
            return round((pos - start_sample) * 1000.0 / sr, 1)
    return None


def psnr_db(ref: np.ndarray, deg: np.ndarray) -> float:
    """Full-scale waveform PSNR (dB) over utterance-aligned speech (max 99.0 dB)."""
    min_len = min(ref.size, deg.size)
    if min_len == 0:
        return float("nan")
    diff = ref[:min_len].astype(np.float64) - deg[:min_len].astype(np.float64)
    mse = float(np.mean(diff * diff))
    if mse <= 1e-10:
        return 99.0
    return round(min(99.0, 20.0 * math.log10(1.0 / math.sqrt(mse))), 2)


def active_coverage_pct(ref: np.ndarray, out: np.ndarray, sr: int) -> float | None:
    frame = max(1, int(0.01 * sr))
    active = np.count_nonzero(frame_rms_db(ref, frame) > -45)
    if not active or out.size < frame:
        return None
    return round(100.0 * np.count_nonzero(frame_rms_db(out, frame) > -45) / active, 1)


def analyze_audio_artifacts(
    ref_speech: np.ndarray,
    deg_speech: np.ndarray,
    sr: int,
    deg_start: int = 0,
) -> dict:
    """Deterministic DSP integrity metrics over a single aligned span."""
    art = analyze_span_artifacts(
        [ref_speech],
        [deg_speech],
        [deg_start],
        sr=sr,
        ref_noise=ref_speech,
        deg_noise=deg_speech,
    )
    art["active_coverage_pct"] = active_coverage_pct(ref_speech, deg_speech, sr)
    return art


def emodel_mos(latency_ms: float | None, conceal_pct: float | None) -> float | None:
    """ITU-T G.107 simplified E-Model diagnostic heuristic (1.0..4.5).

    Returns None when either latency_ms or conceal_pct is missing.
    """
    if latency_ms is None or conceal_pct is None:
        return None
    d = max(0.0, float(latency_ms))
    p = max(0.0, float(conceal_pct))
    r0 = 93.2
    id_imp = 0.024 * d + 0.11 * max(0.0, d - 177.3)
    ie_eff = 95.0 * p / (p + 10.0)
    r = max(0.0, min(100.0, r0 - id_imp - ie_eff))
    if r <= 0.0:
        return 1.0
    if r >= 100.0:
        return 4.5
    mos = 1.0 + 0.035 * r + r * (r - 60.0) * (100.0 - r) * 7e-6
    return round(max(1.0, min(4.5, mos)), 3)


def score_capture(
    ref_wav: str,
    ref_meta: dict,
    out_wav: str,
    send_meta: dict | None = None,
    recv_meta: dict | None = None,
    blackout_end_unix_ms: float | None = None,
    conceal_pct: float | None = None,
) -> dict:
    sr_r, ref = read_wav_f32(ref_wav)
    sr_o, out = read_wav_f32(out_wav)
    if sr_r != sr_o:
        raise ValueError(f"Sample rate mismatch: ref={sr_r} out={sr_o}")
    sr = sr_r

    # Backward-compatible chirp reconstruction using recorded chirp_len.
    chirp_len = int(ref_meta.get("chirp_len", round(0.05 * sr)))
    chirp = make_chirp(sr, duration_s=chirp_len / float(sr))

    # Clock offset between receiver recording start and sender playback start.
    clock_delta_ms = None
    recv_start_unix_ms = None
    if send_meta and recv_meta:
        s_ms = send_meta.get("send_start_unix_ms")
        r_ms = recv_meta.get("recv_start_unix_ms")
        if s_ms is not None and r_ms is not None:
            recv_start_unix_ms = float(r_ms)
            clock_delta_ms = float(r_ms) - float(s_ms)
    elif recv_meta and recv_meta.get("recv_start_unix_ms") is not None:
        recv_start_unix_ms = float(recv_meta["recv_start_unix_ms"])

    start_ref = int(ref_meta["start_chirp_idx"])
    end_ref = int(ref_meta["end_chirp_idx"])
    speech_start = int(ref_meta["speech_start_idx"])
    speech_end = int(ref_meta["speech_end_idx"])

    approx_offset_samples = int(round(-(clock_delta_ms or 0.0) * sr / 1000.0))
    win_pre = int(0.4 * sr)
    win_post_start = int(3.0 * sr)
    win_post_end = int(3.0 * sr)

    start_idx, start_snr, start_ncc, start_amp = find_chirp(
        out,
        chirp,
        start_ref + approx_offset_samples - win_pre,
        start_ref + approx_offset_samples + win_post_start,
    )
    end_idx, end_snr, end_ncc, end_amp = find_chirp(
        out,
        chirp,
        end_ref + approx_offset_samples - win_pre,
        end_ref + approx_offset_samples + win_post_end,
    )

    start_locked = start_idx >= 0 and start_ncc >= 0.35 and start_amp >= 0.10
    end_locked = end_idx >= 0 and end_ncc >= 0.35 and end_amp >= 0.10

    latency_start_ms = None
    latency_end_ms = None
    if start_locked:
        latency_start_ms = round((start_idx - start_ref) * 1000.0 / sr + (clock_delta_ms or 0.0), 2)
    if end_locked:
        latency_end_ms = round((end_idx - end_ref) * 1000.0 / sr + (clock_delta_ms or 0.0), 2)

    # Full-speech cross-correlation is decoupled from chirp drops.
    ref_speech = ref[speech_start:speech_end]
    g_lo = max(0, speech_start + approx_offset_samples - int(0.4 * sr))
    g_hi = min(out.size, speech_end + approx_offset_samples + int(2.0 * sr))
    if g_hi - g_lo >= ref_speech.size:
        g_off, _ = align_speech_offset(ref_speech, out[g_lo:g_hi], sr)
        global_deg_start = g_lo + g_off
    else:
        global_deg_start = max(0, speech_start + approx_offset_samples)
    global_shift = global_deg_start - speech_start
    latency_speech_ms = round(global_shift * 1000.0 / sr + (clock_delta_ms or 0.0), 2)

    deg_speech_global = slice_with_pad(out, global_deg_start, ref_speech.size)

    # Per-utterance alignment handles legitimate mid-call adaptive jitter buffer steps.
    raw_sentences = ref_meta.get("sentences") or []
    if raw_sentences:
        spans = [(int(s["start_idx"]), int(s["end_idx"])) for s in raw_sentences]
    else:
        spans = detect_sentence_spans(ref, speech_start, speech_end, sr)

    utterance_pad = int(0.35 * sr)
    aligned_ref_parts: list[np.ndarray] = []
    aligned_deg_parts: list[np.ndarray] = []
    aligned_deg_starts: list[int] = []
    sentence_latencies_ms: list[float | None] = []
    sentence_nccs: list[float] = []
    valid_sentence_lats: list[float] = []
    for s_start, s_end in spans:
        r_seg = ref[s_start:s_end]
        if r_seg.size < int(0.25 * sr):
            continue
        est = s_start + global_shift
        w_lo = max(0, est - utterance_pad)
        w_hi = min(out.size, est + r_seg.size + utterance_pad)
        lat_opt: float | None = None
        local_ncc = 0.0
        if w_hi - w_lo >= r_seg.size:
            local_off, local_ncc = align_speech_offset(r_seg, out[w_lo:w_hi], sr)
            if local_ncc >= 0.25:
                d_start = w_lo + local_off
                lat_opt = round((d_start - s_start) * 1000.0 / sr + (clock_delta_ms or 0.0), 2)
                valid_sentence_lats.append(lat_opt)
            else:
                d_start = est
        else:
            d_start = est
        sentence_latencies_ms.append(lat_opt)
        sentence_nccs.append(local_ncc)
        aligned_ref_parts.append(r_seg)
        aligned_deg_parts.append(slice_with_pad(out, d_start, r_seg.size))
        aligned_deg_starts.append(d_start)

    if aligned_ref_parts:
        ref_eval = np.concatenate(aligned_ref_parts)
        deg_eval = np.concatenate(aligned_deg_parts)
    else:
        ref_eval = ref_speech
        deg_eval = deg_speech_global

    latency_ms = (
        round(float(statistics.median(valid_sentence_lats)), 2)
        if valid_sentence_lats
        else latency_speech_ms
    )
    adj_steps = [
        abs(sentence_latencies_ms[i] - sentence_latencies_ms[i - 1])
        for i in range(1, len(sentence_latencies_ms))
        if sentence_latencies_ms[i] is not None and sentence_latencies_ms[i - 1] is not None
    ]
    max_jitter_step_ms = round(max(adj_steps), 2) if adj_steps else None
    if len(valid_sentence_lats) >= 2:
        drift_ms = round(valid_sentence_lats[-1] - valid_sentence_lats[0], 2)
    else:
        drift_ms = (
            round(latency_end_ms - latency_start_ms, 2)
            if latency_start_ms is not None and latency_end_ms is not None
            else None
        )

    out_rms = float(np.sqrt(np.mean(deg_eval * deg_eval)))
    out_rms_dbfs = round(20.0 * math.log10(out_rms + 1e-12), 2)

    # Downsample to 16 kHz for ITU-T P.862.2 WB-PESQ and ESTOI.
    ref16 = resample_poly(ref_eval, 1, sr // 16000)
    deg16 = resample_poly(deg_eval, 1, sr // 16000)
    pesq_wb_aligned = None
    pesq_err = None
    try:
        pesq_wb_aligned = round(float(pesq(16000, ref16, deg16, "wb")), 3)
    except Exception as exc:
        pesq_err = str(exc)

    try:
        estoi = round(float(stoi(ref16, deg16, 16000, extended=True)), 4)
    except Exception:
        estoi = None

    ref16_g = resample_poly(ref_speech, 1, sr // 16000)
    deg16_g = resample_poly(deg_speech_global, 1, sr // 16000)
    pesq_wb_global = None
    pesq_global_err = None
    try:
        pesq_wb_global = round(float(pesq(16000, ref16_g, deg16_g, "wb")), 3)
    except Exception as exc:
        pesq_global_err = str(exc)
    try:
        estoi_global = round(float(stoi(ref16_g, deg16_g, 16000, extended=True)), 4)
    except Exception:
        estoi_global = None

    drop_frames, active_ref_frames, dropout_pct, max_gap_ms = active_dropout_stats(
        ref_speech, deg_speech_global, sr
    )
    recovery_ms = compute_blackout_recovery_ms(
        out, sr, recv_start_unix_ms, blackout_end_unix_ms, ref_speech, global_deg_start
    )
    psnr = psnr_db(ref_eval, deg_eval)
    mos_emodel = emodel_mos(latency_ms, conceal_pct)
    artifacts = analyze_span_artifacts(
        aligned_ref_parts if aligned_ref_parts else [ref_speech],
        aligned_deg_parts if aligned_deg_parts else [deg_speech_global],
        aligned_deg_starts if aligned_deg_starts else [global_deg_start],
        sr=sr,
        ref_noise=ref_speech,
        deg_noise=deg_speech_global,
    )
    # Alignment-immune active coverage over the full chirp-excluded output speech window.
    frame_10 = max(1, int(0.01 * sr))
    out_lo = max(0, speech_start + approx_offset_samples - int(0.4 * sr))
    out_hi = min(out.size, speech_end + approx_offset_samples + int(3.0 * sr))
    coverage = out[out_lo:max(out_lo, out_hi)].copy()
    for locked, idx in ((start_locked, start_idx), (end_locked, end_idx)):
        if locked:
            a = max(0, idx - out_lo - frame_10)
            b = max(0, idx + chirp_len - out_lo + frame_10)
            coverage[a:b] = 0
    artifacts["active_coverage_pct"] = active_coverage_pct(ref_speech, coverage, sr)

    res = {
        "wb_pesq": pesq_wb_global,
        "wb_pesq_aligned": pesq_wb_aligned,
        "mos_emodel": mos_emodel,
        "pesq_error": pesq_global_err or pesq_err,
        "estoi": estoi,
        "estoi_global": estoi_global,
        "psnr_db": psnr,
        "lsd_db": log_spectral_distance_db(ref_eval, deg_eval, sr),
        "seg_snr_db": segmental_snr_db(ref_eval, deg_eval, sr),
        "latency_ms": latency_ms,
        "latency_speech_ms": latency_speech_ms,
        "latency_start_ms": latency_start_ms,
        "latency_end_ms": latency_end_ms,
        "latency_drift_ms": drift_ms,
        "max_jitter_step_ms": max_jitter_step_ms,
        "sentence_latencies_ms": sentence_latencies_ms,
        "sentence_nccs": sentence_nccs,
        "start_chirp_snr_db": start_snr,
        "end_chirp_snr_db": end_snr,
        "start_chirp_ncc": start_ncc,
        "end_chirp_ncc": end_ncc,
        "dropout_frames_20ms": drop_frames,
        "active_ref_frames": active_ref_frames,
        "dropout_pct": dropout_pct,
        "max_gap_ms": max_gap_ms,
        "recovery_ms": recovery_ms,
        "blackout_recovery_ms": recovery_ms,
        "out_rms_dbfs": out_rms_dbfs,
        "out_duration_s": out.size / sr if sr else 0.0,
    }
    res.update(artifacts)
    return res


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ref-wav", required=True)
    ap.add_argument("--ref-meta", required=True)
    ap.add_argument("--out-wav", required=True)
    ap.add_argument("--send-meta", default="")
    ap.add_argument("--recv-meta", default="")
    ap.add_argument("--blackout-end-unix-ms", type=float, default=None)
    ap.add_argument("--event-end-unix-ms", type=float, default=None)
    ap.add_argument("--conceal-pct", type=float, default=None)
    ap.add_argument("--json-out", default="")
    args = ap.parse_args()

    with open(args.ref_meta, "r", encoding="utf-8") as f:
        ref_meta = json.load(f)
    send_meta = None
    if args.send_meta:
        with open(args.send_meta, "r", encoding="utf-8") as f:
            send_meta = json.load(f)
    recv_meta = None
    if args.recv_meta:
        with open(args.recv_meta, "r", encoding="utf-8") as f:
            recv_meta = json.load(f)

    event_end_ms = args.event_end_unix_ms if args.event_end_unix_ms is not None else args.blackout_end_unix_ms
    result = score_capture(
        args.ref_wav,
        ref_meta,
        args.out_wav,
        send_meta=send_meta,
        recv_meta=recv_meta,
        blackout_end_unix_ms=event_end_ms,
        conceal_pct=args.conceal_pct,
    )
    rendered = json.dumps(result, indent=2)
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            f.write(rendered + "\n")
    print(rendered)


if __name__ == "__main__":
    main()
