#!/usr/bin/env python3
"""Shared deterministic DSP metrics for bench/webrtc-compare and bench/audio-integrity."""

from __future__ import annotations

import math
import wave
from pathlib import Path
from typing import Any

import numpy as np
from scipy import signal
from scipy.linalg import solve_toeplitz

SR = 48_000
FRAME_20MS = 960


def read_wav_f64(path: str | Path, expected_sr: int | None = None) -> tuple[int, np.ndarray]:
    """Read a 16-bit PCM WAV as mono float64 in [-1, 1]."""
    with wave.open(str(path), "rb") as w:
        sr = w.getframerate()
        ch = w.getnchannels()
        sw = w.getsampwidth()
        raw = w.readframes(w.getnframes())
    if expected_sr is not None and sr != expected_sr:
        raise ValueError(f"{path}: expected {expected_sr} Hz, got {sr}")
    if sw != 2:
        raise ValueError(f"{path}: expected 16-bit PCM WAV, got {sw * 8}-bit")
    data = np.frombuffer(raw, dtype=np.int16).astype(np.float64) / 32768.0
    if ch > 1:
        data = data.reshape(-1, ch).mean(axis=1)
    return sr, data


def rms_db(x: np.ndarray) -> float:
    if x.size == 0:
        return -180.0
    return float(10.0 * np.log10(max(float(np.mean(x * x)), 1e-18)))


def frame_rms_db(x: np.ndarray, frame: int = FRAME_20MS) -> np.ndarray:
    n = x.size // frame
    if n == 0:
        return np.zeros(0, dtype=np.float64)
    frames = x[: n * frame].reshape(n, frame)
    return 10.0 * np.log10(np.maximum(np.mean(frames * frames, axis=1), 1e-18))


def best_ncc_lag(ref_sig: np.ndarray, deg_sig: np.ndarray) -> tuple[int, float]:
    """Find best valid offset of ref_sig inside deg_sig using normalized cross-correlation."""
    if deg_sig.size < ref_sig.size or ref_sig.size == 0:
        return 0, 0.0
    r = ref_sig.astype(np.float64)
    d = deg_sig.astype(np.float64)
    xc = signal.correlate(d, r, mode="valid", method="fft")
    r_energy = float(np.dot(r, r)) + 1e-12
    sq = d * d
    csum = np.empty(sq.size + 1, dtype=np.float64)
    csum[0] = 0.0
    np.cumsum(sq, out=csum[1:])
    local_e = np.maximum(csum[r.size :] - csum[: -r.size], 0.0)
    amp_ratio = xc / r_energy
    ncc_arr = xc / (np.sqrt(local_e) * math.sqrt(r_energy) + 1e-12)
    masked = np.where(amp_ratio >= 0.05, ncc_arr, -1.0)
    idx = int(np.argmax(masked))
    best_ncc = float(ncc_arr[idx]) if masked[idx] > -1.0 else 0.0
    return idx, best_ncc


def align_signed_lag(
    ref: np.ndarray,
    sig: np.ndarray,
    max_lag_s: float = 0.6,
    sr: int = SR,
) -> tuple[int, float, np.ndarray]:
    """Align ref to sig allowing positive or negative lag (in samples).

    Positive lag means sig is delayed relative to ref. Returns (lag, corr, ref_aligned)
    where ref_aligned has the same length as sig.
    """
    n = min(ref.size, sig.size)
    if n == 0:
        return 0, 0.0, np.zeros(sig.size, dtype=np.float64)
    max_lag = min(int(max_lag_s * sr), max(1, n - 1))
    r = ref[:n] - np.mean(ref[:n])
    s = sig[:n] - np.mean(sig[:n])
    rn = float(np.linalg.norm(r))
    sn = float(np.linalg.norm(s))
    if rn < 1e-8 or sn < 1e-8:
        return 0, 0.0, np.zeros(sig.size, dtype=np.float64)
    fft_len = 1 << int(np.ceil(np.log2(2 * n)))
    cc = np.fft.irfft(np.fft.rfft(s, fft_len) * np.conj(np.fft.rfft(r, fft_len)), fft_len)
    pos = cc[: max_lag + 1]
    neg = cc[fft_len - max_lag :]
    pos_idx = int(np.argmax(np.abs(pos)))
    neg_idx = int(np.argmax(np.abs(neg)))
    if abs(pos[pos_idx]) >= abs(neg[neg_idx]):
        best_lag = pos_idx
        peak = float(abs(pos[pos_idx]))
    else:
        best_lag = neg_idx - max_lag
        peak = float(abs(neg[neg_idx]))
    corr = float(peak / (rn * sn + 1e-18))

    aligned = np.zeros(sig.size, dtype=np.float64)
    if best_lag >= 0:
        if best_lag < sig.size:
            take = min(ref.size, sig.size - best_lag)
            aligned[best_lag : best_lag + take] = ref[:take]
    else:
        src_start = -best_lag
        if src_start < ref.size:
            take = min(ref.size - src_start, sig.size)
            aligned[:take] = ref[src_start : src_start + take]
    return best_lag, corr, aligned


def detect_sentence_spans(
    ref: np.ndarray, speech_start: int, speech_end: int, sr: int
) -> list[tuple[int, int]]:
    """Auto-detect non-silent utterance spans (>= 0.5 s) separated by >= 0.2 s silence."""
    frame = int(0.02 * sr)
    min_active_frames = int(0.5 / 0.02)
    min_sil_frames = int(0.2 / 0.02)
    seg = ref[speech_start:speech_end]
    n_frames = seg.size // frame
    active = np.array(
        [math.sqrt(float(np.mean(seg[i * frame : (i + 1) * frame] ** 2))) > 0.01 for i in range(n_frames)],
        dtype=bool,
    )
    spans: list[tuple[int, int]] = []
    start: int | None = None
    sil_run = 0
    for i, is_act in enumerate(active):
        if is_act:
            if start is None:
                start = i
            sil_run = 0
        else:
            if start is not None:
                sil_run += 1
                if sil_run >= min_sil_frames:
                    end = i - sil_run + 1
                    if end - start >= min_active_frames:
                        spans.append((speech_start + start * frame, speech_start + end * frame))
                    start = None
                    sil_run = 0
    if start is not None:
        end = n_frames - sil_run
        if end - start >= min_active_frames:
            spans.append((speech_start + start * frame, speech_start + end * frame))
    return spans


def slice_with_pad(sig: np.ndarray, start: int, length: int) -> np.ndarray:
    out = np.zeros(length, dtype=np.float32)
    src_lo = max(0, start)
    src_hi = min(sig.size, start + length)
    if src_hi > src_lo:
        dst_lo = src_lo - start
        out[dst_lo : dst_lo + (src_hi - src_lo)] = sig[src_lo:src_hi]
    return out


def active_dropout_stats(
    ref: np.ndarray, deg: np.ndarray, sr: int
) -> tuple[int, int, float | None, float]:
    """Measure active-speech dropout on continuous time with 20 ms window and 10 ms hop.

    Never bridges gaps across reference silence. Returns
    (dropout_frames_10ms, active_ref_frames_10ms, dropout_pct, max_gap_ms).
    """
    frame = int(0.02 * sr)
    hop = int(0.01 * sr)
    min_len = min(ref.size, deg.size)
    if min_len < frame:
        return 0, 0, None, 0.0
    drop_frames = 0
    active_frames = 0
    cur_gap = 0
    max_gap = 0
    for start in range(0, min_len - frame + 1, hop):
        r = ref[start : start + frame]
        d = deg[start : start + frame]
        r_rms = float(np.sqrt(np.mean(r * r)))
        if r_rms > 0.015:
            active_frames += 1
            d_rms = float(np.sqrt(np.mean(d * d)))
            if d_rms < 0.002:
                drop_frames += 1
                cur_gap += 1
                if cur_gap > max_gap:
                    max_gap = cur_gap
            else:
                cur_gap = 0
        else:
            cur_gap = 0
    dropout_pct = round(100.0 * drop_frames / active_frames, 2) if active_frames > 0 else None
    max_gap_ms = round(max_gap * 10.0 + (10.0 if max_gap > 0 else 0.0), 1)
    return drop_frames, active_frames, dropout_pct, max_gap_ms


def _sliding_mad(arr: np.ndarray, half_win: int = 240) -> tuple[np.ndarray, np.ndarray]:
    """Interpolated local median and MAD over 10 ms blocks (step 2.5 ms)."""
    n = arr.size
    if n == 0:
        return np.zeros(0, dtype=np.float64), np.zeros(0, dtype=np.float64)
    step = 120
    win = max(step, half_win * 2)
    centers, meds, mads = [], [], []
    for c in range(0, n, step):
        seg = arr[max(0, c - win // 2) : min(n, c + win // 2)]
        m = float(np.median(seg))
        centers.append(c)
        meds.append(m)
        mads.append(float(np.median(np.abs(seg - m))))
    xs = np.arange(n, dtype=np.float64)
    cx = np.array(centers, dtype=np.float64)
    return (
        np.interp(xs, cx, np.array(meds, dtype=np.float64)),
        np.interp(xs, cx, np.array(mads, dtype=np.float64)),
    )


def _detect_spikes(diff: np.ndarray, abs_thresh: float, k: float) -> list[int]:
    if diff.size < 10:
        return []
    med, mad = _sliding_mad(diff)
    cand = np.flatnonzero(diff > np.maximum(abs_thresh, med + k * mad))
    if cand.size == 0:
        return []
    out: list[int] = []
    group = [int(cand[0])]
    for raw in cand[1:]:
        idx = int(raw)
        if idx - group[-1] <= 8:
            group.append(idx)
        else:
            out.append(max(group, key=lambda g: float(diff[g])))
            group = [idx]
    out.append(max(group, key=lambda g: float(diff[g])))
    return out


def _ar_residual(seg: np.ndarray, order: int) -> np.ndarray | None:
    """Compute AR(order) linear prediction residual for seg using Toeplitz normal equations."""
    n = seg.size
    if n <= order + 8:
        return None
    x = seg - np.mean(seg)
    energy = float(np.dot(x, x))
    if energy < 1e-12:
        return None
    acf = np.empty(order + 1, dtype=np.float64)
    acf[0] = energy / n
    for lag in range(1, order + 1):
        acf[lag] = float(np.dot(x[:-lag], x[lag:])) / n
    # Small ridge keeps solve_toeplitz well-conditioned on pure tones.
    r = acf[:-1].copy()
    r[0] *= 1.001
    try:
        a = solve_toeplitz((r, r), acf[1:])
    except Exception:
        return None
    coeffs = np.empty(order + 1, dtype=np.float64)
    coeffs[0] = 1.0
    coeffs[1:] = -a
    # Valid prediction starts at index `order`.
    return np.convolve(x, coeffs, mode="valid")


def _in_spans(idx: int, spans: list[tuple[int, int]] | None) -> bool:
    if not spans:
        return False
    for a, b in spans:
        if a <= idx < b:
            return True
    return False


def _dedup_positions(positions: list[int], min_gap: int = 16) -> list[int]:
    if not positions:
        return []
    ordered = sorted(positions)
    out = [ordered[0]]
    for pos in ordered[1:]:
        if pos - out[-1] > min_gap:
            out.append(pos)
    return out


def detect_clicks_lpc(
    sig: np.ndarray,
    sr: int = SR,
    ref_aligned: np.ndarray | None = None,
    order: int = 6,
    frame_offset: int = 0,
    exclude_spans: list[tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """Amplitude-invariant AR(6) residual + d2 impulse click detector.

    Returns counts and exact positions for lpc_clicks, d2_clicks, and boundary_clicks_960.
    """
    n = sig.size
    if n < 32:
        return {
            "lpc_clicks": 0,
            "d2_clicks": 0,
            "boundary_clicks_960": 0,
            "lpc_positions": [],
            "d2_positions": [],
        }
    x = sig.astype(np.float64)
    ref = ref_aligned[:n].astype(np.float64) if ref_aligned is not None and ref_aligned.size >= n else None

    frame_20 = max(64, int(0.02 * sr))
    hop = frame_20 // 2
    ref_win = max(1, int(0.015 * sr))
    lpc_raw: list[int] = []

    for start in range(0, n - frame_20 + 1, hop):
        seg = x[start : start + frame_20]
        seg_rms = float(np.sqrt(np.mean(seg * seg)))
        if np.max(np.abs(seg)) < 0.002:
            continue
        res = _ar_residual(seg, order)
        if res is None:
            continue
        abs_res = np.abs(res)
        med = float(np.median(abs_res))
        mad = float(np.median(np.abs(abs_res - med))) * 1.4826
        thr = max(0.002, 0.25 * seg_rms, med + 12.0 * mad)
        hits = np.flatnonzero(abs_res > thr)
        if hits.size == 0:
            continue
        peak_local = int(hits[int(np.argmax(abs_res[hits]))])
        pos = start + order + peak_local
        if _in_spans(pos, exclude_spans):
            continue
        if ref is not None:
            d_peak = float(abs_res[peak_local])
            d_peak_norm = d_peak / seg_rms
            suppressed = False
            # Compare using shift/polarity-invariant RMS gain ratio so small
            # alignment shifts or inversions do not collapse the gain estimate.
            for delta in (0, -ref_win // 2, ref_win // 2, -ref_win, ref_win):
                r_lo = start + delta
                r_hi = r_lo + frame_20
                if r_lo < 0 or r_hi > n:
                    continue
                r_seg = ref[r_lo:r_hi]
                if np.max(np.abs(r_seg)) < 0.002:
                    continue
                r_rms = float(np.sqrt(np.mean(r_seg * r_seg)))
                if r_rms <= 1e-12:
                    continue
                gain = float(np.clip(seg_rms / max(r_rms, 1e-12), 0.25, 4.0))
                r_res = _ar_residual(r_seg, order)
                if r_res is None:
                    continue
                r_peak = float(np.max(np.abs(r_res)))
                r_peak_norm = r_peak / r_rms
                w_lo = max(0, peak_local - 2)
                w_hi = min(r_res.size, peak_local + 3)
                aligned_peak = float(np.max(np.abs(r_res[w_lo:w_hi]))) * gain if w_hi > w_lo else 0.0
                if r_peak_norm >= 0.5 * d_peak_norm and max(r_peak * gain, aligned_peak) >= 0.5 * d_peak:
                    suppressed = True
                    break
            if suppressed:
                continue
        lpc_raw.append(pos)

    lpc_pos = _dedup_positions(lpc_raw, min_gap=16)

    d2 = np.abs(np.diff(x, n=2))
    d2_raw = [idx + 1 for idx in _detect_spikes(d2, abs_thresh=0.15, k=10.0)]
    d2_pos: list[int] = []
    for pos in d2_raw:
        if _in_spans(pos, exclude_spans):
            continue
        if ref is not None:
            window = slice(max(0, pos - ref_win), min(n, pos + ref_win + 2))
            source = ref[window]
            observed = x[window]
            src_rms = float(np.sqrt(np.mean(source * source)))
            obs_rms = float(np.sqrt(np.mean(observed * observed)))
            gain = float(np.clip(obs_rms / max(src_rms, 1e-12), 0.25, 4.0))
            d2_r = np.abs(np.diff(source, n=2))
            rel = pos - window.start - 1
            w_lo = max(0, rel - 2)
            w_hi = min(d2_r.size, rel + 3)
            aligned_peak = gain * float(np.max(d2_r[w_lo:w_hi])) if w_hi > w_lo else 0.0
            if max(float(np.max(d2_r)) * gain, aligned_peak) >= 0.6 * float(d2[pos - 1]):
                continue
        d2_pos.append(pos)

    all_pos = set(lpc_pos) | set(d2_pos)
    boundary = sum(
        1
        for idx in all_pos
        if ((idx + frame_offset) % frame_20) <= 2
        or ((idx + frame_offset) % frame_20) >= frame_20 - 2
    )
    return {
        "lpc_clicks": len(lpc_pos),
        "d2_clicks": len(d2_pos),
        "boundary_clicks_960": boundary,
        "lpc_positions": lpc_pos,
        "d2_positions": d2_pos,
    }


def analyze_zero_runs(
    deg: np.ndarray,
    ref_aligned: np.ndarray | None = None,
    sr: int = SR,
    min_run: int = 20,
    active_dbfs: float = -25.0,
    exclude_spans: list[tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """Count exact-zero runs >= min_run samples inside active speech."""
    n = deg.size if ref_aligned is None else min(deg.size, ref_aligned.size)
    if n < 32:
        return {"zero_run_count": 0, "zero_run_total_ms": 0.0, "max_zero_run_ms": 0.0}
    d = deg[:n].astype(np.float64)
    frame_20 = max(1, int(0.02 * sr))
    hop = max(1, frame_20 // 2)

    if ref_aligned is not None:
        r = ref_aligned[:n].astype(np.float64)
        ref_thr = 10.0 ** (active_dbfs / 20.0)
        active_mask = np.zeros(n, dtype=bool)
        for start in range(0, n - frame_20 + 1, hop):
            if math.sqrt(float(np.mean(r[start : start + frame_20] ** 2))) > ref_thr:
                active_mask[start : start + frame_20] = True
        # Never flag sustained silence already present in the reference (>= 4 samples),
        # while keeping single-sample waveform zero-crossings inside active speech.
        ref_zero = np.abs(r) <= 1e-4
        rz_pad = np.concatenate(([False], ref_zero, [False]))
        rz_chg = np.diff(rz_pad.astype(np.int8))
        for a, b in zip(np.flatnonzero(rz_chg == 1), np.flatnonzero(rz_chg == -1)):
            if b - a >= 4:
                active_mask[a:b] = False
    else:
        fr = frame_rms_db(d, frame=frame_20)
        active_idx = np.where(fr > -45.0)[0]
        if active_idx.size == 0:
            return {"zero_run_count": 0, "zero_run_total_ms": 0.0, "max_zero_run_ms": 0.0}
        active_mask = np.zeros(n, dtype=bool)
        active_mask[int(active_idx[0] * frame_20) : int((active_idx[-1] + 1) * frame_20)] = True

    if exclude_spans:
        for a, b in exclude_spans:
            active_mask[max(0, a) : min(n, b)] = False

    is_zero = (np.abs(d) <= 1.0 / 32768.0) & active_mask
    padded = np.concatenate(([False], is_zero, [False]))
    changes = np.diff(padded.astype(np.int8))
    lens = np.flatnonzero(changes == -1) - np.flatnonzero(changes == 1)
    long_runs = lens[lens >= min_run]
    return {
        "zero_run_count": int(long_runs.size),
        "zero_run_total_ms": round(float(np.sum(long_runs)) * 1000.0 / sr, 1) if long_runs.size else 0.0,
        "max_zero_run_ms": round(float(np.max(long_runs)) * 1000.0 / sr, 1) if long_runs.size else 0.0,
    }


def analyze_span_artifacts(
    ref_spans: list[np.ndarray],
    deg_spans: list[np.ndarray],
    deg_starts: list[int],
    sr: int = SR,
    ref_noise: np.ndarray | None = None,
    deg_noise: np.ndarray | None = None,
) -> dict[str, Any]:
    """Evaluate artifact metrics independently per aligned span (no splice artifacts)."""
    max_abs_diff = 0.0
    max_abs_diff_rel = 0.0
    lpc_clicks = 0
    d2_clicks = 0
    boundary_clicks = 0
    clipped_samples = 0
    zero_run_count = 0
    zero_run_total_ms = 0.0
    max_zero_run_ms = 0.0
    dc_sum = 0.0
    dc_count = 0
    tilt_vals: list[float] = []

    n_fft = 1024
    hop = 512
    win = np.hanning(n_fft)
    freqs = np.fft.rfftfreq(n_fft, d=1.0 / sr)
    hf_mask = (freqs >= 4000.0) & (freqs <= min(16000.0, sr / 2.0))

    for r_raw, d_raw, d_start in zip(ref_spans, deg_spans, deg_starts):
        n = min(r_raw.size, d_raw.size)
        if n < 32:
            continue
        r = r_raw[:n].astype(np.float64)
        d = d_raw[:n].astype(np.float64)

        d1_max = float(np.max(np.abs(np.diff(d))))
        if d1_max > max_abs_diff:
            max_abs_diff = d1_max
        r_rms = float(np.sqrt(np.mean(r * r)))
        if r_rms > 1e-4:
            max_abs_diff_rel = max(max_abs_diff_rel, d1_max / r_rms)

        clk = detect_clicks_lpc(d, sr=sr, ref_aligned=r, frame_offset=d_start)
        lpc_clicks += clk["lpc_clicks"]
        d2_clicks += clk["d2_clicks"]
        boundary_clicks += clk["boundary_clicks_960"]

        clipped_samples += int(np.sum(np.abs(d) >= 0.99))
        dc_sum += float(np.sum(d))
        dc_count += n

        zr = analyze_zero_runs(d, ref_aligned=r, sr=sr)
        zero_run_count += zr["zero_run_count"]
        zero_run_total_ms += zr["zero_run_total_ms"]
        max_zero_run_ms = max(max_zero_run_ms, zr["max_zero_run_ms"])

        if np.any(hf_mask):
            for start in range(0, n - n_fft + 1, hop):
                r_seg = r[start : start + n_fft]
                if math.sqrt(float(np.mean(r_seg * r_seg))) < 1e-2:
                    continue
                d_seg = d[start : start + n_fft]
                if math.sqrt(float(np.mean(d_seg * d_seg))) < 1e-3:
                    continue
                rp = np.abs(np.fft.rfft(r_seg * win)) ** 2 + 1e-18
                dp = np.abs(np.fft.rfft(d_seg * win)) ** 2 + 1e-18
                r_rel = 10.0 * math.log10(float(np.sum(rp[hf_mask])) / float(np.sum(rp)))
                d_rel = 10.0 * math.log10(float(np.sum(dp[hf_mask])) / float(np.sum(dp)))
                tilt_vals.append(d_rel - r_rel)

    noise_floor_dbfs = None
    if ref_noise is not None and deg_noise is not None:
        nr = min(ref_noise.size, deg_noise.size)
        frame_20 = max(1, int(0.02 * sr))
        n_f20 = nr // frame_20
        if n_f20 > 0:
            sil_thr = 10.0 ** (-55.0 / 20.0)
            r20 = np.sqrt(np.mean(ref_noise[: n_f20 * frame_20].astype(np.float64).reshape(n_f20, frame_20) ** 2, axis=1))
            d20 = np.sqrt(np.mean(deg_noise[: n_f20 * frame_20].astype(np.float64).reshape(n_f20, frame_20) ** 2, axis=1))
            sil_vals = d20[r20 < sil_thr]
            if sil_vals.size > 0:
                p5 = float(np.percentile(sil_vals, 5))
                noise_floor_dbfs = round(20.0 * math.log10(max(p5, 1e-12)), 1)

    return {
        "max_abs_diff": round(max_abs_diff, 4),
        "max_abs_diff_rel": round(max_abs_diff_rel, 3),
        "lpc_clicks": lpc_clicks,
        "d2_clicks": d2_clicks,
        "boundary_clicks_960": boundary_clicks,
        "clipped_samples": clipped_samples,
        "dc_offset": round(dc_sum / dc_count, 6) if dc_count else 0.0,
        "zero_run_count": zero_run_count,
        "zero_run_total_ms": round(zero_run_total_ms, 1),
        "max_zero_run_ms": round(max_zero_run_ms, 1),
        "noise_floor_dbfs": noise_floor_dbfs,
        "hf_tilt_db": round(float(np.median(tilt_vals)), 2) if tilt_vals else None,
    }


def spectral_whine(x: np.ndarray, sr: int = SR) -> dict[str, float]:
    seg = x[x.size // 4 :] if x.size > 4 * sr else x
    if seg.size < 4096 or float(np.mean(seg * seg)) < 1e-10:
        return {"spectral_peak_ratio_db": 0.0, "dominant_hz": 0.0, "spectral_flatness": 0.0}
    freqs, psd = signal.welch(seg, fs=sr, nperseg=4096)
    mask = (freqs >= 200.0) & (freqs <= 8000.0)
    f = freqs[mask]
    p = psd[mask] + 1e-20
    peak_idx = int(np.argmax(p))
    peak_ratio_db = 10.0 * math.log10(float(p[peak_idx] / np.median(p)))
    flatness = float(np.exp(np.mean(np.log(p))) / np.mean(p))
    return {
        "spectral_peak_ratio_db": round(peak_ratio_db, 2),
        "dominant_hz": round(float(f[peak_idx]), 1),
        "spectral_flatness": round(flatness, 4),
    }


def compute_aec_metrics(
    x_off: np.ndarray,
    x_on: np.ndarray,
    sr: int = SR,
    conv_start_s: float = 2.0,
    late_start_s: float = 12.0,
    end_s: float = 16.0,
    late_end_s: float = 18.0,
) -> dict[str, Any]:
    """Compute ITU-T G.168-style active-gated ERLE and convergence metrics."""
    n = min(x_off.size, x_on.size)
    off = x_off[:n].astype(np.float64)
    on = x_on[:n].astype(np.float64)

    off_fr = frame_rms_db(off, frame=FRAME_20MS)
    on_fr = frame_rms_db(on, frame=FRAME_20MS)
    fps = sr // FRAME_20MS  # 50 frames/s

    c0 = min(off_fr.size, int(conv_start_s * fps))
    c1 = min(off_fr.size, int(end_s * fps))
    active_erle = []
    active_res = []
    for i in range(c0, c1):
        if off_fr[i] > -35.0:
            active_erle.append(float(off_fr[i] - on_fr[i]))
            active_res.append(float(on_fr[i]))

    # Convergence: first active frame starting 5 consecutive active frames with ERLE >= 25 dB.
    # Reset on sustained silence gaps (>= 10 inactive frames = 200 ms) so separate utterances
    # do not bridge a convergence run.
    convergence_ms: float | None = None
    run = 0
    run_start = 0
    inactive_run = 0
    for i in range(0, min(off_fr.size, c1)):
        if off_fr[i] <= -35.0:
            inactive_run += 1
            if inactive_run >= 10:
                run = 0
            continue
        inactive_run = 0
        erle_i = float(off_fr[i] - on_fr[i])
        if erle_i >= 25.0:
            if run == 0:
                run_start = i
            run += 1
            if run >= 5:
                convergence_ms = round(run_start * 20.0, 1)
                break
        else:
            run = 0

    return {
        "echo_return_atten_full_db": round(rms_db(off) - rms_db(on), 2),
        "echo_return_atten_2_to_16s_db": round(
            rms_db(off[int(conv_start_s * sr) : int(end_s * sr)])
            - rms_db(on[int(conv_start_s * sr) : int(end_s * sr)]),
            2,
        ),
        "echo_return_atten_12_to_18s_db": round(
            rms_db(off[int(late_start_s * sr) : int(late_end_s * sr)])
            - rms_db(on[int(late_start_s * sr) : int(late_end_s * sr)]),
            2,
        ),
        "erle_active_median_db": round(float(np.median(active_erle)), 2) if active_erle else None,
        "erle_active_p10_db": round(float(np.percentile(active_erle, 10)), 2) if active_erle else None,
        "residual_p95_dbfs": round(float(np.percentile(active_res, 95)), 2) if active_res else None,
        "residual_peak_dbfs": round(float(np.max(active_res)), 2) if active_res else None,
        "convergence_ms": convergence_ms,
    }


def envelope_xcorr_10ms(
    ref: np.ndarray, sig: np.ndarray, max_lag_frames: int = 30, sr: int = SR
) -> tuple[int, float]:
    hop = sr // 100
    n = min(ref.size, sig.size) // hop
    if n <= max_lag_frames + 2:
        return 0, 0.0
    re = np.sqrt(np.mean(ref[: n * hop].reshape(n, hop) ** 2, axis=1))
    se = np.sqrt(np.mean(sig[: n * hop].reshape(n, hop) ** 2, axis=1))
    re = re - np.mean(re)
    se = se - np.mean(se)
    rn = float(np.linalg.norm(re))
    sn = float(np.linalg.norm(se))
    if rn < 1e-8 or sn < 1e-8:
        return 0, 0.0
    best_lag = 0
    best_c = -1.0
    for lag in range(-max_lag_frames, max_lag_frames + 1):
        if lag >= 0:
            a = re[: n - lag]
            b = se[lag:n]
        else:
            a = re[-lag:n]
            b = se[: n + lag]
        denom = float(np.linalg.norm(a) * np.linalg.norm(b)) + 1e-18
        c = float(np.dot(a, b) / denom)
        if c > best_c:
            best_c = c
            best_lag = lag
    return best_lag * 10, round(best_c, 4)


def compute_double_talk_metrics(
    x_dt: np.ndarray,
    x_cl: np.ndarray,
    far_ref: np.ndarray,
    near_start_s: float = 2.5,
    sr: int = SR,
    far_lag_samples: int | None = None,
) -> dict[str, Any]:
    """Three-mask double-talk analysis separating far&near, far-only, and near-only frames."""
    n = min(x_dt.size, x_cl.size)
    dt = x_dt[:n].astype(np.float64)
    cl = x_cl[:n].astype(np.float64)
    if far_lag_samples is None:
        far_lag, far_corr, far_aligned = align_signed_lag(far_ref, dt, max_lag_s=0.6, sr=sr)
        far_align_corr: float | None = round(far_corr, 4)
    else:
        far_lag = int(far_lag_samples)
        far_align_corr = None
        far_aligned = np.zeros(dt.size, dtype=np.float64)
        if far_lag >= 0:
            if far_lag < dt.size:
                take = min(far_ref.size, dt.size - far_lag)
                far_aligned[far_lag : far_lag + take] = far_ref[:take]
        else:
            src_start = -far_lag
            if src_start < far_ref.size:
                take = min(far_ref.size - src_start, dt.size)
                far_aligned[:take] = far_ref[src_start : src_start + take]

    st_end = max(int(0.8 * sr) + 1, int((near_start_s - 0.1) * sr))
    st_rms = rms_db(dt[int(0.8 * sr) : st_end])

    eval_lo = int((near_start_s + 0.5) * sr)
    eval_hi = min(n, int(16.0 * sr))
    dt_win = dt[eval_lo:eval_hi]
    cl_win = cl[eval_lo:eval_hi]
    far_win = far_aligned[eval_lo:eval_hi]

    # Signed alignment of clean near-end reference to double-talk capture.
    cl_lag, cl_corr, cl_aligned = align_signed_lag(cl_win, dt_win, max_lag_s=0.25, sr=sr)

    frame_20 = max(1, int(0.02 * sr))
    dt_fr = frame_rms_db(dt_win, frame=frame_20)
    cl_fr = frame_rms_db(cl_aligned, frame=frame_20)
    far_fr = frame_rms_db(far_win, frame=frame_20)
    m = min(dt_fr.size, cl_fr.size, far_fr.size)
    dt_fr, cl_fr, far_fr = dt_fr[:m], cl_fr[:m], far_fr[:m]

    far_mask = far_fr > -35.0
    near_mask = cl_fr > -35.0
    dt_mask = far_mask & near_mask
    # Dilate near_mask by one 20 ms frame on each side so normal cross-run jitter/phase
    # offsets (~10 ms) do not classify trailing/leading near-end edges as far-end residual.
    near_guard = near_mask.copy()
    if near_guard.size > 1:
        near_guard[1:] |= near_mask[:-1]
        near_guard[:-1] |= near_mask[1:]
    far_only_mask = far_mask & ~near_guard
    near_only_mask = ~far_mask & near_mask

    def mask_rms_db(arr_db: np.ndarray, mask: np.ndarray) -> float | None:
        if not np.any(mask):
            return None
        lin = 10.0 ** (arr_db[mask] / 10.0)
        return round(float(10.0 * np.log10(max(float(np.mean(lin)), 1e-18))), 2)

    dt_rms_all = rms_db(dt_win)
    cl_rms_all = rms_db(cl_win)
    dt_masked_rms = mask_rms_db(dt_fr, dt_mask)
    cl_masked_rms = mask_rms_db(cl_fr, dt_mask)
    dt_level_diff = (
        round(dt_masked_rms - cl_masked_rms, 2)
        if dt_masked_rms is not None and cl_masked_rms is not None
        else round(dt_rms_all - cl_rms_all, 2)
    )
    far_only_res = mask_rms_db(dt_fr, far_only_mask)
    near_only_dt = mask_rms_db(dt_fr, near_only_mask)
    near_only_cl = mask_rms_db(cl_fr, near_only_mask)
    near_only_diff = (
        round(near_only_dt - near_only_cl, 2)
        if near_only_dt is not None and near_only_cl is not None
        else None
    )
    env_lag_ms, env_corr = envelope_xcorr_10ms(cl_aligned, dt_win, max_lag_frames=25, sr=sr)

    return {
        "single_talk_0_8_2_4s_rms_dbfs": round(st_rms, 2),
        "double_talk_3_16s_rms_dbfs": round(dt_rms_all, 2),
        "clean_ref_3_16s_rms_dbfs": round(cl_rms_all, 2),
        "near_end_level_diff_db": round(dt_rms_all - cl_rms_all, 2),
        "dt_near_level_diff_db": dt_level_diff,
        "dt_envelope_xcorr_10ms": env_corr,
        "dt_envelope_lag_ms": env_lag_ms,
        "far_only_residual_rms_dbfs": far_only_res,
        "near_only_level_diff_db": near_only_diff,
        "clean_align_lag_ms": round(cl_lag * 1000.0 / sr, 2),
        "clean_align_corr": round(cl_corr, 4),
        "far_align_lag_ms": round(far_lag * 1000.0 / sr, 2),
        "far_align_corr": far_align_corr,
        "dt_frames": int(np.sum(dt_mask)),
        "far_only_frames": int(np.sum(far_only_mask)),
        "near_only_frames": int(np.sum(near_only_mask)),
    }
