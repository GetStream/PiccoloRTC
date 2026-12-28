#!/usr/bin/env python3
"""DSP analyzer and objective pass/fail gate runner for bench/audio-integrity."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np

_BENCH_ROOT = str(Path(__file__).resolve().parent.parent)
if _BENCH_ROOT not in sys.path:
    sys.path.insert(0, _BENCH_ROOT)

from audio_dsp import (
    FRAME_20MS as FRAME,
    SR,
    align_signed_lag,
    analyze_span_artifacts,
    analyze_zero_runs,
    best_ncc_lag,
    compute_aec_metrics,
    compute_double_talk_metrics,
    detect_clicks_lpc,
    detect_sentence_spans,
    frame_rms_db,
    read_wav_f64 as _read_wav_f64,
    rms_db,
    spectral_whine,
)

CLEAN_RUNS = (
    "transport_quic",
    "transport_quic_handover",
    "transport_tcp",
    "transport_wss",
    "peer_b_clean_ref",
)


def read_wav_f64(path: str | Path) -> np.ndarray:
    _, x = _read_wav_f64(path, expected_sr=SR)
    return x


def find_ref_gated_gap_ms(
    x: np.ndarray,
    ref_aligned: np.ndarray,
    t_start_s: float,
    t_end_s: float,
    ref_active_db: float = -35.0,
    drop_thresh_db: float = -50.0,
) -> float:
    a = max(0, int(t_start_s * SR))
    b = min(x.size, ref_aligned.size, int(t_end_s * SR))
    if b - a < FRAME:
        return 0.0
    r_fr = frame_rms_db(ref_aligned[a:b], frame=FRAME)
    x_fr = frame_rms_db(x[a:b], frame=FRAME)
    longest = 0
    cur = 0
    for r_db, x_db in zip(r_fr, x_fr):
        if r_db > ref_active_db and x_db < drop_thresh_db:
            cur += 1
            if cur > longest:
                longest = cur
        else:
            cur = 0
    return round(longest * 20.0, 1)


def max_diff_around(x: np.ndarray, center_s: float, half_window_s: float = 0.25) -> float:
    a = max(0, int((center_s - half_window_s) * SR))
    b = min(x.size, int((center_s + half_window_s) * SR))
    if b - a < 2:
        return 0.0
    return round(float(np.max(np.abs(np.diff(x[a:b])))), 4)


def _measure_handover(
    x: np.ndarray,
    clean_ref: np.ndarray,
    peer: dict[str, Any],
    fallback_ms: float,
) -> dict[str, Any]:
    nc_wall_ms = peer.get("netchange_actual_ms") or fallback_ms
    nc_wav_ms = peer.get("netchange_wav_ms")
    if nc_wav_ms is None:
        nc_wav_ms = nc_wall_ms
    nc_s = nc_wav_ms / 1000.0
    transitions = peer.get("transitions", [])
    gen2_at = next(
        (
            t["t_ms"]
            for t in transitions
            if t.get("event") == "attached" and (t.get("generation") or 0) >= 2
        ),
        None,
    )
    handover_ms = round(gen2_at - nc_wall_ms, 1) if gen2_at is not None else None
    _, global_corr, ref_aligned = align_signed_lag(clean_ref, x, max_lag_s=0.6, sr=SR)
    gap_ms = find_ref_gated_gap_ms(x, ref_aligned, nc_s - 0.1, nc_s + 0.5)

    pre_s = max(0.5, nc_s - 1.0)
    post_s = min((x.size / SR) - 1.0, nc_s + 0.3)
    win_len = int(0.6 * SR)
    pad_pre = int(0.15 * SR)
    pad_post = int(0.3 * SR)
    pre_ref = clean_ref[int(pre_s * SR) : int(pre_s * SR) + win_len]
    post_ref = clean_ref[int(post_s * SR) : int(post_s * SR) + win_len]
    pre_lo = max(0, int(pre_s * SR) - pad_pre)
    pre_hi = min(x.size, int(pre_s * SR) + win_len + pad_post)
    post_lo = max(0, int(post_s * SR) - pad_pre)
    post_hi = min(x.size, int(post_s * SR) + win_len + pad_post)
    pre_off, pre_corr = best_ncc_lag(pre_ref, x[pre_lo:pre_hi])
    post_off, post_corr = best_ncc_lag(post_ref, x[post_lo:post_hi])
    pre_lag = (pre_lo + pre_off) - int(pre_s * SR)
    post_lag = (post_lo + post_off) - int(post_s * SR)
    lag_confident = pre_corr >= 0.25 and post_corr >= 0.25
    lag_shift_ms = round(abs(post_lag - pre_lag) * 1000.0 / SR, 2) if lag_confident else None

    return {
        "netchange_trigger_s": round(nc_s, 3),
        "handover_ms": handover_ms,
        "reached_gen2": gen2_at is not None,
        "global_corr": round(global_corr, 4),
        "gap_ms": gap_ms,
        "pre_lag_ms": round(pre_lag * 1000.0 / SR, 2),
        "post_lag_ms": round(post_lag * 1000.0 / SR, 2),
        "pre_corr": round(pre_corr, 4),
        "post_corr": round(post_corr, 4),
        "lag_shift_ms": lag_shift_ms,
        "edge_max_diff": max_diff_around(x, nc_s + 0.05, 0.25),
    }


def analyze_one(
    x: np.ndarray,
    ref_aligned: np.ndarray | None = None,
    exclude_spans: list[tuple[int, int]] | None = None,
) -> dict[str, Any]:
    mid = x.size // 2
    q = max(1, x.size // 4)
    dx = np.abs(np.diff(x)) if x.size >= 2 else np.zeros(1)
    max_abs_diff = float(np.max(dx))
    ref_rms = float(np.sqrt(np.mean(ref_aligned * ref_aligned))) if ref_aligned is not None and ref_aligned.size else 0.0
    max_abs_diff_rel = round(max_abs_diff / ref_rms, 3) if ref_rms > 1e-4 else None
    res: dict[str, Any] = {
        "duration_s": round(x.size / SR, 3),
        "rms_dbfs": round(rms_db(x), 2),
        "late_12_18s_rms_dbfs": round(rms_db(x[12 * SR : 18 * SR]), 2) if x.size >= 13 * SR else round(rms_db(x), 2),
        "peak": round(float(np.max(np.abs(x))) if x.size else 0.0, 4),
        "growth_db": round(rms_db(x[mid:]) - rms_db(x[:mid]), 2),
        "quarter_dbfs": [round(rms_db(x[i * q : (i + 1) * q]), 2) for i in range(4)],
        "max_abs_diff": round(max_abs_diff, 4),
        "max_abs_diff_rel": max_abs_diff_rel,
        "clipped_samples": int(np.sum(np.abs(x) >= 0.99)),
        "dc_offset": round(float(np.mean(x)) if x.size else 0.0, 6),
    }
    clicks = detect_clicks_lpc(x, sr=SR, ref_aligned=ref_aligned, exclude_spans=exclude_spans)
    res["lpc_clicks"] = clicks["lpc_clicks"]
    res["d2_clicks"] = clicks["d2_clicks"]
    res["boundary_clicks_960"] = clicks["boundary_clicks_960"]
    res.update(analyze_zero_runs(x, ref_aligned=ref_aligned, sr=SR, exclude_spans=exclude_spans))
    res.update(spectral_whine(x, sr=SR))
    return res


def analyze_suite(
    wav_dir: str | Path,
    summary_path: str | Path,
    speech_wav: str | Path,
) -> dict[str, Any]:
    wav_dir = Path(wav_dir)
    summary = json.loads(Path(summary_path).read_text(encoding="utf-8"))
    by_name = {s["scenario"]: s for s in summary["scenarios"]}
    clean_ref = read_wav_f64(speech_wav)
    barge_off = int(summary.get("barge_offset", clean_ref.size // 3)) % max(1, clean_ref.size)

    ref_max_diff = float(np.max(np.abs(np.diff(clean_ref)))) if clean_ref.size >= 2 else 0.0
    ref_rms = float(np.sqrt(np.mean(clean_ref * clean_ref))) if clean_ref.size else 0.0
    ref_max_diff_rel = ref_max_diff / ref_rms if ref_rms > 1e-4 else 0.0

    files: dict[str, Any] = {}
    comparisons: dict[str, Any] = {}
    transports: dict[str, Any] = {}
    quic_ref_aligned: np.ndarray | None = None

    for sc in summary["scenarios"]:
        name = sc["scenario"]
        wav_path = wav_dir / f"{name}.wav"
        if not wav_path.exists():
            continue
        x = read_wav_f64(wav_path)
        ref_src: np.ndarray | None = None
        ref_aligned = None
        global_lag = 0
        exclude_spans: list[tuple[int, int]] | None = None
        if name in ("transport_tcp", "transport_wss", "transport_quic_handover", "transport_quic"):
            ref_src = clean_ref
            global_lag, corr, ref_aligned = align_signed_lag(clean_ref, x, max_lag_s=0.6, sr=SR)
            comparisons[f"{name}_vs_clean"] = {
                "align_lag_ms": round(global_lag * 1000.0 / SR, 2),
                "xcorr_to_clean": round(corr, 4),
            }
            if name == "transport_quic":
                quic_ref_aligned = ref_aligned
                pb = sc["peer_b"]
                m0_s = (pb.get("mute_started_ms") or 4000.0) / 1000.0
                m1_s = (pb.get("mute_ended_ms") or 5500.0) / 1000.0
                exclude_spans = [(max(0, int((m0_s - 0.1) * SR)), min(x.size, int((m1_s + 0.3) * SR)))]
        elif name == "peer_b_clean_ref":
            barge_ref = np.concatenate([clean_ref[barge_off:], clean_ref[:barge_off]])
            ref_src = np.concatenate([np.zeros(int(2.5 * SR)), barge_ref])
            global_lag, _, ref_aligned = align_signed_lag(ref_src, x, max_lag_s=0.6, sr=SR)
        metrics = analyze_one(x, ref_aligned=ref_aligned, exclude_spans=exclude_spans)
        if ref_src is not None:
            # Align each utterance independently so a legitimate DTX re-anchor between
            # sentences does not misalign speech onsets and create false clicks/zero runs.
            spans = detect_sentence_spans(ref_src, 0, ref_src.size, SR)
            if not spans:
                spans = [(0, min(ref_src.size, x.size))]
            if exclude_spans:
                # Subtract excluded recording intervals (e.g. mute window) in reference
                # coordinates so speech outside the mute window is still evaluated.
                trimmed: list[tuple[int, int]] = []
                for s_start, s_end in spans:
                    pieces = [(s_start, s_end)]
                    for a, b in exclude_spans:
                        ra, rb = a - global_lag, b - global_lag
                        next_pieces: list[tuple[int, int]] = []
                        for p0, p1 in pieces:
                            if rb <= p0 or ra >= p1:
                                next_pieces.append((p0, p1))
                            else:
                                if p0 < ra:
                                    next_pieces.append((p0, ra))
                                if rb < p1:
                                    next_pieces.append((rb, p1))
                        pieces = next_pieces
                    trimmed.extend(pieces)
                spans = trimmed
            # Split long spans into 0.75 s sub-windows (merging short trailing remainders)
            # so adaptive jitter/TSM adjustments mid-utterance stay aligned to the reference.
            win_samples = int(0.75 * SR)
            min_tail = int(0.35 * SR)
            min_gap = int(0.005 * SR)
            span_pad = int(0.15 * SR)
            cur_lag = global_lag
            ref_parts: list[np.ndarray] = []
            deg_parts: list[np.ndarray] = []
            deg_starts: list[int] = []
            for outer_start, outer_end in spans:
                sub_spans: list[tuple[int, int]] = []
                pos = outer_start
                while outer_end - pos > win_samples:
                    nxt = pos + win_samples
                    if outer_end - nxt < min_tail:
                        break
                    sub_spans.append((pos, nxt))
                    pos = nxt
                sub_spans.append((pos, outer_end))
                prev_deg_end: int | None = None
                prev_lag = cur_lag
                for s_start, s_end in sub_spans:
                    est = s_start + cur_lag
                    if est < 0:
                        s_start += -est
                        est = 0
                    if s_end - s_start < int(0.25 * SR):
                        continue
                    r_seg = ref_src[s_start:s_end]
                    # Reserve span_pad of forward/backward slack near EOF so a forward lag
                    # step in the final sub-window can still correlate cleanly.
                    ncc_len = min(r_seg.size, max(0, x.size - est - span_pad))
                    w_lo = max(0, est - span_pad)
                    w_hi = min(x.size, est + ncc_len + span_pad)
                    if ncc_len >= int(0.25 * SR) and w_hi - w_lo >= ncc_len:
                        off, ncc = best_ncc_lag(r_seg[:ncc_len], x[w_lo:w_hi])
                        if ncc >= 0.25:
                            d_start = w_lo + off
                            cur_lag = d_start - s_start
                        else:
                            d_start = est
                    else:
                        d_start = est
                    if d_start < 0:
                        skip = -d_start
                        r_seg = r_seg[skip:]
                        d_start = 0
                    avail = min(r_seg.size, x.size - d_start)
                    if avail < int(0.25 * SR):
                        continue
                    # Bridge any uncovered forward gap >= 5 ms when cur_lag increases
                    # mid-sentence, without overlapping already-scored samples in prev_deg.
                    if prev_deg_end is not None and d_start - prev_deg_end >= min_gap:
                        g_lo = max(0, prev_deg_end)
                        g_hi = min(x.size, d_start)
                        r_lo = g_lo - prev_lag
                        if r_lo < 0:
                            g_lo += -r_lo
                            r_lo = 0
                        g_len = min(g_hi - g_lo, ref_src.size - r_lo)
                        if g_len >= min_gap:
                            ref_parts.append(ref_src[r_lo : r_lo + g_len])
                            deg_parts.append(x[g_lo : g_lo + g_len])
                            deg_starts.append(g_lo)
                    ref_parts.append(r_seg[:avail])
                    deg_parts.append(x[d_start : d_start + avail])
                    deg_starts.append(d_start)
                    prev_deg_end = d_start + avail
                    prev_lag = d_start - s_start
            if ref_parts:
                art = analyze_span_artifacts(ref_parts, deg_parts, deg_starts, sr=SR)
                for key in (
                    "max_abs_diff",
                    "max_abs_diff_rel",
                    "lpc_clicks",
                    "d2_clicks",
                    "boundary_clicks_960",
                    "clipped_samples",
                    "dc_offset",
                    "zero_run_count",
                    "zero_run_total_ms",
                    "max_zero_run_ms",
                ):
                    metrics[key] = art[key]
        files[name] = metrics
        pa = sc["peer_a"]
        pb = sc["peer_b"]
        transports[name] = {
            "target": sc["target_transport"],
            "peer_a": pa["final_transport"],
            "peer_b": pb["final_transport"],
            "a_errors": pa["errors"],
            "b_errors": pb["errors"],
            "a_short_reads": pa["render_short_reads"],
            "b_capture_drops": pb["capture_drops"],
            "a_stalls": pa.get("os_stall_resets", 0),
            "b_stalls": pb.get("os_stall_resets", 0),
            "a_participants": pa.get("final_snapshot_participants"),
            "b_participants": pb.get("final_snapshot_participants"),
            "a_join_ms": round(pa["join_ms"], 1),
            "b_join_ms": round(pb["join_ms"], 1),
        }

    # Echo attenuation pairs (ITU-T G.168 active-gated ERLE).
    for off_name, on_name, label in (
        ("feedback_aec_off_g70", "feedback_aec_on_g70", "g70_one_way"),
        ("feedback_aec_off_g88", "feedback_aec_on_g88", "g88_one_way"),
        ("howling_loop_aec_off", "howling_loop_aec_on", "howling_two_way"),
    ):
        if off_name in files and on_name in files:
            x_off = read_wav_f64(wav_dir / f"{off_name}.wav")
            x_on = read_wav_f64(wav_dir / f"{on_name}.wav")
            metrics = compute_aec_metrics(x_off, x_on, sr=SR)
            metrics["off_peak_ratio_db"] = files[off_name]["spectral_peak_ratio_db"]
            metrics["on_peak_ratio_db"] = files[on_name]["spectral_peak_ratio_db"]
            metrics["on_late_rms_dbfs"] = files[on_name]["late_12_18s_rms_dbfs"]
            comparisons[label] = metrics

    # Three-mask double-talk barge-in vs clean reference.
    if "double_talk_barge_in" in files and "peer_b_clean_ref" in files:
        x_dt = read_wav_f64(wav_dir / "double_talk_barge_in.wav")
        x_cl = read_wav_f64(wav_dir / "peer_b_clean_ref.wav")
        # Derive far-end lag from an unimpaired run (AEC off or clean handover) because
        # double_talk_barge_in suppresses far-end echo by ~45-90 dB.
        far_lag_samples: int | None = None
        for ref_name in ("feedback_aec_off_g70", "feedback_aec_off_g88", "transport_quic_handover"):
            ref_wav = wav_dir / f"{ref_name}.wav"
            if ref_name in files and ref_wav.exists():
                lag, corr, _ = align_signed_lag(clean_ref, read_wav_f64(ref_wav), max_lag_s=0.6, sr=SR)
                if corr >= 0.30:
                    far_lag_samples = lag
                    break
        comparisons["double_talk"] = compute_double_talk_metrics(
            x_dt,
            x_cl,
            clean_ref,
            near_start_s=2.5,
            sr=SR,
            far_lag_samples=far_lag_samples,
        )

    # Mute/unmute event check on transport_quic.
    if "transport_quic" in files and "transport_quic" in by_name:
        x_q = read_wav_f64(wav_dir / "transport_quic.wav")
        pb = by_name["transport_quic"]["peer_b"]
        m0_s = (pb.get("mute_started_ms") or 4000.0) / 1000.0
        m1_s = (pb.get("mute_ended_ms") or 5500.0) / 1000.0
        mute_a = max(0, int((m0_s + 0.08 - 0.25) * SR))
        mute_b = min(x_q.size, int((m0_s + 0.08 + 0.25) * SR))
        unmute_a = max(0, int((m1_s + 0.08 - 0.25) * SR))
        unmute_b = min(x_q.size, int((m1_s + 0.08 + 0.25) * SR))
        mute_ref = quic_ref_aligned[mute_a:mute_b] if quic_ref_aligned is not None else None
        unmute_ref = quic_ref_aligned[unmute_a:unmute_b] if quic_ref_aligned is not None else None
        comparisons["mute_event"] = {
            "mute_trigger_s": round(m0_s, 3),
            "unmute_trigger_s": round(m1_s, 3),
            "mute_mid_rms_dbfs": round(rms_db(x_q[int((m0_s + 0.4) * SR) : int((m1_s - 0.2) * SR)]), 2),
            "mute_edge_max_diff": max_diff_around(x_q, m0_s + 0.08, 0.25),
            "unmute_edge_max_diff": max_diff_around(x_q, m1_s + 0.08, 0.25),
            "mute_edge_d2_clicks": detect_clicks_lpc(x_q[mute_a:mute_b], sr=SR, ref_aligned=mute_ref)["d2_clicks"],
            "unmute_edge_d2_clicks": detect_clicks_lpc(x_q[unmute_a:unmute_b], sr=SR, ref_aligned=unmute_ref)["d2_clicks"],
        }

    # Sender and receiver mid-word handover checks on transport_quic_handover.
    if "transport_quic_handover" in files and "transport_quic_handover" in by_name:
        x_ho = read_wav_f64(wav_dir / "transport_quic_handover.wav")
        sc_ho = by_name["transport_quic_handover"]
        comparisons["handover_event"] = _measure_handover(x_ho, clean_ref, sc_ho["peer_b"], 7500.0)
        if sc_ho["peer_a"].get("netchange_actual_ms") is not None:
            comparisons["receiver_handover_event"] = _measure_handover(x_ho, clean_ref, sc_ho["peer_a"], 12500.0)

    return {
        "speech_source": summary.get("speech_source", "unknown"),
        "ref_max_abs_diff": round(ref_max_diff, 4),
        "ref_max_abs_diff_rel": round(ref_max_diff_rel, 3),
        "files": files,
        "comparisons": comparisons,
        "transports": transports,
    }


def evaluate_gates(report: dict[str, Any]) -> list[dict[str, Any]]:
    gates: list[dict[str, Any]] = []

    def gate(name: str, passed: bool, detail: str) -> None:
        gates.append({"name": name, "passed": bool(passed), "detail": detail})

    transports = report.get("transports", {})
    files = report.get("files", {})
    comps = report.get("comparisons", {})
    ref_rel = float(report.get("ref_max_abs_diff_rel", 0.0) or 0.0)
    max_rel_limit = max(2.0, ref_rel * 1.8)

    for name, tr in transports.items():
        ok_err = len(tr["a_errors"]) == 0 and len(tr["b_errors"]) == 0
        gate(f"{name}:no_errors", ok_err, f"a={len(tr['a_errors'])} b={len(tr['b_errors'])}")
        gate(f"{name}:no_capture_drops", tr["b_capture_drops"] == 0, f"drops={tr['b_capture_drops']}")
        gate(f"{name}:no_short_reads", tr["a_short_reads"] == 0, f"short_reads={tr['a_short_reads']}")
        target = tr["target"]
        ok_tr = tr["peer_a"] == target and tr["peer_b"] == target
        gate(f"{name}:transport", ok_tr, f"target={target} a={tr['peer_a']} b={tr['peer_b']}")
        if tr.get("a_participants") is not None and tr.get("b_participants") is not None:
            ok_part = tr["a_participants"] == 2 and tr["b_participants"] == 2
            gate(
                f"{name}:participants",
                ok_part,
                f"a={tr['a_participants']} b={tr['b_participants']}",
            )

    for name in CLEAN_RUNS:
        if name not in files:
            continue
        m = files[name]
        rel = m.get("max_abs_diff_rel")
        ok_rel = True if rel is None else rel <= max_rel_limit
        ok_clean = (
            m["clipped_samples"] == 0
            and m["lpc_clicks"] == 0
            and m["d2_clicks"] == 0
            and m["zero_run_count"] == 0
            and ok_rel
        )
        gate(
            f"{name}:clean_waveform",
            ok_clean,
            f"clip={m['clipped_samples']} lpc={m['lpc_clicks']} d2={m['d2_clicks']} "
            f"zero_runs={m['zero_run_count']} rel_diff={rel} (lim={max_rel_limit:.2f})",
        )

    if "mute_event" in comps:
        me = comps["mute_event"]
        ref_diff = float(report.get("ref_max_abs_diff", 0.0) or 0.0)
        edge_limit = max(0.10, ref_diff * 1.15)
        gate(
            "transport_quic:mute_silence",
            me["mute_mid_rms_dbfs"] <= -90.0,
            f"mid_rms={me['mute_mid_rms_dbfs']} dBFS",
        )
        gate(
            "transport_quic:mute_edges",
            me["mute_edge_max_diff"] <= edge_limit
            and me["unmute_edge_max_diff"] <= edge_limit
            and me.get("mute_edge_d2_clicks", 0) == 0
            and me.get("unmute_edge_d2_clicks", 0) == 0,
            f"mute={me['mute_edge_max_diff']} unmute={me['unmute_edge_max_diff']} "
            f"lim={edge_limit:.3f} d2={me.get('mute_edge_d2_clicks', 0)}/{me.get('unmute_edge_d2_clicks', 0)}",
        )

    for key, prefix in (
        ("handover_event", "transport_quic_handover"),
        ("receiver_handover_event", "transport_quic_rx_handover"),
    ):
        if key not in comps:
            continue
        he = comps[key]
        gate(
            f"{prefix}:gen2",
            bool(he["reached_gen2"]),
            f"handover_ms={he['handover_ms']}",
        )
        gate(
            f"{prefix}:gap",
            he["gap_ms"] <= 40.0,
            f"gap_ms={he['gap_ms']}",
        )
        lag_ok = he["lag_shift_ms"] is not None and he["lag_shift_ms"] <= 40.0
        gate(
            f"{prefix}:lag_shift",
            lag_ok,
            f"lag_shift_ms={he['lag_shift_ms']} (pre={he['pre_lag_ms']} c={he['pre_corr']}, post={he['post_lag_ms']} c={he['post_corr']})",
        )

    for label in ("g70_one_way", "g88_one_way"):
        if label not in comps:
            continue
        c = comps[label]
        erle_med = c.get("erle_active_median_db")
        res_p95 = c.get("residual_p95_dbfs")
        conv = c.get("convergence_ms")
        ok_att = (
            c["echo_return_atten_2_to_16s_db"] >= 30.0
            and c["echo_return_atten_12_to_18s_db"] >= 30.0
            and erle_med is not None
            and erle_med >= 30.0
        )
        gate(
            f"{label}:echo_atten",
            ok_att,
            f"2-16s={c['echo_return_atten_2_to_16s_db']} dB 12-18s={c['echo_return_atten_12_to_18s_db']} dB erle_med={erle_med} dB",
        )
        gate(
            f"{label}:residual_p95",
            res_p95 is not None and res_p95 <= -50.0,
            f"residual_p95={res_p95} dBFS",
        )
        gate(
            f"{label}:convergence",
            conv is not None and conv <= 2500.0,
            f"convergence_ms={conv}",
        )

    if "howling_two_way" in comps:
        c = comps["howling_two_way"]
        gate(
            "howling_two_way:off_howls",
            c["off_peak_ratio_db"] >= 40.0,
            f"off_peak_ratio={c['off_peak_ratio_db']} dB",
        )
        gate(
            "howling_two_way:on_eliminates_howl",
            c["echo_return_atten_12_to_18s_db"] >= 45.0 and c["on_late_rms_dbfs"] <= -55.0,
            f"atten_12_18={c['echo_return_atten_12_to_18s_db']} dB on_late_rms={c['on_late_rms_dbfs']} dBFS",
        )

    if "double_talk" in comps:
        dt = comps["double_talk"]
        gate(
            "double_talk:single_talk_suppression",
            dt["single_talk_0_8_2_4s_rms_dbfs"] <= -55.0,
            f"rms={dt['single_talk_0_8_2_4s_rms_dbfs']} dBFS",
        )
        gate(
            "double_talk:near_end_level",
            dt.get("dt_frames", 0) > 0
            and dt.get("clean_align_corr", 0.0) >= 0.30
            and -6.0 <= dt["dt_near_level_diff_db"] <= 2.0,
            f"dt_diff={dt['dt_near_level_diff_db']} dB (frames={dt.get('dt_frames')}, corr={dt.get('clean_align_corr')})",
        )
        gate(
            "double_talk:envelope_xcorr",
            dt["dt_envelope_xcorr_10ms"] >= 0.70,
            f"xcorr={dt['dt_envelope_xcorr_10ms']} lag={dt['dt_envelope_lag_ms']} ms",
        )
        far_res = dt.get("far_only_residual_rms_dbfs")
        far_frames = dt.get("far_only_frames", 0)
        gate(
            "double_talk:far_only_residual",
            far_frames > 0 and far_res is not None and far_res <= -48.0,
            f"far_only_rms={far_res} dBFS (frames={far_frames})",
        )

    return gates


def git_manifest(speech_wav: str | Path) -> dict[str, Any]:
    git = ["git", "-C", str(Path(__file__).resolve().parents[2])]
    try:
        sha = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
        dirty = bool(subprocess.check_output([*git, "status", "--porcelain"], text=True).strip())
    except (OSError, subprocess.CalledProcessError):
        sha, dirty = "unknown", None
    h = hashlib.sha256()
    with open(speech_wav, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return {
        "git_sha": sha,
        "git_dirty": dirty,
        "speech_wav_sha256": h.hexdigest(),
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }


def render_markdown(report: dict[str, Any]) -> str:
    manifest = report.get("manifest", {})
    gates = report.get("gates", [])
    passed = sum(1 for g in gates if g["passed"])
    lines = [
        "# PiccoloRTC Full-Duplex Audio Integrity Report",
        "",
        f"Gates passed: {passed}/{len(gates)}. Speech source: `{report.get('speech_source', 'unknown')}`.",
        "",
        "## Per-Scenario Metrics",
        "",
        "| Scenario | Transport (A/B) | RMS dBFS | Max \\|diff\\| | Clicks (lpc/d2) | Clipped | Zero Runs ms | Peak Ratio dB | Short Reads | Drops |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name, m in report["files"].items():
        tr = report["transports"].get(name, {})
        lines.append(
            f"| `{name}` | `{tr.get('peer_a', '?')}/{tr.get('peer_b', '?')}` | "
            f"{m['rms_dbfs']:.2f} | {m['max_abs_diff']:.4f} | "
            f"{m['lpc_clicks']}/{m['d2_clicks']} | {m['clipped_samples']} | "
            f"{m['zero_run_total_ms']:.1f} | {m['spectral_peak_ratio_db']:.2f} | "
            f"{tr.get('a_short_reads', 0)} | {tr.get('b_capture_drops', 0)} |"
        )
    comps = report.get("comparisons", {})
    if comps:
        lines.extend(["", "## Comparisons & Events", ""])
        for k, v in comps.items():
            lines.append(f"- `{k}`: `{json.dumps(v)}`")
    if gates:
        lines.extend(["", "## Gates", ""])
        for g in gates:
            mark = "PASS" if g["passed"] else "FAIL"
            lines.append(f"- [{mark}] `{g['name']}`: {g['detail']}")
    if manifest:
        lines.extend([
            "",
            "## Environment",
            "",
            f"- Commit: `{manifest.get('git_sha', '?')[:12]}` (dirty={manifest.get('git_dirty')})",
            f"- Reference WAV SHA-256: `{manifest.get('speech_wav_sha256', '?')}`",
            f"- Timestamp UTC: `{manifest.get('timestamp_utc', '?')}`",
        ])
    return "\n".join(lines) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--wav-dir", required=True)
    ap.add_argument("--summary", required=True)
    ap.add_argument("--speech-wav", required=True)
    ap.add_argument("--out-json", required=True)
    ap.add_argument("--out-md", default="")
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()

    report = analyze_suite(args.wav_dir, args.summary, args.speech_wav)
    report["manifest"] = git_manifest(args.speech_wav)
    report["gates"] = evaluate_gates(report)
    Path(args.out_json).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    md = render_markdown(report)
    if args.out_md:
        Path(args.out_md).write_text(md, encoding="utf-8")
    print(md)
    if args.check:
        failed = [g for g in report["gates"] if not g["passed"]]
        if failed:
            for g in failed:
                print(f"FAIL: {g['name']} ({g['detail']})", file=sys.stderr)
            sys.exit(1)


if __name__ == "__main__":
    main()
