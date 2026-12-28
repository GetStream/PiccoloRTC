#!/usr/bin/env python3
"""Unit tests for score.py using synthetic clean, delayed, and dropout captures."""

import os
import tempfile
import unittest
import numpy as np

from generate_ref import SAMPLE_RATE, make_chirp, write_wav_i16
from score import (
    active_dropout_stats,
    analyze_audio_artifacts,
    compute_blackout_recovery_ms,
    emodel_mos,
    score_capture,
)


def make_synthetic_ref(td: str) -> tuple[str, dict, np.ndarray]:
    rng = np.random.default_rng(42)
    chirp = make_chirp(SAMPLE_RATE)
    n_start = SAMPLE_RATE
    n_post = int(0.45 * SAMPLE_RATE)
    n_speech = 4 * SAMPLE_RATE
    n_pre = int(0.5 * SAMPLE_RATE)
    n_end = SAMPLE_RATE
    t = np.arange(n_speech, dtype=np.float32) / SAMPLE_RATE
    # Harmonic voice-like bursty signal for deterministic PESQ/ESTOI checks.
    env = ((np.sin(2 * np.pi * 2.5 * t) > -0.2).astype(np.float32))
    speech = 0.15 * env * (
        0.6 * np.sin(2 * np.pi * 180 * t)
        + 0.3 * np.sin(2 * np.pi * 360 * t)
        + 0.2 * np.sin(2 * np.pi * 920 * t)
        + 0.05 * rng.standard_normal(n_speech).astype(np.float32)
    )
    full = np.concatenate(
        [
            np.zeros(n_start, dtype=np.float32),
            chirp,
            np.zeros(n_post, dtype=np.float32),
            speech,
            np.zeros(n_pre, dtype=np.float32),
            chirp,
            np.zeros(n_end, dtype=np.float32),
        ]
    )
    wav_path = os.path.join(td, "ref.wav")
    write_wav_i16(wav_path, SAMPLE_RATE, full)
    meta = {
        "sample_rate": SAMPLE_RATE,
        "total_samples": int(full.size),
        "start_chirp_idx": n_start,
        "end_chirp_idx": n_start + chirp.size + n_post + n_speech + n_pre,
        "chirp_len": int(chirp.size),
        "speech_start_idx": n_start + chirp.size + n_post,
        "speech_end_idx": n_start + chirp.size + n_post + n_speech,
    }
    return wav_path, meta, full


class ScoreTest(unittest.TestCase):
    def test_clean_delayed_loopback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ref_wav, ref_meta, full = make_synthetic_ref(td)
            delay_ms = 85.0
            delay_samples = int(round(delay_ms * SAMPLE_RATE / 1000.0))
            out = np.concatenate([np.zeros(delay_samples, dtype=np.float32), full])
            out_wav = os.path.join(td, "out.wav")
            write_wav_i16(out_wav, SAMPLE_RATE, out)
            res = score_capture(
                ref_wav,
                ref_meta,
                out_wav,
                {"send_start_unix_ms": 1000.0},
                {"recv_start_unix_ms": 1000.0},
            )
            self.assertAlmostEqual(res["latency_start_ms"], delay_ms, delta=1.5)
            self.assertAlmostEqual(res["latency_end_ms"], delay_ms, delta=1.5)
            self.assertAlmostEqual(res["latency_drift_ms"], 0.0, delta=1.5)
            self.assertGreater(res["wb_pesq"], 4.4)
            self.assertGreater(res["estoi"], 0.99)
            self.assertEqual(res["dropout_frames_20ms"], 0)
            self.assertEqual(res["max_gap_ms"], 0.0)

    def test_detects_one_second_blackout(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ref_wav, ref_meta, full = make_synthetic_ref(td)
            deg = full.copy()
            s0 = ref_meta["speech_start_idx"] + SAMPLE_RATE
            deg[s0 : s0 + SAMPLE_RATE] = 0.0
            out_wav = os.path.join(td, "drop.wav")
            write_wav_i16(out_wav, SAMPLE_RATE, deg)
            res = score_capture(ref_wav, ref_meta, out_wav)
            # Synthetic 2.5 Hz bursty speech has ~250 ms talkspurts separated by pauses;
            # non-bridging active-speech gap must match the dropped talkspurt without bridging silence.
            self.assertGreaterEqual(res["max_gap_ms"], 200.0)
            self.assertLess(res["max_gap_ms"], 400.0)
            self.assertGreater(res["dropout_pct"], 20.0)
            self.assertLess(res["estoi"], 0.9)

    def test_dropped_start_chirp_does_not_false_lock_on_speech(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ref_wav, ref_meta, full = make_synthetic_ref(td)
            deg = full.copy()
            s0 = ref_meta["start_chirp_idx"]
            deg[s0 : s0 + ref_meta["chirp_len"]] = 0.0
            out_wav = os.path.join(td, "no_start_chirp.wav")
            write_wav_i16(out_wav, SAMPLE_RATE, deg)
            res = score_capture(ref_wav, ref_meta, out_wav)
            self.assertIsNone(res["latency_start_ms"])
            self.assertGreater(res["wb_pesq"], 3.5)
            self.assertGreater(res["estoi"], 0.95)

    def test_mid_call_jitter_step_preserves_estoi_and_reports_step(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rng = np.random.default_rng(7)
            chirp = make_chirp(SAMPLE_RATE)
            n_start = SAMPLE_RATE
            n_post = int(0.4 * SAMPLE_RATE)
            n_pre = int(0.5 * SAMPLE_RATE)
            n_end = SAMPLE_RATE
            pause = np.zeros(int(0.35 * SAMPLE_RATE), dtype=np.float32)

            def synth_sent(dur_s: float, f0: float) -> np.ndarray:
                n = int(dur_s * SAMPLE_RATE)
                t = np.arange(n, dtype=np.float32) / SAMPLE_RATE
                env = (np.sin(2 * np.pi * 3.0 * t) > -0.3).astype(np.float32)
                return 0.15 * env * (
                    0.6 * np.sin(2 * np.pi * f0 * t)
                    + 0.3 * np.sin(2 * np.pi * (2 * f0) * t)
                    + 0.2 * np.sin(2 * np.pi * (5 * f0) * t)
                    + 0.05 * rng.standard_normal(n).astype(np.float32)
                )

            sents = [synth_sent(1.4, f0) for f0 in (160.0, 195.0, 175.0, 210.0)]
            speech_parts = []
            sentences_meta = []
            speech_start = n_start + chirp.size + n_post
            cursor = speech_start
            for idx, seg in enumerate(sents):
                sentences_meta.append(
                    {"index": idx, "start_idx": cursor, "end_idx": cursor + seg.size, "text": f"s{idx}"}
                )
                speech_parts.append(seg)
                speech_parts.append(pause)
                cursor += seg.size + pause.size
            speech = np.concatenate(speech_parts)
            speech_end = speech_start + speech.size
            full = np.concatenate(
                [
                    np.zeros(n_start, dtype=np.float32),
                    chirp,
                    np.zeros(n_post, dtype=np.float32),
                    speech,
                    np.zeros(n_pre, dtype=np.float32),
                    chirp,
                    np.zeros(n_end, dtype=np.float32),
                ]
            )
            ref_wav = os.path.join(td, "ref_steps.wav")
            write_wav_i16(ref_wav, SAMPLE_RATE, full)
            ref_meta = {
                "sample_rate": SAMPLE_RATE,
                "total_samples": int(full.size),
                "start_chirp_idx": n_start,
                "end_chirp_idx": speech_end + n_pre,
                "chirp_len": int(chirp.size),
                "speech_start_idx": speech_start,
                "speech_end_idx": speech_end,
                "sentences": sentences_meta,
            }
            # Insert +40 ms silence step between sentence 2 and sentence 3.
            split_at = sentences_meta[2]["start_idx"] - int(0.1 * SAMPLE_RATE)
            step = np.zeros(int(0.04 * SAMPLE_RATE), dtype=np.float32)
            stepped = np.concatenate([full[:split_at], step, full[split_at:]])
            out_wav = os.path.join(td, "stepped.wav")
            write_wav_i16(out_wav, SAMPLE_RATE, stepped)
            res = score_capture(ref_wav, ref_meta, out_wav)
            self.assertGreater(res["estoi"], 0.95)
            self.assertGreaterEqual(res["max_jitter_step_ms"], 25.0)
            self.assertLessEqual(res["max_jitter_step_ms"], 55.0)

    def test_psnr_and_emodel_mos(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ref_wav, ref_meta, full = make_synthetic_ref(td)
            clean_wav = os.path.join(td, "clean.wav")
            write_wav_i16(clean_wav, SAMPLE_RATE, full)
            clean = score_capture(ref_wav, ref_meta, clean_wav, conceal_pct=0.0)
            self.assertGreater(clean["psnr_db"], 35.0)
            self.assertGreater(clean["mos_emodel"], 4.1)

            # Degraded copy with 1 s dropout and high concealment + delay.
            deg = full.copy()
            s0 = ref_meta["speech_start_idx"] + SAMPLE_RATE
            deg[s0 : s0 + SAMPLE_RATE] = 0.0
            deg_wav = os.path.join(td, "deg.wav")
            delay = int(0.32 * SAMPLE_RATE)
            write_wav_i16(deg_wav, SAMPLE_RATE, np.concatenate([np.zeros(delay, dtype=np.float32), deg]))
            degraded = score_capture(ref_wav, ref_meta, deg_wav, conceal_pct=8.0)
            self.assertLess(degraded["psnr_db"], clean["psnr_db"])
            self.assertLess(degraded["mos_emodel"], 3.2)

    def test_missing_telemetry_emodel_returns_none(self) -> None:
        self.assertIsNone(emodel_mos(82.0, None))
        self.assertIsNone(emodel_mos(None, 0.0))
        self.assertIsNone(emodel_mos(None, None))
        self.assertIsNotNone(emodel_mos(82.0, 0.0))

    def test_dropout_final_frame_and_no_silence_bridging(self) -> None:
        frame = int(0.02 * SAMPLE_RATE)
        # Single 20 ms active reference frame completely dropped must be counted.
        ref_one = np.full(frame, 0.1, dtype=np.float32)
        deg_one = np.zeros(frame, dtype=np.float32)
        drops, active, pct, max_gap = active_dropout_stats(ref_one, deg_one, SAMPLE_RATE)
        self.assertEqual(drops, 1)
        self.assertEqual(active, 1)
        self.assertEqual(pct, 100.0)
        self.assertEqual(max_gap, 20.0)

        # Two dropped frames separated by reference silence must not bridge into one gap.
        sil = np.zeros(frame * 4, dtype=np.float32)
        ref_sep = np.concatenate([ref_one, sil, ref_one])
        deg_sep = np.zeros_like(ref_sep)
        drops, active, pct, max_gap = active_dropout_stats(ref_sep, deg_sep, SAMPLE_RATE)
        self.assertEqual(drops, active)
        self.assertEqual(pct, 100.0)
        self.assertLessEqual(max_gap, 40.0)

    def test_recovery_requires_matching_speech_and_two_full_windows(self) -> None:
        rng = np.random.default_rng(42)
        ref = rng.normal(0, 0.1, SAMPLE_RATE)
        noise = rng.normal(0, 0.1, SAMPLE_RATE)
        self.assertIsNone(compute_blackout_recovery_ms(noise, SAMPLE_RATE, 0, 0, ref))
        short = ref[:int(0.030 * SAMPLE_RATE)]
        self.assertIsNone(compute_blackout_recovery_ms(short, SAMPLE_RATE, 0, 0, ref))
        delayed = np.r_[np.zeros(2400), ref]
        self.assertEqual(compute_blackout_recovery_ms(delayed, SAMPLE_RATE, 0, 50, ref), 0.0)

    def test_sustained_recovery_rejects_impulse_and_pre_record_event(self) -> None:
        rng = np.random.default_rng(7)
        out = np.zeros(SAMPLE_RATE, dtype=np.float32)
        # Single sample impulse at 19 ms must not satisfy sustained recovery.
        out[int(0.019 * SAMPLE_RATE)] = 0.9
        self.assertIsNone(compute_blackout_recovery_ms(out, SAMPLE_RATE, 1000.0, 1000.0, out))
        # Constant DC must be rejected.
        dc = np.full(SAMPLE_RATE, 0.2, dtype=np.float32)
        self.assertIsNone(compute_blackout_recovery_ms(dc, SAMPLE_RATE, 1000.0, 1000.0, dc))
        # Event before recording start returns None instead of clamping to 0.
        seg_len = int(0.1 * SAMPLE_RATE)
        out[int(0.2 * SAMPLE_RATE) : int(0.2 * SAMPLE_RATE) + seg_len] = rng.normal(0.0, 0.15, seg_len).astype(np.float32)
        self.assertIsNone(compute_blackout_recovery_ms(out, SAMPLE_RATE, 1000.0, 900.0, out))
        # 5x amplitude (25x energy) mismatch must be rejected symmetrically.
        self.assertIsNone(compute_blackout_recovery_ms(out * 5.0, SAMPLE_RATE, 1000.0, 1000.0, out))
        self.assertIsNone(compute_blackout_recovery_ms(out, SAMPLE_RATE, 1000.0, 1000.0, out * 5.0))
        # Sustained speech at 200 ms returns ~185 ms (first 20 ms window overlapping speech).
        rec = compute_blackout_recovery_ms(out, SAMPLE_RATE, 1000.0, 1000.0, out)
        self.assertIsNotNone(rec)
        self.assertGreaterEqual(rec, 180.0)
        self.assertLessEqual(rec, 205.0)

    def test_signed_clock_offset_and_dropped_chirps(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ref_wav, ref_meta, full = make_synthetic_ref(td)
            deg = full.copy()
            s0 = ref_meta["start_chirp_idx"]
            e0 = ref_meta["end_chirp_idx"]
            deg[s0 : s0 + ref_meta["chirp_len"]] = 0.0
            deg[e0 : e0 + ref_meta["chirp_len"]] = 0.0
            out_wav = os.path.join(td, "no_chirps.wav")
            # Receiver starts 50 ms after sender, with 80 ms true network delay -> audio shifted by +30 ms.
            shift = int(0.03 * SAMPLE_RATE)
            write_wav_i16(out_wav, SAMPLE_RATE, np.concatenate([np.zeros(shift, dtype=np.float32), deg]))
            res = score_capture(
                ref_wav,
                ref_meta,
                out_wav,
                {"send_start_unix_ms": 1000.0},
                {"recv_start_unix_ms": 1050.0},
            )
            self.assertIsNone(res["latency_start_ms"])
            self.assertIsNone(res["latency_end_ms"])
            self.assertAlmostEqual(res["latency_ms"], 80.0, delta=2.0)

    def test_invalid_middle_sentence_does_not_fabricate_step(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rng = np.random.default_rng(11)
            chirp = make_chirp(SAMPLE_RATE)
            n_start = SAMPLE_RATE
            n_post = int(0.4 * SAMPLE_RATE)
            n_pre = int(0.5 * SAMPLE_RATE)
            n_end = SAMPLE_RATE
            pause = np.zeros(int(0.35 * SAMPLE_RATE), dtype=np.float32)

            def synth_sent(dur_s: float, f0: float) -> np.ndarray:
                n = int(dur_s * SAMPLE_RATE)
                t = np.arange(n, dtype=np.float32) / SAMPLE_RATE
                return 0.15 * np.sin(2 * np.pi * f0 * t) + 0.02 * rng.standard_normal(n).astype(np.float32)

            sents = [synth_sent(1.0, f0) for f0 in (180.0, 220.0, 260.0)]
            speech_parts = []
            sentences_meta = []
            speech_start = n_start + chirp.size + n_post
            cursor = speech_start
            for idx, seg in enumerate(sents):
                sentences_meta.append(
                    {"index": idx, "start_idx": cursor, "end_idx": cursor + seg.size, "text": f"s{idx}"}
                )
                speech_parts.append(seg)
                speech_parts.append(pause)
                cursor += seg.size + pause.size
            speech = np.concatenate(speech_parts)
            speech_end = speech_start + speech.size
            full = np.concatenate(
                [
                    np.zeros(n_start, dtype=np.float32),
                    chirp,
                    np.zeros(n_post, dtype=np.float32),
                    speech,
                    np.zeros(n_pre, dtype=np.float32),
                    chirp,
                    np.zeros(n_end, dtype=np.float32),
                ]
            )
            ref_wav = os.path.join(td, "ref3.wav")
            write_wav_i16(ref_wav, SAMPLE_RATE, full)
            ref_meta = {
                "sample_rate": SAMPLE_RATE,
                "total_samples": int(full.size),
                "start_chirp_idx": n_start,
                "end_chirp_idx": speech_end + n_pre,
                "chirp_len": int(chirp.size),
                "speech_start_idx": speech_start,
                "speech_end_idx": speech_end,
                "sentences": sentences_meta,
            }
            # Zero out middle sentence so only sentences 0 and 2 are valid (non-adjacent).
            deg = full.copy()
            deg[sentences_meta[1]["start_idx"] : sentences_meta[1]["end_idx"]] = 0.0
            out_wav = os.path.join(td, "gap_mid.wav")
            write_wav_i16(out_wav, SAMPLE_RATE, deg)
            res = score_capture(ref_wav, ref_meta, out_wav)
            self.assertIsNone(res["sentence_latencies_ms"][1])
            self.assertIsNone(res["max_jitter_step_ms"])

    def test_audio_artifacts_clean_loopback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ref_wav, ref_meta, full = make_synthetic_ref(td)
            out_wav = os.path.join(td, "clean_loop.wav")
            write_wav_i16(out_wav, SAMPLE_RATE, full)
            res = score_capture(ref_wav, ref_meta, out_wav)
            self.assertEqual(res["lpc_clicks"], 0)
            self.assertEqual(res["d2_clicks"], 0)
            self.assertEqual(res["zero_run_count"], 0)
            self.assertEqual(res["clipped_samples"], 0)
            self.assertAlmostEqual(res["active_coverage_pct"], 100.0, delta=1.0)

    def test_audio_artifacts_catches_quiet_rewind_impulse_zero_run_and_clipping(self) -> None:
        n = 2 * SAMPLE_RATE
        t = np.arange(n, dtype=np.float32) / SAMPLE_RATE

        # Unmodified 240-sample rewind at both -18 dBFS and -28 dBFS (no synthetic edge forced).
        for level_dbfs in (-18.0, -28.0):
            amp = float(10.0 ** (level_dbfs / 20.0)) * np.sqrt(2.0)
            ref_t = (amp * np.sin(2 * np.pi * 220 * t)).astype(np.float32)
            deg_rewind = ref_t.copy()
            deg_rewind[24_000:24_240] = ref_t[24_000 - 240 : 24_000]
            rewind_res = analyze_audio_artifacts(ref_t, deg_rewind, SAMPLE_RATE)
            self.assertGreaterEqual(
                rewind_res["lpc_clicks"],
                1,
                f"failed to detect unmodified 240-sample rewind at {level_dbfs} dBFS",
            )

        ref = (0.3 * np.sin(2 * np.pi * 220 * t)).astype(np.float32)
        # Single-sample impulse click.
        deg_imp = ref.copy()
        deg_imp[30_000] = 0.85
        imp_res = analyze_audio_artifacts(ref, deg_imp, SAMPLE_RATE)
        self.assertGreaterEqual(imp_res["d2_clicks"], 1)

        # 150 ms exact-zero mid-word drop.
        deg_zero = ref.copy()
        deg_zero[40_000 : 40_000 + int(0.15 * SAMPLE_RATE)] = 0.0
        zero_res = analyze_audio_artifacts(ref, deg_zero, SAMPLE_RATE)
        self.assertGreaterEqual(zero_res["zero_run_count"], 1)
        self.assertGreaterEqual(zero_res["max_zero_run_ms"], 140.0)

        # Dropped frames must be skipped in hf_tilt_db so outages do not skew spectral tilt.
        tilt_res = analyze_audio_artifacts(ref, deg_zero, SAMPLE_RATE)
        self.assertIsNotNone(tilt_res["hf_tilt_db"])
        self.assertAlmostEqual(tilt_res["hf_tilt_db"], 0.0, delta=0.5)

        # Clipping detection.
        deg_clip = ref.copy()
        deg_clip[10_000:10_010] = 1.0
        clip_res = analyze_audio_artifacts(ref, deg_clip, SAMPLE_RATE)
        self.assertGreater(clip_res["clipped_samples"], 0)

    def test_active_coverage_is_immune_to_large_latency_shift(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ref_wav, ref_meta, full = make_synthetic_ref(td)
            delay_samples = int(2.5 * SAMPLE_RATE)
            out_wav = os.path.join(td, "shifted.wav")
            write_wav_i16(
                out_wav,
                SAMPLE_RATE,
                np.concatenate([np.zeros(delay_samples, dtype=np.float32), full]),
            )
            res = score_capture(
                ref_wav,
                ref_meta,
                out_wav,
                {"send_start_unix_ms": 1000.0},
                {"recv_start_unix_ms": 1000.0},
            )
            self.assertAlmostEqual(res["active_coverage_pct"], 100.0, delta=2.0)

    def test_recovery_summary_includes_censored_failures(self) -> None:
        from orchestrator import fmt_recovery, recovery_summary

        rows = [
            {"score": {"recovery_ms": 150.0}},
            {"score": {"recovery_ms": None}},
            {"score": {"recovery_ms": None}},
        ]
        summary = recovery_summary(rows)
        self.assertEqual(summary["recovered"], 1)
        self.assertEqual(summary["total"], 3)
        self.assertAlmostEqual(summary["recovery_rate"], 0.333, places=3)
        self.assertEqual(summary["censored_median_ms"], 5000.0)
        rendered = fmt_recovery(rows, is_event=True)
        self.assertEqual(rendered, "1/3 (>=5000 150..>=5000)")
        self.assertEqual(fmt_recovery(rows, is_event=False), "n/a")
        majority = [
            {"score": {"recovery_ms": 150.0}},
            {"score": {"recovery_ms": 220.0}},
            {"score": {"recovery_ms": None}},
        ]
        self.assertEqual(fmt_recovery(majority, is_event=True), "2/3 (220 150..>=5000)")


if __name__ == "__main__":
    unittest.main()
