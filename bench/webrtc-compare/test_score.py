#!/usr/bin/env python3
"""Unit tests for score.py using synthetic clean, delayed, and dropout captures."""

import os
import tempfile
import unittest
import numpy as np

from generate_ref import SAMPLE_RATE, make_chirp, write_wav_i16
from score import score_capture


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
            self.assertGreaterEqual(res["max_gap_ms"], 800.0)
            self.assertGreater(res["dropout_frames_20ms"], 20)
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


if __name__ == "__main__":
    unittest.main()
