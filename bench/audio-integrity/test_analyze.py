#!/usr/bin/env python3
"""Unit tests for bench/audio-integrity/analyze.py."""

import json
import sys
import tempfile
import unittest
import wave
from pathlib import Path

import numpy as np

_BENCH_ROOT = str(Path(__file__).resolve().parent.parent)
if _BENCH_ROOT not in sys.path:
    sys.path.insert(0, _BENCH_ROOT)

from analyze import SR, _measure_handover, analyze_suite, evaluate_gates
from audio_dsp import (
    compute_aec_metrics,
    compute_double_talk_metrics,
    detect_clicks_lpc,
    detect_sentence_spans,
    envelope_xcorr_10ms,
)


def write_wav(path: Path, samples: np.ndarray) -> None:
    clipped = np.clip(samples, -1.0, 1.0)
    pcm = (clipped * 32767.0).astype(np.int16)
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(SR)
        w.writeframes(pcm.tobytes())


def make_peer(target: str, participants: int = 2, netchange_ms=None) -> dict:
    return {
        "final_transport": target,
        "errors": [],
        "render_short_reads": 0,
        "capture_drops": 0,
        "final_snapshot_participants": participants,
        "join_ms": 10.0,
        "transitions": [],
        "mute_started_ms": None,
        "mute_ended_ms": None,
        "netchange_actual_ms": netchange_ms,
    }


class AnalyzeTest(unittest.TestCase):
    def test_detects_quiet_rewind_and_impulse_clicks(self) -> None:
        t = np.arange(2 * SR, dtype=np.float64) / SR
        for level_dbfs in (-18.0, -28.0):
            amp = (10.0 ** (level_dbfs / 20.0)) * np.sqrt(2.0)
            base = amp * np.sin(2.0 * np.pi * 220.0 * t)
            self.assertEqual(detect_clicks_lpc(base, ref_aligned=base)["lpc_clicks"], 0)
            self.assertEqual(detect_clicks_lpc(base, ref_aligned=base)["d2_clicks"], 0)

            rewind = base.copy()
            rewind[24_000:24_240] = base[24_000 - 240 : 24_000]
            self.assertGreaterEqual(detect_clicks_lpc(rewind, ref_aligned=base)["lpc_clicks"], 1)

        base = 0.3 * np.sin(2.0 * np.pi * 220.0 * t)
        imp = base.copy()
        imp[30_000] = 0.85
        self.assertGreaterEqual(detect_clicks_lpc(imp, ref_aligned=base)["d2_clicks"], 1)

    def test_quiet_frame_click_near_smooth_loud_vowel_is_not_suppressed(self) -> None:
        t = np.arange(SR, dtype=np.float64) / SR
        # Smooth loud vowel in ref (0.4 amp) vs quiet signal (0.04 amp) with a sharp click
        # that would exceed raw comparison if smooth-vowel RMS alone suppressed it.
        ref = 0.4 * np.sin(2.0 * np.pi * 200.0 * t)
        deg = 0.04 * np.sin(2.0 * np.pi * 200.0 * t)
        deg[24_000] += 0.08
        clk = detect_clicks_lpc(deg, ref_aligned=ref)
        self.assertGreaterEqual(clk["lpc_clicks"], 1)

    def test_isolated_click_in_quiet_frame(self) -> None:
        ref = np.zeros(SR // 10)
        ref[1200] = 0.005
        deg = ref.copy()
        deg[2400] = 0.06
        self.assertIn(2400, detect_clicks_lpc(deg, ref_aligned=ref)["lpc_positions"])

    def test_gain_scaled_clean_transient(self) -> None:
        ref = np.zeros(SR // 10)
        ref[2400] = 0.03
        clicks = detect_clicks_lpc(5 * ref, ref_aligned=ref)
        self.assertEqual(clicks["d2_clicks"], 0)
        self.assertEqual(clicks["lpc_clicks"], 0)

    def test_bit_exact_quiet_spike_has_no_false_positive(self) -> None:
        # Single 0.003 sample has frame RMS ~9.7e-5 (< 1e-4) but peak >= 0.002.
        sig = np.zeros(SR // 10, dtype=np.float64)
        sig[2400] = 0.003
        clicks = detect_clicks_lpc(sig, ref_aligned=sig)
        self.assertEqual(clicks["lpc_clicks"], 0)
        self.assertEqual(clicks["d2_clicks"], 0)

    def test_extreme_gain_clipping_click_is_not_masked(self) -> None:
        ref = np.zeros(SR // 10, dtype=np.float64)
        ref[2400] = 0.01
        deg = 30.0 * ref
        clicks = detect_clicks_lpc(deg, ref_aligned=ref)
        self.assertGreaterEqual(clicks["lpc_clicks"], 1)
        self.assertGreaterEqual(clicks["d2_clicks"], 1)

    def test_envelope_xcorr_tracks_signed_lag(self) -> None:
        t = np.arange(5 * SR, dtype=np.float64) / SR
        env = (np.sin(2.0 * np.pi * 2.5 * t) > -0.1).astype(np.float64)
        ref = 0.25 * env * np.sin(2.0 * np.pi * 200.0 * t)
        delay = int(0.06 * SR)
        deg = np.concatenate([np.zeros(delay), ref[:-delay]]) * 0.75
        lag_ms, corr = envelope_xcorr_10ms(ref, deg)
        self.assertAlmostEqual(lag_ms, 60.0, delta=10.0)
        self.assertGreater(corr, 0.95)

        lead = np.concatenate([ref[delay:], np.zeros(delay)]) * 0.75
        lag_neg, corr_neg = envelope_xcorr_10ms(ref, lead)
        self.assertAlmostEqual(lag_neg, -60.0, delta=10.0)
        self.assertGreater(corr_neg, 0.95)

    def test_aec_and_double_talk_metrics_detect_residual_and_ducking(self) -> None:
        n = 18 * SR
        t = np.arange(n, dtype=np.float64) / SR
        far = 0.25 * (0.4 + 0.6 * (np.sin(2.0 * np.pi * 1.5 * t) > -0.2)) * np.sin(2.0 * np.pi * 190.0 * t)
        on_good = far * 0.01  # -40 dB attenuation
        m = compute_aec_metrics(far, on_good, sr=SR)
        self.assertGreaterEqual(m["erle_active_median_db"], 39.0)
        self.assertLessEqual(m["residual_p95_dbfs"], -50.0)
        self.assertIsNotNone(m["convergence_ms"])
        self.assertLessEqual(m["convergence_ms"], 100.0)

        near = np.zeros(n, dtype=np.float64)
        near[int(2.5 * SR) : int(16.0 * SR)] = (
            0.22
            * (np.sin(2.0 * np.pi * 2.1 * t[: int(13.5 * SR)]) > -0.1)
            * np.sin(2.0 * np.pi * 290.0 * t[: int(13.5 * SR)])
        )
        # Simulated double-talk output with clean near-end and attenuated far-end echo.
        dt_good = near + far * 0.004
        dt_m = compute_double_talk_metrics(dt_good, near, far, near_start_s=2.5, sr=SR)
        self.assertLessEqual(dt_m["single_talk_0_8_2_4s_rms_dbfs"], -55.0)
        self.assertGreaterEqual(dt_m["dt_envelope_xcorr_10ms"], 0.90)
        self.assertAlmostEqual(dt_m["dt_near_level_diff_db"], 0.0, delta=1.5)
        self.assertLessEqual(dt_m["far_only_residual_rms_dbfs"], -50.0)

    def test_gates_catch_howling_clicks_zero_runs_and_missing_participant(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            n = 18 * SR
            t = np.arange(n, dtype=np.float64) / SR
            speech = 0.2 * (0.5 + 0.5 * np.sin(2.0 * np.pi * 2.0 * t[: 16 * SR])) * np.sin(2.0 * np.pi * 190.0 * t[: 16 * SR])
            write_wav(d / "clean.wav", speech)

            wss_good = np.concatenate([np.zeros(int(0.06 * SR)), speech, np.zeros(n - speech.size - int(0.06 * SR))])
            write_wav(d / "transport_wss.wav", wss_good)

            howl_off = 0.4 * np.sin(2.0 * np.pi * 500.0 * t)
            howl_on = np.zeros(n, dtype=np.float64)
            write_wav(d / "howling_loop_aec_off.wav", howl_off)
            write_wav(d / "howling_loop_aec_on.wav", howl_on)

            summary = {
                "speech_source": "synthetic",
                "barge_offset": speech.size // 3,
                "scenarios": [
                    {
                        "scenario": name,
                        "target_transport": target,
                        "peer_a": make_peer(target),
                        "peer_b": make_peer(target),
                    }
                    for name, target in (
                        ("transport_wss", "ws"),
                        ("howling_loop_aec_off", "quic"),
                        ("howling_loop_aec_on", "quic"),
                    )
                ],
            }
            (d / "summary.json").write_text(json.dumps(summary), encoding="utf-8")

            rep = analyze_suite(d, d / "summary.json", d / "clean.wav")
            gates = evaluate_gates(rep)
            self.assertTrue(all(g["passed"] for g in gates), [g for g in gates if not g["passed"]])

            # Rewind glitch fails clean_waveform.
            wss_bad = wss_good.copy()
            wss_bad[10 * SR : 10 * SR + 240] = wss_good[10 * SR - 240 : 10 * SR]
            write_wav(d / "transport_wss.wav", wss_bad)
            rep_bad = analyze_suite(d, d / "summary.json", d / "clean.wav")
            gates_bad = {g["name"]: g["passed"] for g in evaluate_gates(rep_bad)}
            self.assertFalse(gates_bad["transport_wss:clean_waveform"])

            # Mid-word zero run fails clean_waveform.
            wss_zero = wss_good.copy()
            wss_zero[8 * SR : 8 * SR + 960] = 0.0
            write_wav(d / "transport_wss.wav", wss_zero)
            rep_zero = analyze_suite(d, d / "summary.json", d / "clean.wav")
            gates_zero = {g["name"]: g["passed"] for g in evaluate_gates(rep_zero)}
            self.assertFalse(gates_zero["transport_wss:clean_waveform"])

            # Missing peer in final snapshot fails participants gate.
            write_wav(d / "transport_wss.wav", wss_good)
            summary["scenarios"][0]["peer_a"]["final_snapshot_participants"] = 1
            (d / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
            rep_part = analyze_suite(d, d / "summary.json", d / "clean.wav")
            gates_part = {g["name"]: g["passed"] for g in evaluate_gates(rep_part)}
            self.assertFalse(gates_part["transport_wss:participants"])

    def test_mid_span_lag_shift_and_eof_still_detect_real_clicks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            n = 6 * SR
            t = np.arange(n + SR // 2, dtype=np.float64) / SR
            # Single continuous active utterance (floor >= 0.04 > 0.01 active threshold)
            # running past recorded WAV EOF, with broadband harmonic content and crisp
            # reference pulses in both halves so rigid global-lag alignment fails.
            env = 0.05 + 0.17 * (0.5 - 0.5 * np.cos(2.0 * np.pi * 0.5 * t))
            speech = env * (
                0.70 * np.sin(2.0 * np.pi * 220.0 * t)
                + 0.20 * np.sin(2.0 * np.pi * 440.0 * t)
                + 0.10 * np.sin(2.0 * np.pi * 660.0 * t)
            )
            # Add sharp reference transients near envelope peaks in both halves.
            for pulse_s in (0.8, 1.0, 3.0, 3.2, 5.2):
                idx = int(pulse_s * SR)
                speech[idx] += 0.18
                speech[idx + 1] -= 0.10
            spans = detect_sentence_spans(speech, 0, speech.size, SR)
            self.assertEqual(len(spans), 1)
            self.assertGreater(spans[0][1], n)
            write_wav(d / "clean.wav", speech)

            # Shift mid-utterance at t=2.0 s by +18.2 ms (873 samples, ~4 cycles at 220 Hz)
            # using a WSOLA overlap-add crossfade: starts at speech[split_ref] and exits at
            # speech[split_ref - shift + fade], matching both half1 and half2 continuously.
            base_lag = int(0.06 * SR)
            shift = 873
            split_ref = 2 * SR
            fade = 480
            wss = np.zeros(n, dtype=np.float64)
            wss[base_lag : base_lag + split_ref] = speech[:split_ref]
            p2_start = base_lag + split_ref
            take = n - (p2_start + shift)
            wss[p2_start + shift : p2_start + shift + take] = speech[split_ref : split_ref + take]
            ramp = 0.5 - 0.5 * np.cos(np.linspace(0.0, np.pi, fade))
            wss[p2_start : p2_start + fade] = (
                (1.0 - ramp) * speech[split_ref : split_ref + fade]
                + ramp * speech[split_ref - shift : split_ref - shift + fade]
            )
            wss[p2_start + fade : p2_start + shift] = speech[split_ref - shift + fade : split_ref]
            write_wav(d / "transport_wss.wav", wss)

            summary = {
                "speech_source": "synthetic",
                "barge_offset": SR,
                "scenarios": [
                    {
                        "scenario": "transport_wss",
                        "target_transport": "ws",
                        "peer_a": make_peer("ws"),
                        "peer_b": make_peer("ws"),
                    }
                ],
            }
            (d / "summary.json").write_text(json.dumps(summary), encoding="utf-8")

            rep_ok = analyze_suite(d, d / "summary.json", d / "clean.wav")
            gates_ok = {g["name"]: g["passed"] for g in evaluate_gates(rep_ok)}
            self.assertEqual(rep_ok["files"]["transport_wss"]["lpc_clicks"], 0)
            self.assertTrue(gates_ok["transport_wss:clean_waveform"])

            # A real 109-sample rewind glitch (half-cycle phase flip at 220 Hz) in the
            # shifted second half must still fail.
            wss_bad = wss.copy()
            glitch_at = 5 * SR + 55
            wss_bad[glitch_at : glitch_at + 109] = wss[glitch_at - 109 : glitch_at]
            write_wav(d / "transport_wss.wav", wss_bad)
            rep_bad = analyze_suite(d, d / "summary.json", d / "clean.wav")
            gates_bad = {g["name"]: g["passed"] for g in evaluate_gates(rep_bad)}
            self.assertGreaterEqual(rep_bad["files"]["transport_wss"]["lpc_clicks"], 1)
            self.assertFalse(gates_bad["transport_wss:clean_waveform"])

    def test_measure_handover_separates_wav_and_wall_clocks(self) -> None:
        n = 6 * SR
        t = np.arange(n, dtype=np.float64) / SR
        ref = 0.22 * (0.4 + 0.6 * np.sin(2.0 * np.pi * 2.5 * t)) * np.sin(2.0 * np.pi * 220.0 * t)
        lag = int(0.06 * SR)
        sig = np.concatenate([np.zeros(lag), ref[:-lag]])
        peer = {
            "netchange_actual_ms": 2350.0,
            "netchange_wav_ms": 2000.0,
            "transitions": [{"event": "attached", "generation": 2, "t_ms": 2362.5}],
        }
        res = _measure_handover(sig, ref, peer, fallback_ms=2000.0)
        self.assertEqual(res["netchange_trigger_s"], 2.0)
        self.assertEqual(res["handover_ms"], 12.5)
        self.assertEqual(res["gap_ms"], 0.0)
        self.assertEqual(res["lag_shift_ms"], 0.0)


if __name__ == "__main__":
    unittest.main()
