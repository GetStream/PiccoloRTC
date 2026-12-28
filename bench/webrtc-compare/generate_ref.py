#!/usr/bin/env python3
"""Generate a deterministic 48 kHz mono 16-bit PCM reference WAV with sync chirps."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
import wave
import numpy as np

SAMPLE_RATE = 48_000
START_SILENCE_S = 1.00
CHIRP_DURATION_S = 0.10
POST_START_CHIRP_SILENCE_S = 0.40
SPEECH_DURATION_S = 16.00
PRE_END_CHIRP_SILENCE_S = 0.50
END_SILENCE_S = 0.95

SENTENCES = [
    "The quick brown fox jumps over the lazy dog near the quiet river bank.",
    "We are testing real time voice quality over a lossy packet network today.",
    "Short pauses between phrases help separate normal speech from dropped frames.",
    "Clear consonants and steady pitch show how well error concealment performs.",
    "Every codec and jitter buffer receives the exact same reference waveform.",
]


def make_chirp(sr: int = SAMPLE_RATE, duration_s: float = CHIRP_DURATION_S) -> np.ndarray:
    n = int(round(sr * duration_s))
    t = np.arange(n, dtype=np.float64) / sr
    f0, f1 = 500.0, 6000.0
    phase = 2.0 * np.pi * (f0 * t + 0.5 * (f1 - f0) * t * t / duration_s)
    window = np.hanning(n)
    sig = np.sin(phase) * window
    peak = np.max(np.abs(sig))
    if peak > 0:
        sig = sig * (0.5 / peak)  # -6 dBFS peak
    return sig.astype(np.float32)


def read_wav_f32(path: str) -> tuple[int, np.ndarray]:
    with wave.open(path, "rb") as w:
        sr = w.getframerate()
        ch = w.getnchannels()
        sw = w.getsampwidth()
        raw = w.readframes(w.getnframes())
    if sw != 2:
        raise ValueError(f"Expected 16-bit PCM WAV, got {sw * 8}-bit")
    data = np.frombuffer(raw, dtype=np.int16).astype(np.float32) / 32768.0
    if ch > 1:
        data = data.reshape(-1, ch).mean(axis=1)
    return sr, data


def write_wav_i16(path: str, sr: int, samples: np.ndarray) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    clipped = np.clip(samples, -1.0, 1.0)
    i16 = np.round(clipped * 32767.0).astype(np.int16)
    with wave.open(path, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(sr)
        w.writeframes(i16.tobytes())


def normalize_rms(sig: np.ndarray, target_dbfs: float = -20.0) -> np.ndarray:
    active = sig[np.abs(sig) > 1e-4]
    rms = np.sqrt(np.mean(active * active)) if active.size > 0 else 0.0
    if rms <= 0:
        return sig
    target_rms = 10.0 ** (target_dbfs / 20.0)
    out = sig * (target_rms / rms)
    peak = np.max(np.abs(out))
    if peak > 0.89:  # cap peak at -1 dBFS
        out = out * (0.89 / peak)
    return out.astype(np.float32)


# Varied deterministic voice profiles across the five sentences (voice, speed wpm, pitch 0-99).
VOICE_PROFILES = [
    ("en-us", "150", "50"),
    ("en-us+f3", "160", "60"),
    ("en-gb", "145", "45"),
    ("en-us+m3", "155", "40"),
    ("en-us+f2", "148", "58"),
]


def synthesize_speech(target_len: int) -> tuple[np.ndarray, list[dict]]:
    parts: list[np.ndarray] = []
    sentences_meta: list[dict] = []
    pause = np.zeros(int(0.35 * SAMPLE_RATE), dtype=np.float32)
    cursor = 0
    with tempfile.TemporaryDirectory() as td:
        for i, text in enumerate(SENTENCES):
            voice, speed, pitch = VOICE_PROFILES[i % len(VOICE_PROFILES)]
            raw_wav = os.path.join(td, f"s{i}_raw.wav")
            out_wav = os.path.join(td, f"s{i}_48k.wav")
            subprocess.run(
                ["espeak-ng", "-s", speed, "-p", pitch, "-v", voice, "-w", raw_wav, text],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            subprocess.run(
                [
                    "ffmpeg",
                    "-y",
                    "-i",
                    raw_wav,
                    "-ar",
                    str(SAMPLE_RATE),
                    "-ac",
                    "1",
                    "-sample_fmt",
                    "s16",
                    out_wav,
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            _, pcm = read_wav_f32(out_wav)
            if cursor < target_len:
                s_end = min(target_len, cursor + pcm.size)
                if s_end - cursor >= int(0.5 * SAMPLE_RATE):
                    sentences_meta.append(
                        {
                            "index": i,
                            "start_idx": int(cursor),
                            "end_idx": int(s_end),
                            "text": text,
                        }
                    )
            parts.append(pcm)
            cursor += pcm.size
            parts.append(pause)
            cursor += pause.size
    combined = np.concatenate(parts)
    if combined.size < target_len:
        pad = np.zeros(target_len - combined.size, dtype=np.float32)
        combined = np.concatenate([combined, pad])
    else:
        combined = combined[:target_len]
    return normalize_rms(combined, -20.0), sentences_meta


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def load_custom_speech(path: str, target_len: int) -> np.ndarray:
    with tempfile.TemporaryDirectory() as td:
        out_wav = os.path.join(td, "custom_48k.wav")
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-i",
                path,
                "-ar",
                str(SAMPLE_RATE),
                "-ac",
                "1",
                "-sample_fmt",
                "s16",
                out_wav,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        _, pcm = read_wav_f32(out_wav)
    if pcm.size < target_len:
        pcm = np.concatenate([pcm, np.zeros(target_len - pcm.size, dtype=np.float32)])
    else:
        pcm = pcm[:target_len]
    return normalize_rms(pcm, -20.0)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--output-wav", required=True)
    ap.add_argument("--meta-out", required=True)
    ap.add_argument("--input", default="", help="Optional custom speech WAV/audio file")
    args = ap.parse_args()

    chirp = make_chirp()
    n_start_sil = int(round(START_SILENCE_S * SAMPLE_RATE))
    n_post_start = int(round(POST_START_CHIRP_SILENCE_S * SAMPLE_RATE))
    n_speech = int(round(SPEECH_DURATION_S * SAMPLE_RATE))
    n_pre_end = int(round(PRE_END_CHIRP_SILENCE_S * SAMPLE_RATE))
    n_end_sil = int(round(END_SILENCE_S * SAMPLE_RATE))

    if args.input:
        speech = load_custom_speech(args.input, n_speech)
        rel_sentences: list[dict] = []
    else:
        speech, rel_sentences = synthesize_speech(n_speech)
    segments = [
        np.zeros(n_start_sil, dtype=np.float32),
        chirp,
        np.zeros(n_post_start, dtype=np.float32),
        speech,
        np.zeros(n_pre_end, dtype=np.float32),
        chirp,
        np.zeros(n_end_sil, dtype=np.float32),
    ]
    full = np.concatenate(segments)
    write_wav_i16(args.output_wav, SAMPLE_RATE, full)

    start_chirp_idx = n_start_sil
    speech_start_idx = start_chirp_idx + chirp.size + n_post_start
    speech_end_idx = speech_start_idx + n_speech
    end_chirp_idx = speech_end_idx + n_pre_end

    abs_sentences = [
        {
            "index": s["index"],
            "start_idx": int(speech_start_idx + s["start_idx"]),
            "end_idx": int(speech_start_idx + s["end_idx"]),
            "text": s["text"],
        }
        for s in rel_sentences
    ]

    meta = {
        "sample_rate": SAMPLE_RATE,
        "total_samples": int(full.size),
        "duration_s": round(full.size / SAMPLE_RATE, 3),
        "start_chirp_idx": int(start_chirp_idx),
        "end_chirp_idx": int(end_chirp_idx),
        "chirp_len": int(chirp.size),
        "speech_start_idx": int(speech_start_idx),
        "speech_end_idx": int(speech_end_idx),
        "sentences": abs_sentences,
        "ref_wav_sha256": sha256_file(args.output_wav),
        "source": args.input if args.input else "espeak-ng:varied-en",
    }
    with open(args.meta_out, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)


if __name__ == "__main__":
    main()
