#!/usr/bin/env python3
"""End-to-end runner for bench/audio-integrity."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import time
import urllib.request
import wave
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

SR = 48_000
HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parent.parent


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def generate_speech_wav(path: Path) -> str:
    """Generate a 16 s mono 48 kHz speech WAV; returns source ('espeak-ng' or 'synthetic')."""
    if shutil.which("espeak-ng") and shutil.which("ffmpeg"):
        gen_script = REPO_ROOT / "bench" / "webrtc-compare" / "generate_ref.py"
        if gen_script.exists():
            tmp_dir = path.parent / "_ref_tmp"
            tmp_dir.mkdir(parents=True, exist_ok=True)
            ref_wav = tmp_dir / "ref.wav"
            ref_meta = tmp_dir / "ref_meta.json"
            subprocess.run(
                [
                    sys.executable,
                    str(gen_script),
                    "--output-wav",
                    str(ref_wav),
                    "--meta-out",
                    str(ref_meta),
                ],
                check=True,
            )
            meta = json.loads(ref_meta.read_text(encoding="utf-8"))
            with wave.open(str(ref_wav), "rb") as w:
                raw = w.readframes(w.getnframes())
            pcm = np.frombuffer(raw, dtype=np.int16)
            trimmed = pcm[meta["speech_start_idx"] : meta["speech_end_idx"]]
            with wave.open(str(path), "wb") as w:
                w.setnchannels(1)
                w.setsampwidth(2)
                w.setframerate(SR)
                w.writeframes(trimmed.tobytes())
            shutil.rmtree(tmp_dir, ignore_errors=True)
            return "espeak-ng"

    # Deterministic 16 s continuous voiced/unvoiced speech-like fallback with no intra-phrase zero troughs.
    rng = np.random.default_rng(2026)
    dur_s = 16.0
    n = int(dur_s * SR)
    t = np.arange(n, dtype=np.float64) / SR
    out = np.zeros(n, dtype=np.float64)
    phrases = [(0.2, 5.5, 155.0), (5.9, 11.6, 195.0), (12.0, 15.8, 142.0)]
    for t0, t1, f0_base in phrases:
        a = int(t0 * SR)
        b = int(t1 * SR)
        tp = t[a:b] - t0
        syl = 0.45 + 0.55 * (0.5 + 0.5 * np.sin(2.0 * np.pi * 3.4 * tp)) ** 0.8
        f0 = f0_base + 22.0 * np.sin(2.0 * np.pi * 0.7 * tp)
        phase = 2.0 * np.pi * np.cumsum(f0) / SR
        voiced = sum((0.45 / h) * np.sin(h * phase) for h in range(1, 8))
        noise = rng.standard_normal(b - a) * 0.04
        seg = syl * (voiced + noise)
        fade = int(0.03 * SR)
        seg[:fade] *= np.linspace(0.0, 1.0, fade)
        seg[-fade:] *= np.linspace(1.0, 0.0, fade)
        out[a:b] = seg
    peak = float(np.max(np.abs(out))) + 1e-12
    out = out * (0.65 / peak)
    pcm = (np.clip(out, -1.0, 1.0) * 32767.0).astype(np.int16)
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(SR)
        w.writeframes(pcm.tobytes())
    return "synthetic"


def wait_for_ca(url: str, dst: Path, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_err = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                data = resp.read()
                if data:
                    pem = (
                        data.decode("utf-8")
                        if b"BEGIN CERTIFICATE" in data
                        else ssl.DER_cert_to_PEM_cert(data)
                    )
                    dst.write_text(pem, encoding="utf-8")
                    return
        except Exception as exc:
            last_err = exc
            time.sleep(0.1)
    raise RuntimeError(f"SFU CA endpoint did not become ready at {url}: {last_err}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default="")
    ap.add_argument("--only", default="")
    ap.add_argument("--speech-wav", default="")
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()

    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = Path(args.out_dir) if args.out_dir else HERE / "out" / ts
    out_dir.mkdir(parents=True, exist_ok=True)
    wav_dir = out_dir / "wavs"
    wav_dir.mkdir(parents=True, exist_ok=True)

    sfu_bin = out_dir / "showcase-sfu"
    subprocess.run(
        ["go", "build", "-o", str(sfu_bin), "."],
        cwd=REPO_ROOT / "examples" / "showcase" / "sfu",
        check=True,
    )
    subprocess.run(
        ["cargo", "build", "--release", "--manifest-path", str(HERE / "Cargo.toml")],
        check=True,
    )
    probe_bin = HERE / "target" / "release" / "audio-integrity-probe"

    if args.speech_wav:
        speech_wav = Path(args.speech_wav)
        speech_source = "custom"
    else:
        speech_wav = out_dir / "clean_speech.wav"
        speech_source = generate_speech_wav(speech_wav)

    sfu_a_port = free_port()
    sfu_b_port = free_port()
    ctrl_port = free_port()
    ca_pem = out_dir / "ca.pem"
    sfu_log = out_dir / "sfu.log"
    summary_json = out_dir / "summary.json"
    report_json = out_dir / "report.json"
    report_md = out_dir / "report.md"

    with sfu_log.open("w", encoding="utf-8") as log_fp:
        sfu_proc = subprocess.Popen(
            [
                str(sfu_bin),
                "-no-aria",
                "-sfu-a",
                f"127.0.0.1:{sfu_a_port}",
                "-sfu-b",
                f"127.0.0.1:{sfu_b_port}",
                "-sfu-c",
                "",
                "-control",
                f"127.0.0.1:{ctrl_port}",
                "-call-cid",
                "default:audio-integrity",
            ],
            stdout=log_fp,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_for_ca(f"http://127.0.0.1:{ctrl_port}/ca.der", ca_pem)
            cmd = [
                str(probe_bin),
                "--sfu-addr",
                f"127.0.0.1:{sfu_a_port}",
                "--ctrl-addr",
                f"127.0.0.1:{ctrl_port}",
                "--call-cid",
                "default:audio-integrity",
                "--ca-pem",
                str(ca_pem),
                "--speech-wav",
                str(speech_wav),
                "--speech-source",
                speech_source,
                "--wav-dir",
                str(wav_dir),
                "--out-json",
                str(summary_json),
            ]
            if args.only:
                cmd.extend(["--only", args.only])
            subprocess.run(cmd, check=True)
        finally:
            sfu_proc.terminate()
            try:
                sfu_proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                sfu_proc.kill()
                sfu_proc.wait(timeout=5.0)
            if sfu_bin.exists():
                sfu_bin.unlink(missing_ok=True)

    analyze_cmd = [
        sys.executable,
        str(HERE / "analyze.py"),
        "--wav-dir",
        str(wav_dir),
        "--summary",
        str(summary_json),
        "--speech-wav",
        str(speech_wav),
        "--out-json",
        str(report_json),
        "--out-md",
        str(report_md),
    ]
    if args.check:
        analyze_cmd.append("--check")
    env = os.environ.copy()
    env.setdefault("PYTHONUNBUFFERED", "1")
    subprocess.run(analyze_cmd, check=True, env=env)


if __name__ == "__main__":
    main()
