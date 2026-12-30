#!/usr/bin/env python3
"""Word error rate of the recordings in one or more webrtc-compare output directories.

    uv run --no-project --with numpy --with scipy --with faster-whisper \\
        python3 bench/webrtc-compare/wer.py OUT_DIR...
"""

import json
import re
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
import scipy.signal
from faster_whisper import WhisperModel
from scipy.io import wavfile


def words(text: str) -> list[str]:
    text = re.sub(r"[^a-z0-9' ]", " ", text.lower().replace("-", " "))
    return text.split()


def word_errors(ref: list[str], hyp: list[str]) -> int:
    row = list(range(len(hyp) + 1))
    for i, r in enumerate(ref, 1):
        diag, row[0] = row[0], i
        for j, h in enumerate(hyp, 1):
            diag, row[j] = row[j], min(row[j] + 1, row[j - 1] + 1, diag + (r != h))
    return row[-1]


def main() -> None:
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    model = WhisperModel("small.en", device="cpu", compute_type="int8")

    def transcribe(path: Path) -> list[str]:
        rate, pcm = wavfile.read(path)
        if pcm.dtype == np.int16:
            samples = pcm.astype(np.float64) / 32768.0
        elif pcm.dtype == np.int32:
            samples = pcm.astype(np.float64) / 2147483648.0
        elif pcm.dtype == np.uint8:
            samples = (pcm.astype(np.float64) - 128.0) / 128.0
        else:
            samples = pcm.astype(np.float64)
        if samples.ndim > 1:
            samples = samples.mean(axis=1)
        mono = scipy.signal.resample_poly(samples, 16_000, rate).astype(np.float32)
        segments, _ = model.transcribe(mono, language="en", condition_on_previous_text=False)
        return words(" ".join(s.text for s in segments))

    for out_dir in map(Path, sys.argv[1:]):
        ref = transcribe(out_dir / "ref.wav")
        rows: dict[tuple[str, str], list[int]] = defaultdict(list)
        for r in json.loads((out_dir / "results.json").read_text())["results"]:
            if r["status"] == "ok":
                wav = out_dir / Path(r["out_wav"]).name
                rows[r["scenario"], r["stack"]].append(word_errors(ref, transcribe(wav)))
        print(f"\n{out_dir} ({len(ref)} words per run)\n\n| Scenario | Stack | WER % | Errors per run |\n|---|---|---:|---|")
        for (scenario, stack), errs in rows.items():
            denom = len(ref) * len(errs)
            wer_str = f"{100.0 * sum(errs) / denom:.1f}" if denom > 0 else "n/a"
            print(f"| `{scenario}` | `{stack}` | {wer_str} | {', '.join(map(str, errs))} |")


if __name__ == "__main__":
    main()
