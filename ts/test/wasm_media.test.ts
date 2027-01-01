import assert from "node:assert/strict";
import { test } from "node:test";

import {
  loadMediaWasm,
  PLAYOUT_FRAME,
  PLAYOUT_HOLD,
  PLAYOUT_SILENCE,
  TSM_COMPRESS,
  TSM_EXPAND,
} from "../src/wasm-media.ts";

test("media-web WASM jitter buffer reorders, recovers RED, handles DTX, and runs WSOLA TSM", async () => {
  const wasm = await loadMediaWasm();
  assert.ok(wasm, "embedded media-web WASM should load in Node 22+");

  const jb = wasm.createJitter({ minDelayMs: 40, maxDelayMs: 200, startDelayMs: 40, catchup: false });
  try {
    const p0 = new Uint8Array([0x10, 0x11, 0x12]);
    const p1 = new Uint8Array([0x20, 0x21, 0x22]);
    const p2 = new Uint8Array([0x30, 0x31, 0x32]);
    const dtx = new Uint8Array([0x01]);

    assert.equal(jb.push(1, 960, p0, 0), true);
    assert.equal(jb.push(3, 2880, p2, 40), true);
    assert.equal(jb.push(2, 1920, p1, 40, { kind: "redundant" }), true);
    assert.equal(jb.push(2, 1920, p1, 40, { kind: "redundant" }), false);
    assert.equal(jb.push(4, 3840, dtx, 60, { dtx: true }), true);

    const f0 = jb.pop(60, 0);
    assert.equal(f0.status, PLAYOUT_FRAME);
    assert.deepEqual(f0.payload, p0);

    const f1 = jb.pop(80, 0);
    assert.equal(f1.status, PLAYOUT_FRAME);
    assert.deepEqual(f1.payload, p1);

    const f2 = jb.pop(100, 0);
    assert.equal(f2.status, PLAYOUT_FRAME);
    assert.deepEqual(f2.payload, p2);

    const f3 = jb.pop(120, 0);
    assert.equal(f3.status, PLAYOUT_FRAME);
    assert.equal(f3.dtx, true);

    const sil = jb.pop(140, 0);
    assert.equal(sil.status, PLAYOUT_SILENCE);
    assert.equal(jb.stats().frames, 4);

    // WSOLA compress and expand on a clean 200 Hz sine wave (period 240 @ 48 kHz).
    const wave = new Float32Array(960);
    for (let i = 0; i < wave.length; i++) {
      wave[i] = Math.sin((i * 2 * Math.PI) / 240) * 0.25;
    }
    const compressed = jb.applyTsm(TSM_COMPRESS, wave, 240);
    assert.ok(compressed.length > 0 && compressed.length < wave.length);
    const expanded = jb.applyTsm(TSM_EXPAND, wave, 240);
    assert.ok(expanded.length > wave.length);
  } finally {
    jb.dispose();
    jb.dispose();
  }

  const catchup = wasm.createJitter({ minDelayMs: 40, maxDelayMs: 200, startDelayMs: 40, catchup: true });
  try {
    assert.equal(catchup.push(10, 9600, new Uint8Array(12).fill(7), 0), true);
    assert.equal(catchup.pop(60, 0).status, PLAYOUT_FRAME);
    assert.equal(catchup.pop(80, 0).status, PLAYOUT_HOLD);
  } finally {
    catchup.dispose();
  }
});

test("media-web WASM level tracker honors RFC 6464 ext hold and falls back to PCM RMS", async () => {
  const wasm = await loadMediaWasm();
  assert.ok(wasm);

  const tracker = wasm.createLevelTracker();
  try {
    tracker.recordExt(15, true, 100);
    tracker.recordPcm(new Float32Array(960), 200);
    const extOut = tracker.flush(100);
    assert.ok(extOut);
    assert.ok(extOut.level > 0.2);

    const loud = new Float32Array(960).fill(0.3);
    tracker.recordPcm(loud, 1_000);
    const pcmOut = tracker.flush(100);
    assert.ok(pcmOut);
    assert.ok(pcmOut.level > 0.2);

    tracker.forceSilence();
    tracker.reset();
    assert.equal(tracker.flush(100), null);
  } finally {
    tracker.dispose();
    tracker.dispose();
  }
});
