import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  decodeCustomEvent,
  decodeFlow,
  decodeUvarint,
  encodeCustomEventFrame,
  encodeCustomEventPayload,
  encodeFlow,
  encodeUvarint,
  encodeVarintFrame,
  splitWireFragments,
  validateCustomEvent,
  VarintFrameReader,
  WireFragmentAssembler,
} from "../src/wire.ts";
import {
  FLOW_EPHEMERAL,
  FLOW_RTCP,
  FLOW_RTP,
  FLOW_STATS,
  FRAME_CLIENT_EVENT,
  FRAME_FRAGMENT,
  FRAME_SERVER_EVENT,
  MAX_CUSTOM_EVENT_DATA,
  MAX_CUSTOM_EVENT_NAME,
  MAX_INFLIGHT_FRAGMENT_BYTES,
  MAX_TUNNEL_FRAGMENT_PAYLOAD,
  MAX_UNRELIABLE_CUSTOM_EVENT_DATA,
} from "../src/types.ts";

describe("wire framing", () => {
  it("encodes and decodes LEB128 varints and rejects overflow", () => {
    for (const v of [0n, 1n, 127n, 128n, 16383n, 16384n, 65536n, 0xffff_ffffn, (1n << 64n) - 1n]) {
      const enc = encodeUvarint(v);
      const dec = decodeUvarint(enc);
      assert.deepEqual(dec, { kind: "complete", value: v, consumed: enc.length });
    }
    assert.deepEqual(decodeUvarint(new Uint8Array([0x80])), { kind: "incomplete" });
    assert.deepEqual(
      decodeUvarint(new Uint8Array([0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02])),
      { kind: "overflow" },
    );
  });

  it("reassembles varint frames across arbitrary chunk splits", () => {
    const f1 = new Uint8Array([0x10, 1, 2, 3, 4, 5]);
    const f2 = new Uint8Array(300).fill(0xab);
    f2[0] = 0x21;
    const f3 = new Uint8Array([0x24]);
    const stream = new Uint8Array([
      ...encodeVarintFrame(f1),
      ...encodeVarintFrame(f2),
      ...encodeVarintFrame(f3),
    ]);
    const reader = new VarintFrameReader();
    const got: Uint8Array[] = [];
    // Deterministic pseudo-random split sizes 1..7.
    let seed = 0x1357_9bdf;
    let off = 0;
    while (off < stream.length) {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      const step = 1 + (seed % 7);
      reader.push(stream.subarray(off, Math.min(stream.length, off + step)));
      off += step;
      while (true) {
        const frame = reader.nextFrame();
        if (!frame) break;
        got.push(frame);
      }
    }
    assert.equal(got.length, 3);
    assert.deepEqual(got[0], f1);
    assert.deepEqual(got[1], f2);
    assert.deepEqual(got[2], f3);
  });

  it("enforces strict canonical 1-byte flow IDs 0x00..0x03", () => {
    for (const id of [FLOW_RTP, FLOW_RTCP, FLOW_STATS, FLOW_EPHEMERAL]) {
      const enc = encodeFlow(id, new Uint8Array([1, 2, 3]));
      const dec = decodeFlow(enc);
      assert.equal(dec.flowId, id);
      assert.deepEqual(dec.payload, new Uint8Array([1, 2, 3]));
    }
    // Reject non-canonical multi-byte varint 0x40 0x00 and unregistered flow IDs 0x04..0xff.
    assert.throws(() => decodeFlow(new Uint8Array([0x40, 0x00, 0x01])));
    for (let id = 4; id <= 255; id++) {
      assert.throws(() => decodeFlow(new Uint8Array([id, 0x01])));
    }
    assert.throws(() => encodeFlow(4, new Uint8Array([1])));
    assert.throws(() => decodeFlow(new Uint8Array([0])));
  });

  it("validates and roundtrips CustomEvent binary encoding", () => {
    const data = new TextEncoder().encode('{"hello":"world"}');
    assert.equal(validateCustomEvent("chat.message", data, true), true);
    assert.equal(validateCustomEvent("", data, true), false);
    assert.equal(validateCustomEvent("bad\0name", data, true), false);
    assert.equal(validateCustomEvent("a".repeat(MAX_CUSTOM_EVENT_NAME + 1), data, true), false);
    assert.equal(
      validateCustomEvent("x", new Uint8Array(MAX_UNRELIABLE_CUSTOM_EVENT_DATA + 1), false),
      false,
    );
    assert.equal(validateCustomEvent("x", new Uint8Array(MAX_CUSTOM_EVENT_DATA + 1), true), false);

    const payload = encodeCustomEventPayload("chat.message", data, true);
    const decoded = decodeCustomEvent(payload, true);
    assert.equal(decoded.name, "chat.message");
    assert.deepEqual(decoded.data, data);

    const frame = encodeCustomEventFrame(FRAME_CLIENT_EVENT, "ev.emoji.🔥", data);
    assert.equal(frame[0], FRAME_CLIENT_EVENT);
    assert.equal(decodeCustomEvent(frame.subarray(1), true).name, "ev.emoji.🔥");

    assert.throws(() => decodeCustomEvent(new Uint8Array([3, 0x61, 0x00, 0x62]), true));
    assert.throws(() => decodeCustomEvent(new Uint8Array([2, 0xff, 0xfe]), true));
  });

  it("splits and reassembles interleaved 0x30 fragments with strict bounds", () => {
    const bigA = new Uint8Array(48 * 1024);
    const bigB = new Uint8Array(12 * 1024);
    for (let i = 0; i < bigA.length; i++) bigA[i] = (i * 31 + 7) & 0xff;
    for (let i = 0; i < bigB.length; i++) bigB[i] = (i * 17 + 3) & 0xff;

    const rawA = encodeCustomEventFrame(FRAME_SERVER_EVENT, "large.a", bigA);
    const rawB = encodeCustomEventFrame(FRAME_SERVER_EVENT, "large.b", bigB);
    let seq = 0;
    const fragsA = splitWireFragments(rawA, () => ++seq, MAX_TUNNEL_FRAGMENT_PAYLOAD);
    const fragsB = splitWireFragments(rawB, () => ++seq, MAX_TUNNEL_FRAGMENT_PAYLOAD);

    const asm = new WireFragmentAssembler(MAX_CUSTOM_EVENT_DATA + 128, FRAME_SERVER_EVENT);
    let gotA: Uint8Array | undefined;
    let gotB: Uint8Array | undefined;
    for (let i = 0; i < Math.max(fragsA.length, fragsB.length); i++) {
      if (i < fragsA.length) {
        const res = asm.push(fragsA[i]!.subarray(1));
        if (res) gotA = res;
      }
      if (i < fragsB.length) {
        const res = asm.push(fragsB[i]!.subarray(1));
        if (res) gotB = res;
      }
    }
    assert.deepEqual(gotA, rawA);
    assert.deepEqual(gotB, rawB);

    // Reject nested 0x30, wrong frame type, out-of-order start, and >4 in-flight.
    const nested = new Uint8Array([0, 0, 0, 99, 0, 0, FRAME_FRAGMENT, 1, 2]);
    assert.throws(() => asm.push(nested));
    const wrongType = new Uint8Array([0, 0, 0, 98, 0, 0, FRAME_CLIENT_EVENT, 1, 2]);
    assert.throws(() => asm.push(wrongType));
    const ooo = new Uint8Array([0, 0, 0, 97, 1, 0, FRAME_SERVER_EVENT, 1]);
    assert.throws(() => asm.push(ooo));

    const capAsm = new WireFragmentAssembler(MAX_INFLIGHT_FRAGMENT_BYTES, FRAME_SERVER_EVENT);
    for (let id = 1; id <= 4; id++) {
      const f = new Uint8Array(7 + 16);
      new DataView(f.buffer).setUint32(0, id, false);
      f[4] = 0;
      f[5] = 1;
      f[6] = FRAME_SERVER_EVENT;
      assert.equal(capAsm.push(f), undefined);
    }
    const fifth = new Uint8Array(7 + 16);
    new DataView(fifth.buffer).setUint32(0, 5, false);
    fifth[4] = 0;
    fifth[5] = 1;
    fifth[6] = FRAME_SERVER_EVENT;
    assert.throws(() => capAsm.push(fifth));
  });
});
