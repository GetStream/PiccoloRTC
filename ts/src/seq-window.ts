/** The newest RTP sequence number seen, and a bitmap of the 64 up to it (two u32s, so no BigInt). */
export interface SeqWindow {
  maxSeq: number;
  hi: number;
  lo: number;
}

/** Farther than this from the newest sequence number means the sender restarted. */
const RESTART_DISTANCE = 3000;

export function newSeqWindow(seq: number): SeqWindow {
  return { maxSeq: seq & 0xffff, hi: 0, lo: 1 };
}

/**
 * Record `seq`. Returns `undefined` for a duplicate or a packet older than the window, else the
 * change in missing packets: `n` skipped over, `-1` for a late arrival, `0` otherwise.
 */
export function recordSeq(st: SeqWindow, seq: number): number | undefined {
  const s = seq & 0xffff;
  let diff = (s - st.maxSeq) & 0xffff;
  if (diff >= 0x8000) diff -= 0x10000;
  if (Math.abs(diff) > RESTART_DISTANCE) {
    st.maxSeq = s;
    st.hi = 0;
    st.lo = 1;
    return 0;
  }
  if (diff > 0) {
    if (diff >= 64) {
      st.hi = 0;
      st.lo = 1;
    } else if (diff >= 32) {
      st.hi = (st.lo << (diff - 32)) >>> 0;
      st.lo = 1;
    } else {
      st.hi = ((st.hi << diff) | (st.lo >>> (32 - diff))) >>> 0;
      st.lo = ((st.lo << diff) | 1) >>> 0;
    }
    st.maxSeq = s;
    return diff - 1;
  }
  const ago = -diff;
  if (ago >= 64) return undefined;
  const word = ago >= 32 ? "hi" : "lo";
  const bit = (1 << (ago & 31)) >>> 0;
  if ((st[word] & bit) !== 0) return undefined;
  st[word] = (st[word] | bit) >>> 0;
  return -1;
}
