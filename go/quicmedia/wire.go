// Package quicmedia implements the codec-agnostic, datagram-only QUIC media
// and QST1 stats multiplexer shared with QCS1 signaling on one QUIC connection.
package quicmedia

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go/quicvarint"
)

const (
	// Flow IDs multiplexed on QUIC DATAGRAM frames (`varint flow_id | payload`).
	FlowRTP       = 0
	FlowRTCP      = 1
	FlowStats     = 2
	FlowEphemeral = 3 // Unreliable, drop-oldest ephemeral frames (e.g., unreliable CustomEvent).
	maxFlowID     = FlowEphemeral

	MinRTP             = 12
	MaxRTPDatagram     = 1400
	DefaultPayloadType = 111
	REDPayloadType     = 63
	RTXPayloadType     = 112
	DefaultOpusFmtp    = "minptime=10;useinbandfec=1"

	StatsVersion        = 1
	StatsFlagFinal      = 1 << 0
	StatsFlagHasExt     = 1 << 1
	StatsExtAudioHealth = 1
	MaxStatsTracks      = 16
	MaxStatsFrame       = 600
)

var (
	ErrTooLong      = errors.New("quicmedia: frame exceeds limit")
	ErrTruncated    = errors.New("quicmedia: truncated")
	ErrInvalidStats = errors.New("quicmedia: invalid stats frame")
	ErrInvalidFlow  = errors.New("quicmedia: invalid flow id")
)

// IsRTCP implements RFC 5761 RTP/RTCP demultiplexing.
func IsRTCP(p []byte) bool { return len(p) >= 2 && p[1] >= 192 && p[1] <= 223 }

func parseRED(red []byte) ([]byte, int, bool) {
	if len(red) <= MinRTP || len(red) > MaxRTPDatagram {
		return nil, 0, false
	}
	body, ok := RTPPayload(red)
	if !ok {
		return nil, 0, false
	}
	const maxRedundantBlocks = 3
	n := 0
	for 4*n < len(body) && body[4*n]&0x80 != 0 {
		n++
		if n > maxRedundantBlocks {
			return nil, 0, false
		}
	}
	checkAt := 4*n + 1
	if checkAt > len(body) {
		return nil, 0, false
	}
	var prevOffset uint32
	for i := range n {
		h := binary.BigEndian.Uint32(body[4*i:])
		offset := (h >> 10) & 0x3fff
		size := int(h & 0x3ff)
		if offset == 0 || (i > 0 && offset >= prevOffset) {
			return nil, 0, false
		}
		if size == 0 || size >= len(body)-checkAt {
			return nil, 0, false
		}
		prevOffset = offset
		checkAt += size
	}
	if checkAt >= len(body) {
		return nil, 0, false
	}
	return body, n, true
}

// ValidRED reports whether red is a valid RFC 2198 RED RTP packet with at most
// 3 redundant blocks, non-zero redundant block lengths, and a non-empty primary
// payload. Handles arbitrary negotiated RED payload types, CSRCs, extensions,
// and padding. Zero allocations.
func ValidRED(red []byte) bool {
	_, _, ok := parseRED(red)
	return ok
}

// SplitRED returns the RTP packets of an RFC 2198 RED packet, oldest first.
// When pt != 0, every embedded block payload type must match pt (0..127);
// when pt == 0, each block preserves its embedded payload type.
// Returns nil if red is malformed or any embedded payload type fails validation.
func SplitRED(red []byte, pt uint8) [][]byte {
	return SplitREDInto(nil, nil, red, pt)
}

// SplitREDInto splits an RFC 2198 RED packet into clean RTP v2 packets oldest-first,
// writing packet bytes into scratch and packet slices into out[:0].
// Zero heap allocations when cap(scratch) and cap(out) are sufficient.
// When pt != 0, every embedded block payload type must match pt (0..127);
// when pt == 0, each block preserves its embedded payload type.
// Returns nil if red is malformed or any embedded payload type fails validation.
func SplitREDInto(scratch []byte, out [][]byte, red []byte, pt uint8) [][]byte {
	if pt > 0x7f {
		return nil
	}
	body, n, ok := parseRED(red)
	if !ok {
		return nil
	}
	if pt != 0 {
		for i := range n {
			if body[4*i]&0x7f != pt {
				return nil
			}
		}
		if body[4*n]&0x7f != pt {
			return nil
		}
	}
	at := 4*n + 1
	needed := (n + 1) * MinRTP
	scan := at
	for i := range n {
		size := int(binary.BigEndian.Uint32(body[4*i:]) & 0x3ff)
		needed += size
		scan += size
	}
	needed += len(body) - scan
	if cap(scratch) < needed {
		scratch = make([]byte, needed)
	} else {
		scratch = scratch[:needed]
	}
	if cap(out) < n+1 {
		out = make([][]byte, 0, n+1)
	} else {
		out = out[:0]
	}
	baseSeq := binary.BigEndian.Uint16(red[2:])
	baseTS := binary.BigEndian.Uint32(red[4:])
	pos := 0
	block := func(marker uint8, blockPT uint8, back uint16, offset uint32, data []byte) {
		end := pos + MinRTP + len(data)
		p := scratch[pos:end:end] // capped, so appending to one packet cannot reach the next
		pos = end
		copy(p, red[:MinRTP])
		p[0] = 0x80 // clean RTP v2 header without dangling P/X/CC bits
		p[1] = marker | blockPT
		binary.BigEndian.PutUint16(p[2:], baseSeq-back)
		binary.BigEndian.PutUint32(p[4:], baseTS-offset)
		copy(p[MinRTP:], data)
		out = append(out, p)
	}
	for i := range n {
		h := binary.BigEndian.Uint32(body[4*i:])
		size := int(h & 0x3ff)
		blockPT := body[4*i] & 0x7f
		block(0, blockPT, uint16(n-i), h>>10&0x3fff, body[at:at+size])
		at += size
	}
	block(red[1]&0x80, body[4*n]&0x7f, 0, 0, body[at:])
	return out
}

// ForEachREDBlock validates an RFC 2198 RED packet and invokes fn for each
// embedded block oldest-first with zero heap allocations.
// When pt != 0, every embedded block payload type must match pt (0..127).
// Returns false if red is malformed, pt > 0x7f, or any block PT fails validation.
func ForEachREDBlock(
	red []byte,
	pt uint8,
	fn func(seq uint16, ts uint32, marker bool, payload []byte, isRecovered bool),
) bool {
	if pt > 0x7f {
		return false
	}
	body, n, ok := parseRED(red)
	if !ok {
		return false
	}
	if pt != 0 {
		for i := range n {
			if body[4*i]&0x7f != pt {
				return false
			}
		}
		if body[4*n]&0x7f != pt {
			return false
		}
	}
	baseSeq := binary.BigEndian.Uint16(red[2:])
	baseTS := binary.BigEndian.Uint32(red[4:])
	at := 4*n + 1
	for i := range n {
		h := binary.BigEndian.Uint32(body[4*i:])
		size := int(h & 0x3ff)
		if fn != nil {
			fn(baseSeq-uint16(n-i), baseTS-(h>>10&0x3fff), false, body[at:at+size], true)
		}
		at += size
	}
	if fn != nil {
		fn(baseSeq, baseTS, red[1]&0x80 != 0, body[at:], false)
	}
	return true
}

// PackREDInto encodes currPayload with one redundant previous frame using RFC 2198
// RED into dst (zero-alloc when cap(dst) is sufficient). Returns (nil, false) when
// inputs violate RFC 2198 14-bit timestamp offset (< 16384), 10-bit length (1..1023),
// non-empty primary, valid 7-bit PTs, or MaxRTPDatagram.
func PackREDInto(
	dst []byte,
	redPT, primaryPT uint8,
	marker bool,
	seq uint16,
	ts, ssrc, prevTS uint32,
	prevPayload, currPayload []byte,
) ([]byte, bool) {
	prev := [1]REDBlock{{TS: prevTS, Payload: prevPayload}}
	return PackREDMultiInto(dst, redPT, primaryPT, marker, seq, ts, ssrc, prev[:], currPayload)
}

// REDBlock holds one previous primary frame for PackREDMultiInto.
type REDBlock struct {
	TS      uint32
	Payload []byte
}

// PackREDMultiInto encodes currPayload with up to 3 consecutive redundant previous frames
// (ordered oldest-first: n-k .. n-1) using RFC 2198 RED into dst (zero-alloc when cap(dst)
// is sufficient). Drops any oldest prefix that violates RFC 2198 14-bit timestamp offset
// (< 16384), 10-bit length (1..1023), or MaxRTPDatagram.
func PackREDMultiInto(
	dst []byte,
	redPT, primaryPT uint8,
	marker bool,
	seq uint16,
	ts, ssrc uint32,
	prev []REDBlock,
	currPayload []byte,
) ([]byte, bool) {
	return PackREDMultiIntoCap(dst, redPT, primaryPT, marker, seq, ts, ssrc, prev, currPayload, MaxRTPDatagram)
}

// PackREDMultiIntoCap is like PackREDMultiInto but caps the encoded packet length
// to maxBytes (clamped to MaxRTPDatagram when <= 0 or > MaxRTPDatagram), shedding
// oldest redundant blocks until the packet fits or returning (nil, false).
func PackREDMultiIntoCap(
	dst []byte,
	redPT, primaryPT uint8,
	marker bool,
	seq uint16,
	ts, ssrc uint32,
	prev []REDBlock,
	currPayload []byte,
	maxBytes int,
) ([]byte, bool) {
	if redPT > 0x7f || primaryPT > 0x7f || len(currPayload) == 0 {
		return nil, false
	}
	if maxBytes <= 0 || maxBytes > MaxRTPDatagram {
		maxBytes = MaxRTPDatagram
	}
	const maxRedundant = 3
	minIdx := 0
	if len(prev) > maxRedundant {
		minIdx = len(prev) - maxRedundant
	}
	chosenStart := len(prev)
	var prevOffset uint32
	for i := len(prev) - 1; i >= minIdx; i-- {
		offset := ts - prev[i].TS
		if len(prev[i].Payload) == 0 || len(prev[i].Payload) > 1023 || offset == 0 || offset >= 16384 {
			break
		}
		if chosenStart < len(prev) && offset <= prevOffset {
			break
		}
		chosenStart = i
		prevOffset = offset
	}
	chosen := prev[chosenStart:]
	var total int
	for {
		if len(chosen) == 0 {
			return nil, false
		}
		dataLen := 0
		for _, b := range chosen {
			dataLen += len(b.Payload)
		}
		total = MinRTP + 4*len(chosen) + 1 + dataLen + len(currPayload)
		if total <= maxBytes {
			break
		}
		chosen = chosen[1:]
	}
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	dst[0] = 0x80
	if marker {
		dst[1] = 0x80 | redPT
	} else {
		dst[1] = redPT
	}
	binary.BigEndian.PutUint16(dst[2:4], seq)
	binary.BigEndian.PutUint32(dst[4:8], ts)
	binary.BigEndian.PutUint32(dst[8:12], ssrc)
	pos := MinRTP
	for _, b := range chosen {
		offset := ts - b.TS
		hdr := (uint32(0x80|primaryPT) << 24) | ((offset & 0x3fff) << 10) | uint32(len(b.Payload)&0x3ff)
		binary.BigEndian.PutUint32(dst[pos:pos+4], hdr)
		pos += 4
	}
	dst[pos] = primaryPT
	pos++
	for _, b := range chosen {
		pos += copy(dst[pos:], b.Payload)
	}
	copy(dst[pos:], currPayload)
	return dst, true
}

// PackRTXInto encodes an RFC 4588 RTX packet ([RTP hdr][2B BE OSN][origPayload])
// into dst (zero-alloc when cap(dst) is sufficient).
func PackRTXInto(
	dst []byte,
	rtxPT uint8,
	marker bool,
	rtxSeq uint16,
	ts, rtxSSRC uint32,
	origSeq uint16,
	origPayload []byte,
) ([]byte, bool) {
	if rtxPT > 0x7f || len(origPayload) == 0 {
		return nil, false
	}
	total := MinRTP + 2 + len(origPayload)
	if total > MaxRTPDatagram {
		return nil, false
	}
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	dst[0] = 0x80
	if marker {
		dst[1] = 0x80 | rtxPT
	} else {
		dst[1] = rtxPT
	}
	binary.BigEndian.PutUint16(dst[2:4], rtxSeq)
	binary.BigEndian.PutUint32(dst[4:8], ts)
	binary.BigEndian.PutUint32(dst[8:12], rtxSSRC)
	binary.BigEndian.PutUint16(dst[MinRTP:MinRTP+2], origSeq)
	copy(dst[MinRTP+2:], origPayload)
	return dst, true
}

// UnpackRTXInto validates an RFC 4588 RTX packet (RTP v2 header and payload > 2 bytes),
// extracts the 2-byte big-endian OSN, and rebuilds a clean primary RTP v2 packet into dst.
func UnpackRTXInto(dst, pkt []byte, primarySSRC uint32, primaryPT uint8) ([]byte, uint16, bool) {
	if primaryPT > 0x7f {
		return nil, 0, false
	}
	body, ok := RTPPayload(pkt)
	if !ok || len(body) <= 2 {
		return nil, 0, false
	}
	origSeq := binary.BigEndian.Uint16(body[:2])
	origPayload := body[2:]
	total := MinRTP + len(origPayload)
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	dst[0] = 0x80
	dst[1] = (pkt[1] & 0x80) | primaryPT
	binary.BigEndian.PutUint16(dst[2:4], origSeq)
	copy(dst[4:8], pkt[4:8])
	binary.BigEndian.PutUint32(dst[8:12], primarySSRC)
	copy(dst[MinRTP:], origPayload)
	return dst, origSeq, true
}

const rtxHistorySize = 64

type rtxEntry struct {
	occupied  bool
	nacked    bool
	hasRTX    bool
	lastRTXMs uint64
	seq       uint16
	ts        uint32
	marker    bool
	length    int
	payload   [MaxRTPDatagram]byte
}

// RTXHistory is a fixed 64-slot ring buffer storing plain primary RTP payloads
// for RFC 4588 RTX retransmission. Zero heap allocations on Store/Lookup.
type RTXHistory struct {
	slots [rtxHistorySize]rtxEntry
}

// Store saves a plain primary payload into the ring keyed by seq.
func (h *RTXHistory) Store(seq uint16, ts uint32, marker bool, payload []byte) {
	if len(payload) == 0 || len(payload) > MaxRTPDatagram {
		return
	}
	e := &h.slots[seq&(rtxHistorySize-1)]
	e.occupied = true
	e.nacked = false
	e.hasRTX = false
	e.lastRTXMs = 0
	e.seq = seq
	e.ts = ts
	e.marker = marker
	e.length = copy(e.payload[:], payload)
}

// MarkNACKed marks a retained sequence as NACKed, returning true only the first
// time it is reported so repeated or multi-subscriber NACKs do not inflate RED.
func (h *RTXHistory) MarkNACKed(seq uint16) bool {
	e := &h.slots[seq&(rtxHistorySize-1)]
	if e.occupied && e.seq == seq && !e.nacked {
		e.nacked = true
		return true
	}
	return false
}

// Lookup returns the cached primary payload for seq, or ok=false if absent or overwritten.
func (h *RTXHistory) Lookup(seq uint16) (ts uint32, marker bool, payload []byte, ok bool) {
	e := &h.slots[seq&(rtxHistorySize-1)]
	if !e.occupied || e.seq != seq {
		return 0, false, nil, false
	}
	return e.ts, e.marker, e.payload[:e.length], true
}

// LookupForRTX returns the cached primary payload for seq when present and not
// retransmitted within cooldownMs of nowMs, recording nowMs when allowed.
func (h *RTXHistory) LookupForRTX(seq uint16, nowMs, cooldownMs uint64) (ts uint32, marker bool, payload []byte, ok bool) {
	e := &h.slots[seq&(rtxHistorySize-1)]
	if !e.occupied || e.seq != seq {
		return 0, false, nil, false
	}
	if e.hasRTX && nowMs >= e.lastRTXMs && nowMs-e.lastRTXMs < cooldownMs {
		return 0, false, nil, false
	}
	e.hasRTX = true
	e.lastRTXMs = nowMs
	return e.ts, e.marker, e.payload[:e.length], true
}

// Reset clears all stored entries.
func (h *RTXHistory) Reset() {
	for i := range h.slots {
		h.slots[i].occupied = false
		h.slots[i].nacked = false
		h.slots[i].hasRTX = false
		h.slots[i].lastRTXMs = 0
	}
}

const (
	// DefaultNackWindow bounds tracked missing sequence numbers per stream.
	DefaultNackWindow = 64
	// DefaultNackMaxPerBurst caps sequence numbers emitted in one Generic NACK.
	DefaultNackMaxPerBurst = 16
	// DefaultNackMinInterval rate-limits consecutive Generic NACK bursts.
	DefaultNackMinInterval = 20 * time.Millisecond
	// defaultNackSeqRetryInterval rate-limits retransmissions requested per sequence number.
	defaultNackSeqRetryInterval = 40 * time.Millisecond
	// DefaultNackMaxRetries caps retransmissions requested per sequence number.
	DefaultNackMaxRetries = 3
)

type nackSlot struct {
	active   bool
	seq      uint16
	retries  uint8
	lastSent time.Time
}

// NackTracker detects bounded RTP sequence gaps and emits rate-limited lists of
// up to DefaultNackMaxPerBurst missing primary sequence numbers with zero heap
// allocations.
type NackTracker struct {
	initialized bool
	maxSeq      uint16
	slots       [DefaultNackWindow]nackSlot
	lastSent    time.Time
	minInterval time.Duration
	maxRetries  uint8
}

func (t *NackTracker) interval() time.Duration {
	if t.minInterval > 0 {
		return t.minInterval
	}
	return DefaultNackMinInterval
}

func (t *NackTracker) seqRetryInterval() time.Duration {
	if t.minInterval > 0 {
		return t.minInterval
	}
	return defaultNackSeqRetryInterval
}

func (t *NackTracker) retriesLimit() uint8 {
	if t.maxRetries > 0 {
		return t.maxRetries
	}
	return DefaultNackMaxRetries
}

// RecordInto records a received primary sequence number and appends any missing
// sequence numbers due for a Generic NACK burst to dst.
func (t *NackTracker) RecordInto(dst []uint16, seq uint16, now time.Time) []uint16 {
	t.Record(seq)
	return t.CollectInto(dst, now)
}

// Record updates gap-tracking state for a received primary sequence number
// without emitting NACKs.
func (t *NackTracker) Record(seq uint16) {
	diff := int16(seq - t.maxSeq)
	if !t.initialized || diff > 3000 || diff < -3000 {
		t.Reset()
		t.initialized = true
		t.maxSeq = seq
		return
	}
	if diff > 0 {
		if diff > 1 {
			missing := min(uint16(diff-1), DefaultNackWindow-1)
			start := seq - missing
			for i := range missing {
				m := start + i
				slot := &t.slots[m&(DefaultNackWindow-1)]
				if !slot.active || slot.seq != m {
					*slot = nackSlot{active: true, seq: m, retries: 0}
				}
			}
		}
		t.maxSeq = seq
		for i := range t.slots {
			if t.slots[i].active && uint16(t.maxSeq-t.slots[i].seq) >= DefaultNackWindow {
				t.slots[i].active = false
			}
		}
	} else {
		t.MarkReceived(seq)
	}
}

// CollectInto appends missing sequence numbers due for a Generic NACK burst
// to dst, ordered oldest-first by RTP sequence number, honoring both the burst
// minimum interval and per-sequence retry interval.
func (t *NackTracker) CollectInto(dst []uint16, now time.Time) []uint16 {
	if !t.initialized {
		return dst
	}
	if !t.lastSent.IsZero() && now.Sub(t.lastSent) < t.interval() {
		return dst
	}
	perSeq := t.seqRetryInterval()
	// Walk the ring oldest first, including across sequence wrap.
	maxR := t.retriesLimit()
	start := len(dst)
	for age := uint16(DefaultNackWindow - 1); age > 0; age-- {
		seq := t.maxSeq - age
		slot := &t.slots[seq&(DefaultNackWindow-1)]
		if !slot.active || slot.seq != seq || (!slot.lastSent.IsZero() && now.Sub(slot.lastSent) < perSeq) {
			continue
		}
		dst = append(dst, slot.seq)
		slot.lastSent = now
		slot.retries++
		if slot.retries >= maxR {
			slot.active = false
		}
		if len(dst)-start == DefaultNackMaxPerBurst {
			break
		}
	}
	if len(dst) > start {
		t.lastSent = now
	}
	return dst
}

// MarkReceived clears seq from pending NACK tracking (e.g. after RED/RTX recovery).
func (t *NackTracker) MarkReceived(seq uint16) {
	slot := &t.slots[seq&(DefaultNackWindow-1)]
	if slot.active && slot.seq == seq {
		slot.active = false
	}
}

// Reset clears all tracked sequence and pending NACK state.
func (t *NackTracker) Reset() {
	minInterval := t.minInterval
	maxRetries := t.maxRetries
	*t = NackTracker{minInterval: minInterval, maxRetries: maxRetries}
}

// BuildNACKCompound marshals a compound RTCP packet starting with an empty RR
// followed by an RFC 4585 Generic NACK (PT=205, FMT=1) for seqs.
func BuildNACKCompound(senderSSRC, mediaSSRC uint32, seqs []uint16) ([]byte, error) {
	if len(seqs) == 0 {
		return nil, nil
	}
	var pairs []rtcp.NackPair
	used := make([]bool, len(seqs))
	for i, s := range seqs {
		if used[i] {
			continue
		}
		used[i] = true
		var blp rtcp.PacketBitmap
		for j := i + 1; j < len(seqs); j++ {
			if used[j] {
				continue
			}
			diff := seqs[j] - s
			if diff == 0 {
				used[j] = true
				continue
			}
			if diff >= 1 && diff <= 16 {
				blp |= rtcp.PacketBitmap(1 << (diff - 1))
				used[j] = true
			}
		}
		pairs = append(pairs, rtcp.NackPair{PacketID: s, LostPackets: blp})
	}
	return rtcp.Marshal([]rtcp.Packet{
		&rtcp.ReceiverReport{SSRC: senderSSRC},
		&rtcp.TransportLayerNack{
			SenderSSRC: senderSSRC,
			MediaSSRC:  mediaSSRC,
			Nacks:      pairs,
		},
	})
}

// AppendNACKCompound appends a compound RTCP packet starting with an empty RR
// followed by an RFC 4585 Generic NACK (PT=205, FMT=1) for seqs into dst.
// Zero heap allocations when cap(dst) is sufficient and len(seqs) <= 64.
func AppendNACKCompound(dst []byte, senderSSRC, mediaSSRC uint32, seqs []uint16) []byte {
	if len(seqs) == 0 {
		return dst
	}
	var usedArr [64]bool
	var used []bool
	if len(seqs) <= len(usedArr) {
		used = usedArr[:len(seqs)]
	} else {
		used = make([]bool, len(seqs))
	}

	start := len(dst)
	const headerLen = 20 // 8B empty RR + 12B Generic NACK header
	if cap(dst)-start < headerLen {
		grown := make([]byte, start+headerLen, max(start+headerLen, start+headerLen+4*len(seqs)))
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+headerLen]
	}
	dst[start+0] = 0x80
	dst[start+1] = 201
	binary.BigEndian.PutUint16(dst[start+2:start+4], 1)
	binary.BigEndian.PutUint32(dst[start+4:start+8], senderSSRC)

	nackOff := start + 8
	dst[nackOff+0] = 0x81
	dst[nackOff+1] = 205
	binary.BigEndian.PutUint32(dst[nackOff+4:nackOff+8], senderSSRC)
	binary.BigEndian.PutUint32(dst[nackOff+8:nackOff+12], mediaSSRC)

	pairCount := 0
	for i, s := range seqs {
		if used[i] {
			continue
		}
		used[i] = true
		var blp uint16
		for j := i + 1; j < len(seqs); j++ {
			if used[j] {
				continue
			}
			diff := seqs[j] - s
			if diff == 0 {
				used[j] = true
				continue
			}
			if diff >= 1 && diff <= 16 {
				blp |= uint16(1) << (diff - 1)
				used[j] = true
			}
		}
		dst = binary.BigEndian.AppendUint16(dst, s)
		dst = binary.BigEndian.AppendUint16(dst, blp)
		pairCount++
	}
	binary.BigEndian.PutUint16(dst[nackOff+2:nackOff+4], uint16(2+pairCount))
	return dst
}

// REDPrimaryPayload returns the primary (last) block of an RFC 2198 RED payload.
func REDPrimaryPayload(b []byte) []byte {
	off, skip := 0, 0
	for {
		if off >= len(b) {
			return nil
		}
		if b[off]&0x80 == 0 {
			off++
			break
		}
		if off+4 > len(b) {
			return nil
		}
		blockLen := int(binary.BigEndian.Uint16(b[off+2:off+4]) & 0x03ff)
		if blockLen > len(b)-off-4-skip {
			return nil
		}
		skip += blockLen
		off += 4
	}
	if skip >= len(b)-off {
		return nil
	}
	return b[off+skip:]
}

// AppendFlowDatagram builds `flow_id (1 byte 0x00..0x03) | packet`.
// Returns dst unchanged if flow is not a registered flow ID.
func AppendFlowDatagram(dst []byte, flow uint64, pkt []byte) []byte {
	if flow > maxFlowID {
		return dst
	}
	return append(append(dst, byte(flow)), pkt...)
}

// ParseFlowDatagram splits a QUIC DATAGRAM into its canonical 1-byte flow ID
// (0x00..0x03) and non-empty payload. Multi-byte varint encodings and unknown
// flow IDs are rejected with ErrInvalidFlow.
func ParseFlowDatagram(d []byte) (uint64, []byte, error) {
	if len(d) < 2 {
		return 0, nil, ErrTruncated
	}
	if d[0] > maxFlowID {
		return 0, nil, ErrInvalidFlow
	}
	return uint64(d[0]), d[1:], nil
}

// RTPPayload validates an RTP v2 header (CSRC, extension, padding, non-empty payload)
// and returns the payload slice.
func RTPPayload(pkt []byte) ([]byte, bool) {
	if len(pkt) <= MinRTP || pkt[0]>>6 != 2 {
		return nil, false
	}
	off := MinRTP + 4*int(pkt[0]&0x0f)
	if off > len(pkt) {
		return nil, false
	}
	if pkt[0]&0x10 != 0 {
		if off+4 > len(pkt) {
			return nil, false
		}
		off += 4 + 4*int(binary.BigEndian.Uint16(pkt[off+2:off+4]))
		if off > len(pkt) {
			return nil, false
		}
	}
	end := len(pkt)
	if pkt[0]&0x20 != 0 {
		pad := int(pkt[end-1])
		if pad == 0 || pad > end-off {
			return nil, false
		}
		end -= pad
	}
	if off >= end {
		return nil, false
	}
	return pkt[off:end], true
}

// ParseCompound validates RFC 3550 compound RTCP framing (version 2, exact
// sub-packet lengths, leading SR or RR, and aligned padding only on the final
// sub-packet), strips terminal padding before calling rtcp.Unmarshal, and
// returns the decoded packets.
func ParseCompound(b []byte) ([]rtcp.Packet, error) {
	if len(b) == 0 {
		return nil, errors.New("quicmedia: invalid compound RTCP: empty")
	}
	var unpadded []byte
	rem := b
	for len(rem) > 0 {
		if len(rem) < 4 {
			return nil, errors.New("quicmedia: invalid compound RTCP: truncated header")
		}
		b0, pt := rem[0], rem[1]
		if b0>>6 != 2 {
			return nil, errors.New("quicmedia: invalid compound RTCP: bad version")
		}
		if len(rem) == len(b) && pt != 200 && pt != 201 {
			return nil, errors.New("quicmedia: compound RTCP must start with SR or RR")
		}
		count := b0 & 0x1f
		bodyLen := 4 * int(binary.BigEndian.Uint16(rem[2:4]))
		if 4+bodyLen > len(rem) {
			return nil, errors.New("quicmedia: invalid compound RTCP: truncated body")
		}
		body := rem[4 : 4+bodyLen]
		next := rem[4+bodyLen:]
		if b0&0x20 != 0 {
			if len(next) != 0 {
				return nil, errors.New("quicmedia: invalid compound RTCP: padding on non-final packet")
			}
			if len(body) == 0 {
				return nil, errors.New("quicmedia: invalid compound RTCP: empty padded body")
			}
			pad := int(body[len(body)-1])
			if pad == 0 || pad%4 != 0 || pad > len(body) {
				return nil, errors.New("quicmedia: invalid compound RTCP: bad padding length")
			}
			body = body[:len(body)-pad]
			unpaddedLen := len(b) - pad
			unpadded = make([]byte, unpaddedLen)
			copy(unpadded, b[:unpaddedLen])
			hdrOff := len(b) - len(rem)
			unpadded[hdrOff] &^= 0x20
			binary.BigEndian.PutUint16(unpadded[hdrOff+2:hdrOff+4], uint16(len(body)/4))
		}
		if pt == 205 && count == 1 && len(body) < 12 {
			return nil, errors.New("quicmedia: invalid compound RTCP: short nack")
		}
		rem = next
	}
	raw := b
	if unpadded != nil {
		raw = unpadded
	}
	pkts, err := rtcp.Unmarshal(raw)
	if err != nil || len(pkts) == 0 {
		return nil, fmt.Errorf("quicmedia: invalid compound RTCP: %w", err)
	}
	switch pkts[0].(type) {
	case *rtcp.SenderReport, *rtcp.ReceiverReport:
	default:
		return nil, errors.New("quicmedia: compound RTCP must start with SR or RR")
	}
	return pkts, nil
}

// TrackRxStats holds cumulative client playout counters for one remote track.
type TrackRxStats struct {
	TrackID          uint32
	SourceEpoch      uint32
	PlayedMs         uint32
	ConcealedMs      uint32
	Underruns        uint32
	BufferMs         uint32
	PacketsLost      uint32
	PacketsRecovered uint32
}

// StatsReport is a QST1 client-to-SFU audio playout report.
type StatsReport struct {
	Seq         uint64
	Final       bool
	Tracks      []TrackRxStats
	MaxGlitchMs uint32 // optional AudioHealth extension (ext_type = 1)
	UplinkDrops uint32 // optional AudioHealth extension (ext_type = 1)
}

// IsStatsFrame reports whether b starts with a QST1 header nibble (version 1).
func IsStatsFrame(b []byte) bool {
	return len(b) >= 3 && b[0]>>4 == StatsVersion
}

// AppendStatsReport encodes r as a QST1 frame and appends it to dst.
func AppendStatsReport(dst []byte, r StatsReport) ([]byte, error) {
	if r.Seq == 0 || r.Seq > quicvarint.Max || len(r.Tracks) > MaxStatsTracks {
		return dst, ErrInvalidStats
	}
	for i := range r.Tracks {
		for j := i + 1; j < len(r.Tracks); j++ {
			if r.Tracks[i].TrackID == r.Tracks[j].TrackID {
				return dst, ErrInvalidStats
			}
		}
	}
	start := len(dst)
	hdr := byte(StatsVersion << 4)
	if r.Final {
		hdr |= StatsFlagFinal
	}
	hasHealth := r.MaxGlitchMs > 0 || r.UplinkDrops > 0
	if hasHealth {
		hdr |= StatsFlagHasExt
	}
	dst = append(dst, hdr)
	dst = quicvarint.Append(dst, r.Seq)
	dst = append(dst, byte(len(r.Tracks)))
	for _, tr := range r.Tracks {
		concealed := min(tr.ConcealedMs, tr.PlayedMs)
		for _, v := range [8]uint64{
			uint64(tr.TrackID),
			uint64(tr.SourceEpoch),
			uint64(tr.PlayedMs),
			uint64(concealed),
			uint64(tr.Underruns),
			uint64(tr.BufferMs),
			uint64(tr.PacketsLost),
			uint64(tr.PacketsRecovered),
		} {
			dst = quicvarint.Append(dst, v)
		}
	}
	if hasHealth {
		var ext [16]byte
		body := quicvarint.Append(ext[:0], uint64(r.MaxGlitchMs))
		body = quicvarint.Append(body, uint64(r.UplinkDrops))
		dst = quicvarint.Append(dst, StatsExtAudioHealth)
		dst = quicvarint.Append(dst, uint64(len(body)))
		dst = append(dst, body...)
	}
	if len(dst)-start > MaxStatsFrame {
		return dst[:start], ErrTooLong
	}
	return dst, nil
}

// ParseStatsReport decodes and strictly validates a QST1 frame.
func ParseStatsReport(b []byte) (StatsReport, error) {
	return ParseStatsReportInto(b, nil)
}

// ParseStatsReportInto decodes and strictly validates a QST1 frame, reusing dst
// when cap(dst) >= track count to avoid heap allocations on the hot path.
func ParseStatsReportInto(b []byte, dst []TrackRxStats) (StatsReport, error) {
	if len(b) < 3 || len(b) > MaxStatsFrame {
		return StatsReport{}, ErrInvalidStats
	}
	if b[0]>>4 != StatsVersion || b[0]&0x0c != 0 {
		return StatsReport{}, ErrInvalidStats
	}
	final := b[0]&StatsFlagFinal != 0
	hasExt := b[0]&StatsFlagHasExt != 0
	seq, n, err := quicvarint.Parse(b[1:])
	if err != nil || seq == 0 {
		return StatsReport{}, ErrInvalidStats
	}
	rem := b[1+n:]
	if len(rem) < 1 {
		return StatsReport{}, ErrInvalidStats
	}
	count := int(rem[0])
	if count > MaxStatsTracks {
		return StatsReport{}, ErrInvalidStats
	}
	rem = rem[1:]
	var tracks []TrackRxStats
	if cap(dst) >= count {
		tracks = dst[:0]
	} else {
		tracks = make([]TrackRxStats, 0, count)
	}
	for range count {
		var vals [8]uint32
		for j := range vals {
			v, k, err := quicvarint.Parse(rem)
			if err != nil || v > math.MaxUint32 {
				return StatsReport{}, ErrInvalidStats
			}
			vals[j] = uint32(v)
			rem = rem[k:]
		}
		for _, prev := range tracks {
			if prev.TrackID == vals[0] {
				return StatsReport{}, ErrInvalidStats
			}
		}
		tracks = append(tracks, TrackRxStats{
			TrackID:          vals[0],
			SourceEpoch:      vals[1],
			PlayedMs:         vals[2],
			ConcealedMs:      min(vals[3], vals[2]),
			Underruns:        vals[4],
			BufferMs:         vals[5],
			PacketsLost:      vals[6],
			PacketsRecovered: vals[7],
		})
	}
	out := StatsReport{Seq: seq, Final: final, Tracks: tracks}
	if hasExt {
		if len(rem) == 0 {
			return StatsReport{}, ErrInvalidStats
		}
		for len(rem) > 0 {
			extType, k, err := quicvarint.Parse(rem)
			if err != nil {
				return StatsReport{}, ErrInvalidStats
			}
			rem = rem[k:]
			extLen, k, err := quicvarint.Parse(rem)
			if err != nil || extLen > uint64(len(rem[k:])) {
				return StatsReport{}, ErrInvalidStats
			}
			body := rem[k : k+int(extLen)]
			rem = rem[k+int(extLen):]
			if extType == StatsExtAudioHealth {
				g, n1, err := quicvarint.Parse(body)
				if err != nil || g > math.MaxUint32 {
					return StatsReport{}, ErrInvalidStats
				}
				d, n2, err := quicvarint.Parse(body[n1:])
				if err != nil || d > math.MaxUint32 || n1+n2 != len(body) {
					return StatsReport{}, ErrInvalidStats
				}
				out.MaxGlitchMs = uint32(g)
				out.UplinkDrops = uint32(d)
			}
		}
	} else if len(rem) != 0 {
		return StatsReport{}, ErrInvalidStats
	}
	return out, nil
}

// AudioLevelExt holds a parsed RFC 6464 client-to-mixer audio level extension.
type AudioLevelExt struct {
	DBov  uint8 // 0 = loudest (0 dBov), 127 = digital silence
	Voice bool  // RFC 6464 voice activity bit
}

// ParseAudioLevelExt extracts the RFC 6464 audio level extension with extID
// from raw RTP bytes using RFC 8285 one-byte (0xBEDE) or two-byte (0x1000)
// framing. Zero heap allocations.
func ParseAudioLevelExt(raw []byte, extID uint8) (AudioLevelExt, bool) {
	if extID == 0 || len(raw) < MinRTP || raw[0]>>6 != 2 || raw[0]&0x10 == 0 {
		return AudioLevelExt{}, false
	}
	off := MinRTP + 4*int(raw[0]&0x0f)
	if len(raw) < off+4 {
		return AudioLevelExt{}, false
	}
	profile := binary.BigEndian.Uint16(raw[off : off+2])
	extBytes := 4 * int(binary.BigEndian.Uint16(raw[off+2:off+4]))
	off += 4
	if len(raw) < off+extBytes {
		return AudioLevelExt{}, false
	}
	payloadStart := off + extBytes
	if raw[0]&0x20 != 0 {
		if payloadStart >= len(raw) {
			return AudioLevelExt{}, false
		}
		pad := int(raw[len(raw)-1])
		if pad == 0 || payloadStart+pad > len(raw) {
			return AudioLevelExt{}, false
		}
	}
	oneByte := profile == 0xBEDE
	if !oneByte && profile&0xFFF0 != 0x1000 {
		return AudioLevelExt{}, false
	}
	data := raw[off:payloadStart]
	const maxExts = 32
	extCount := 0
	var found AudioLevelExt
	hasFound := false
	for len(data) > 0 {
		tag := data[0]
		data = data[1:]
		if tag == 0 {
			continue
		}
		var id uint8
		var length int
		if oneByte {
			id = tag >> 4
			if id == 0 || id == 15 {
				break
			}
			length = int(tag&0x0f) + 1
		} else {
			if len(data) == 0 {
				return AudioLevelExt{}, false
			}
			id = tag
			length = int(data[0])
			data = data[1:]
		}
		if extCount >= maxExts || len(data) < length {
			return AudioLevelExt{}, false
		}
		val := data[:length]
		data = data[length:]
		extCount++
		if !hasFound && id == extID && length == 1 {
			found = AudioLevelExt{
				DBov:  val[0] & 0x7f,
				Voice: val[0]&0x80 != 0,
			}
			hasFound = true
		}
	}
	return found, hasFound
}
