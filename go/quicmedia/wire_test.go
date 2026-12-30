package quicmedia

import (
	"encoding/binary"
	"encoding/hex"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/stretchr/testify/require"
)

func TestQST1GoldenVectors(t *testing.T) {
	base := StatsReport{
		Seq: 1,
		Tracks: []TrackRxStats{{
			TrackID:          1,
			SourceEpoch:      1,
			PlayedMs:         5000,
			ConcealedMs:      40,
			Underruns:        1,
			BufferMs:         60,
			PacketsLost:      2,
			PacketsRecovered: 3,
		}},
	}
	raw, err := AppendStatsReport(nil, base)
	require.NoError(t, err)
	require.Equal(t, "1001010101538828013c0203", hex.EncodeToString(raw))

	dgram := AppendFlowDatagram(nil, FlowStats, raw)
	require.Equal(t, "021001010101538828013c0203", hex.EncodeToString(dgram))

	parsed, err := ParseStatsReport(raw)
	require.NoError(t, err)
	require.Equal(t, base, parsed)

	ext := base
	ext.MaxGlitchMs = 240
	ext.UplinkDrops = 3
	rawExt, err := AppendStatsReport(nil, ext)
	require.NoError(t, err)
	require.Equal(t, "1201010101538828013c0203010340f003", hex.EncodeToString(rawExt))

	parsedExt, err := ParseStatsReport(rawExt)
	require.NoError(t, err)
	require.Equal(t, ext, parsedExt)

	// Unknown TLV extensions are skipped cleanly in O(1).
	withUnknown := append(append([]byte(nil), rawExt...), 0x02, 0x02, 0xaa, 0xbb)
	parsedUnknown, err := ParseStatsReport(withUnknown)
	require.NoError(t, err)
	require.Equal(t, ext, parsedUnknown)
}

func TestQST1RejectsMalformedAndDuplicateTracks(t *testing.T) {
	_, err := AppendStatsReport(nil, StatsReport{Seq: 0})
	require.Error(t, err)

	_, err = AppendStatsReport(nil, StatsReport{
		Seq:    1,
		Tracks: []TrackRxStats{{TrackID: 7}, {TrackID: 7}},
	})
	require.Error(t, err)

	cases := [][]byte{
		{},
		{0x20, 0x01, 0x00},             // wrong version
		{0x14, 0x01, 0x00},             // reserved bit set
		{0x10, 0x00, 0x00},             // seq = 0
		{0x10, 0x01, 17},               // track count > 16
		{0x12, 0x01, 0x00},             // HAS_EXT with empty tail
		{0x10, 0x01, 0x00, 0x99},       // trailing bytes without HAS_EXT
		{0x12, 0x01, 0x00, 0x01, 0x05}, // truncated extension
	}
	for _, tc := range cases {
		_, err := ParseStatsReport(tc)
		require.Error(t, err, "expected error for %x", tc)
	}
}

func TestSplitREDAndRTPPayloadAndParseCompound(t *testing.T) {
	red := []byte{
		0x80, REDPayloadType | 0x80, 0x00, 0x05, 0, 0, 0x10, 0x00, 0, 0, 0, 0x42,
		0x80 | DefaultPayloadType, 0x0f, 0x00, 0x02,
		DefaultPayloadType,
		0xaa, 0xbb,
		0xcc, 0xdd,
	}
	split := SplitRED(red, DefaultPayloadType)
	require.Len(t, split, 2)
	require.Equal(t, []byte{0xaa, 0xbb}, split[0][12:])
	require.Equal(t, []byte{0xcc, 0xdd}, split[1][12:])
	require.Equal(t, []byte{0xcc, 0xdd}, REDPrimaryPayload(red[12:]))

	p, ok := RTPPayload(split[1])
	require.True(t, ok)
	require.Equal(t, []byte{0xcc, 0xdd}, p)

	rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 1}})
	require.NoError(t, err)
	pkts, err := ParseCompound(rr)
	require.NoError(t, err)
	require.Len(t, pkts, 1)

	nack, err := rtcp.Marshal([]rtcp.Packet{&rtcp.TransportLayerNack{SenderSSRC: 1, MediaSSRC: 2}})
	require.NoError(t, err)
	_, err = ParseCompound(nack)
	require.Error(t, err)
}

func TestREDNegotiatedPTCSRCExtPaddingAndBlockPTValidation(t *testing.T) {
	// Custom RED PT 112, 1 CSRC, 1-word extension, 2 bytes padding (0x00, 0x02),
	// redundant block PT 111 and primary block PT 96.
	red := []byte{
		0x80 | 0x20 | 0x10 | 0x01, 112 | 0x80, 0x00, 0x10, 0, 0, 0x20, 0x00, 0, 0, 0, 0x77,
		0x11, 0x22, 0x33, 0x44, // 1 CSRC
		0xbe, 0xde, 0x00, 0x01, // ext header (1 word)
		0xaa, 0xbb, 0xcc, 0xdd, // ext body
		0x80 | 111, 0x0f, 0x00, 0x02, // redundant block header (PT 111, offset 960, len 2)
		96,         // primary block header (PT 96)
		0x01, 0x02, // redundant data
		0x03, 0x04, // primary data
		0x00, 0x02, // padding (2 bytes)
	}
	require.True(t, ValidRED(red))
	// Mismatched expected PT must fail validation instead of silently rewriting block PT 111 -> 96.
	require.Nil(t, SplitRED(red, 96))
	// pt == 0 preserves each embedded block's payload type and strips P/X/CC from output headers.
	split := SplitRED(red, 0)
	require.Len(t, split, 2)
	require.Equal(t, byte(0x80), split[0][0])
	require.Equal(t, byte(111), split[0][1])
	require.Equal(t, []byte{0x01, 0x02}, split[0][12:])
	require.Equal(t, byte(0x80), split[1][0])
	require.Equal(t, byte(0x80|96), split[1][1])
	require.Equal(t, []byte{0x03, 0x04}, split[1][12:])
	// Invalid PT > 127 rejected.
	require.Nil(t, SplitRED(red, 200))
}

func TestREDPrimaryPayloadEmptyAndStatsGateClockJump(t *testing.T) {
	// Empty primary payload returns nil.
	require.Nil(t, REDPrimaryPayload([]byte{DefaultPayloadType}))
	// Redundant block covering the entire tail leaves no primary payload.
	require.Nil(t, REDPrimaryPayload([]byte{0x80 | DefaultPayloadType, 0x00, 0x00, 0x02, DefaultPayloadType, 0xaa, 0xbb}))

	// Huge forward clock jump saturates cleanly without overflow; backward jump never refills early.
	t0 := time.Unix(1000, 0)
	g := newStatsGate(t0)
	for seq := uint64(1); seq <= statsBurst; seq++ {
		require.True(t, g.allow(seq, false, t0))
	}
	require.False(t, g.allow(statsBurst+1, false, t0))
	require.False(t, g.allow(statsBurst+1, false, t0.Add(-10*time.Second)))
	tJump := t0.AddDate(300, 0, 0)
	for seq := uint64(5); seq < 5+statsBurst; seq++ {
		require.True(t, g.allow(seq, false, tJump))
	}
	require.False(t, g.allow(5+statsBurst, false, tJump))
}

func BenchmarkParseStatsReportInto(b *testing.B) {
	raw, err := AppendStatsReport(nil, StatsReport{
		Seq: 42,
		Tracks: []TrackRxStats{
			{TrackID: 1, SourceEpoch: 1, PlayedMs: 5000, ConcealedMs: 40, Underruns: 1, BufferMs: 60, PacketsLost: 2, PacketsRecovered: 3},
			{TrackID: 2, SourceEpoch: 1, PlayedMs: 4800, ConcealedMs: 20, Underruns: 0, BufferMs: 40, PacketsLost: 0, PacketsRecovered: 1},
		},
		MaxGlitchMs: 120,
		UplinkDrops: 1,
	})
	if err != nil {
		b.Fatal(err)
	}
	var scratch [MaxStatsTracks]TrackRxStats
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseStatsReportInto(raw, scratch[:0]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendFlowDatagram(b *testing.B) {
	pkt := make([]byte, 200)
	dst := make([]byte, 0, 1+MaxRTPDatagram)
	b.ReportAllocs()
	for b.Loop() {
		dst = AppendFlowDatagram(dst[:0], FlowRTP, pkt)
	}
	_ = dst
}

func BenchmarkAppendStatsReportStack(b *testing.B) {
	r := StatsReport{
		Seq: 42,
		Tracks: []TrackRxStats{
			{TrackID: 1, SourceEpoch: 1, PlayedMs: 5000, ConcealedMs: 40, Underruns: 1, BufferMs: 60, PacketsLost: 2, PacketsRecovered: 3},
		},
		MaxGlitchMs: 120,
		UplinkDrops: 1,
	}
	var buf [1 + MaxStatsFrame]byte
	b.ReportAllocs()
	for b.Loop() {
		buf[0] = FlowStats
		if _, err := AppendStatsReport(buf[:1], r); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValidRED(b *testing.B) {
	// 12 B RTP header + 1x 4 B redundant block hdr + 1 B primary hdr + 20 B red + 20 B primary.
	pkt := make([]byte, 12+4+1+20+20)
	pkt[0] = 0x80
	pkt[1] = REDPayloadType
	pkt[12] = 0x80 | DefaultPayloadType
	pkt[15] = 20
	pkt[16] = DefaultPayloadType
	if !ValidRED(pkt) {
		b.Fatal("expected valid RED packet")
	}
	b.ReportAllocs()
	for b.Loop() {
		if !ValidRED(pkt) {
			b.Fatal("unexpected invalid RED packet")
		}
	}
}

func TestPackREDAndRTXAndHistoryAndNackTracker(t *testing.T) {
	prev := []byte{0x11, 0x22, 0x33}
	curr := []byte{0x44, 0x55}
	var buf [MaxRTPDatagram]byte

	red, ok := PackREDInto(buf[:0], REDPayloadType, DefaultPayloadType, true, 10, 9600, 0x1234, 9600-960, prev, curr)
	require.True(t, ok)
	require.Equal(t, uint8(REDPayloadType), red[1]&0x7f)
	require.NotZero(t, red[1]&0x80)
	split := SplitRED(red, DefaultPayloadType)
	require.Len(t, split, 2)
	require.Equal(t, prev, split[0][12:])
	require.Equal(t, curr, split[1][12:])

	// 14-bit offset and 10-bit length limits enforced.
	_, ok = PackREDInto(buf[:0], REDPayloadType, DefaultPayloadType, false, 11, 20000, 1, 20000-16384, prev, curr)
	require.False(t, ok)
	_, ok = PackREDInto(buf[:0], REDPayloadType, DefaultPayloadType, false, 11, 20000, 1, 19040, make([]byte, 1024), curr)
	require.False(t, ok)

	// Multi-block RED (n-2, n-1, n) roundtrip + oldest-prefix drop on 14-bit offset overflow.
	p2 := []byte{0x01, 0x02}
	red2, ok := PackREDMultiInto(buf[:0], REDPayloadType, DefaultPayloadType, false, 12, 9600, 0x1234, []REDBlock{
		{TS: 9600 - 1920, Payload: p2},
		{TS: 9600 - 960, Payload: prev},
	}, curr)
	require.True(t, ok)
	split2 := SplitRED(red2, DefaultPayloadType)
	require.Len(t, split2, 3)
	require.Equal(t, p2, split2[0][12:])
	require.Equal(t, prev, split2[1][12:])
	require.Equal(t, curr, split2[2][12:])

	redFallback, ok := PackREDMultiInto(buf[:0], REDPayloadType, DefaultPayloadType, false, 12, 20000, 0x1234, []REDBlock{
		{TS: 20000 - 16384, Payload: p2},
		{TS: 20000 - 960, Payload: prev},
	}, curr)
	require.True(t, ok)
	splitFB := SplitRED(redFallback, DefaultPayloadType)
	require.Len(t, splitFB, 2)
	require.Equal(t, prev, splitFB[0][12:])
	require.Equal(t, curr, splitFB[1][12:])

	// RTX pack/unpack roundtrip and <2B rejection.
	rtx, ok := PackRTXInto(buf[:0], RTXPayloadType, true, 42, 4800, 0x9999, 512, curr)
	require.True(t, ok)
	var out [MaxRTPDatagram]byte
	unpacked, origSeq, ok := UnpackRTXInto(out[:0], rtx, 0x1234, DefaultPayloadType)
	require.True(t, ok)
	require.Equal(t, uint16(512), origSeq)
	require.Equal(t, uint8(0x80|DefaultPayloadType), unpacked[1])
	require.Equal(t, curr, unpacked[12:])
	_, _, ok = UnpackRTXInto(out[:0], []byte{0x80, RTXPayloadType, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0xaa}, 0x1234, DefaultPayloadType)
	require.False(t, ok)

	// RTXHistory 64-slot ring.
	var hist RTXHistory
	src := []byte{1, 2, 3}
	hist.Store(1, 960, false, src)
	src[0] = 0xff
	ts, marker, p, found := hist.Lookup(1)
	require.True(t, found)
	require.Equal(t, uint32(960), ts)
	require.False(t, marker)
	require.Equal(t, []byte{1, 2, 3}, p)
	hist.Store(65, 960*65, true, []byte{9})
	_, _, _, found = hist.Lookup(1)
	require.False(t, found)
	_, marker, p, found = hist.Lookup(65)
	require.True(t, found)
	require.True(t, marker)
	require.Equal(t, []byte{9}, p)

	// NackTracker burst cap, rate limit, MarkReceived, and BuildNACKCompound.
	var nt NackTracker
	t0 := time.Unix(100, 0)
	var dst []uint16
	dst = nt.RecordInto(dst[:0], 100, t0)
	require.Empty(t, dst)
	dst = nt.RecordInto(dst[:0], 125, t0)
	require.Len(t, dst, DefaultNackMaxPerBurst)
	// Rate limited within 20ms.
	dst = nt.RecordInto(dst[:0], 126, t0.Add(10*time.Millisecond))
	require.Empty(t, dst)
	nt.MarkReceived(101)
	dst = nt.RecordInto(dst[:0], 127, t0.Add(25*time.Millisecond))
	require.NotEmpty(t, dst)
	require.NotContains(t, dst, uint16(101))

	compound, err := BuildNACKCompound(0xaaa, 0xbbb, []uint16{10, 11, 13, 26})
	require.NoError(t, err)
	pkts, err := ParseCompound(compound)
	require.NoError(t, err)
	require.Len(t, pkts, 2)
	nack, ok := pkts[1].(*rtcp.TransportLayerNack)
	require.True(t, ok)
	require.Equal(t, uint32(0xbbb), nack.MediaSSRC)
	var got []uint16
	for _, pair := range nack.Nacks {
		pair.Range(func(s uint16) bool { got = append(got, s); return true })
	}
	require.ElementsMatch(t, []uint16{10, 11, 13, 26}, got)
}

func TestPackREDMultiIntoCapSheddingAt1162(t *testing.T) {
	var buf [MaxRTPDatagram]byte
	const maxRTP = 1162
	p2 := make([]byte, 400)
	p1 := make([]byte, 400)
	curr := make([]byte, 400)
	p2[0], p1[0], curr[0] = 2, 1, 0

	// RED-2 total = 12 + 8 + 1 + 400 + 400 + 400 = 1221 > 1162 -> sheds n-2 to RED-1 (12+4+1+800 = 817).
	red, ok := PackREDMultiIntoCap(buf[:0], REDPayloadType, DefaultPayloadType, false, 12, 9600, 0x42, []REDBlock{
		{TS: 9600 - 1920, Payload: p2},
		{TS: 9600 - 960, Payload: p1},
	}, curr, maxRTP)
	require.True(t, ok)
	require.LessOrEqual(t, len(red), maxRTP)
	split := SplitRED(red, DefaultPayloadType)
	require.Len(t, split, 2)
	require.Equal(t, byte(1), split[0][MinRTP])
	require.Equal(t, byte(0), split[1][MinRTP])

	// When even RED-1 exceeds maxRTP (12 + 4 + 1 + 700 + 450 = 1167 > 1162), sheds to (nil, false) for plain Opus.
	big1 := make([]byte, 700)
	bigCurr := make([]byte, 450)
	_, ok = PackREDMultiIntoCap(buf[:0], REDPayloadType, DefaultPayloadType, false, 13, 10560, 0x42, []REDBlock{
		{TS: 10560 - 1920, Payload: p2},
		{TS: 10560 - 960, Payload: big1},
	}, bigCurr, maxRTP)
	require.False(t, ok)

	// Zero or >MaxRTPDatagram cap clamps to MaxRTPDatagram.
	redFull, ok := PackREDMultiIntoCap(buf[:0], REDPayloadType, DefaultPayloadType, false, 14, 11520, 0x42, []REDBlock{
		{TS: 11520 - 1920, Payload: p2},
		{TS: 11520 - 960, Payload: p1},
	}, curr, 0)
	require.True(t, ok)
	require.Len(t, SplitRED(redFull, DefaultPayloadType), 3)
}

func TestNackTrackerPerSeqRetryAndOldestFirstWrap(t *testing.T) {
	var nt NackTracker
	t0 := time.Unix(200, 0)
	var dst []uint16

	// Missing seqs straddling mod-64 wrap: 62, 63, 64, 65 (slots 62, 63, 0, 1).
	nt.Record(61)
	nt.Record(66)
	dst = nt.CollectInto(dst[:0], t0)
	require.Equal(t, []uint16{62, 63, 64, 65}, dst)

	// At +25ms burst interval (20ms) has elapsed, but per-seq retry interval (40ms) has not.
	dst = nt.CollectInto(dst[:0], t0.Add(25*time.Millisecond))
	require.Empty(t, dst)

	// At +40ms per-seq retry interval has elapsed, emits oldest-first again.
	dst = nt.CollectInto(dst[:0], t0.Add(40*time.Millisecond))
	require.Equal(t, []uint16{62, 63, 64, 65}, dst)

	// uint16 wraparound oldest-first ordering: 65534, 65535, 0, 1.
	nt.Reset()
	nt.Record(65533)
	nt.Record(2)
	dst = nt.CollectInto(dst[:0], t0.Add(time.Second))
	require.Equal(t, []uint16{65534, 65535, 0, 1}, dst)
}

func TestUnpackRTXIntoRejectsEmptyPayload(t *testing.T) {
	var out [MaxRTPDatagram]byte
	// 12B RTP header + 2B OSN only (empty original payload) must be rejected.
	emptyRTX := []byte{0x80, RTXPayloadType, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0x00, 0x2a}
	_, _, ok := UnpackRTXInto(out[:0], emptyRTX, 0x1234, DefaultPayloadType)
	require.False(t, ok)

	// 12B RTP header + 2B OSN + 1B payload succeeds.
	validRTX := append(append([]byte(nil), emptyRTX...), 0xaa)
	unpacked, origSeq, ok := UnpackRTXInto(out[:0], validRTX, 0x1234, DefaultPayloadType)
	require.True(t, ok)
	require.Equal(t, uint16(0x2a), origSeq)
	require.Equal(t, []byte{0xaa}, unpacked[MinRTP:])
}

func TestSplitREDIntoAndForEachREDBlock(t *testing.T) {
	var redBuf [MaxRTPDatagram]byte
	red, ok := PackREDMultiInto(
		redBuf[:0],
		REDPayloadType,
		DefaultPayloadType,
		true,
		10,
		9600,
		0x1234,
		[]REDBlock{
			{TS: 9600 - 1920, Payload: []byte{1, 2}},
			{TS: 9600 - 960, Payload: []byte{3, 4, 5}},
		},
		[]byte{6, 7},
	)
	require.True(t, ok)

	want := SplitRED(red, DefaultPayloadType)
	var scratch [MaxRTPDatagram + 4*MinRTP]byte
	var out [4][]byte
	got := SplitREDInto(scratch[:0], out[:0], red, DefaultPayloadType)
	require.Equal(t, want, got)
	require.Nil(t, SplitREDInto(scratch[:0], out[:0], red, 96))
	require.Nil(t, SplitREDInto(scratch[:0], out[:0], red, 200))

	type block struct {
		seq       uint16
		ts        uint32
		marker    bool
		payload   []byte
		recovered bool
	}
	var blocks []block
	valid := ForEachREDBlock(red, DefaultPayloadType, func(seq uint16, ts uint32, marker bool, payload []byte, isRecovered bool) {
		blocks = append(blocks, block{
			seq: seq, ts: ts, marker: marker, payload: append([]byte(nil), payload...), recovered: isRecovered,
		})
	})
	require.True(t, valid)
	require.Equal(t, []block{
		{seq: 8, ts: 9600 - 1920, marker: false, payload: []byte{1, 2}, recovered: true},
		{seq: 9, ts: 9600 - 960, marker: false, payload: []byte{3, 4, 5}, recovered: true},
		{seq: 10, ts: 9600, marker: true, payload: []byte{6, 7}, recovered: false},
	}, blocks)
	require.False(t, ForEachREDBlock(red, 96, nil))
}

func TestAppendNACKCompoundMatchesBuild(t *testing.T) {
	cases := [][]uint16{
		{10},
		{10, 11, 13, 26},
		{65534, 65535, 0, 1, 15, 16, 17, 17},
	}
	var buf [256]byte
	for _, seqs := range cases {
		want, err := BuildNACKCompound(0xaaa, 0xbbb, seqs)
		require.NoError(t, err)
		got := AppendNACKCompound(buf[:0], 0xaaa, 0xbbb, seqs)
		require.Equal(t, want, got)
	}
	require.Empty(t, AppendNACKCompound(buf[:0], 0xaaa, 0xbbb, nil))
}

func BenchmarkSplitREDInto(b *testing.B) {
	var redBuf [MaxRTPDatagram]byte
	red, ok := PackREDMultiInto(
		redBuf[:0],
		REDPayloadType,
		DefaultPayloadType,
		false,
		42,
		9600,
		0x1234,
		[]REDBlock{
			{TS: 9600 - 1920, Payload: []byte{1, 2, 3, 4}},
			{TS: 9600 - 960, Payload: []byte{5, 6, 7, 8}},
		},
		[]byte{9, 10, 11, 12},
	)
	if !ok {
		b.Fatal("PackREDMultiInto failed")
	}
	var scratch [MaxRTPDatagram + 4*MinRTP]byte
	var out [4][]byte
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		res := SplitREDInto(scratch[:0], out[:0], red, DefaultPayloadType)
		if len(res) != 3 {
			b.Fatalf("got %d blocks, want 3", len(res))
		}
	}
}

func BenchmarkForEachREDBlock(b *testing.B) {
	var redBuf [MaxRTPDatagram]byte
	red, ok := PackREDMultiInto(
		redBuf[:0],
		REDPayloadType,
		DefaultPayloadType,
		false,
		42,
		9600,
		0x1234,
		[]REDBlock{
			{TS: 9600 - 1920, Payload: []byte{1, 2, 3, 4}},
			{TS: 9600 - 960, Payload: []byte{5, 6, 7, 8}},
		},
		[]byte{9, 10, 11, 12},
	)
	if !ok {
		b.Fatal("PackREDMultiInto failed")
	}
	count := 0
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if !ForEachREDBlock(red, DefaultPayloadType, func(uint16, uint32, bool, []byte, bool) {
			count++
		}) {
			b.Fatal("ForEachREDBlock returned false")
		}
	}
	if count == 0 {
		b.Fatal("expected blocks")
	}
}

func BenchmarkAppendNACKCompound(b *testing.B) {
	seqs := []uint16{10, 11, 13, 26, 27, 45}
	var buf [256]byte
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out := AppendNACKCompound(buf[:0], 0xaaa, 0xbbb, seqs)
		if len(out) == 0 {
			b.Fatal("empty NACK compound")
		}
	}
}

func TestPackREDMultiIntoCapRejectsZeroRedundancy(t *testing.T) {
	var buf [MaxRTPDatagram]byte
	// No previous blocks -> must return (nil, false), never a 0-redundancy RED packet.
	pkt, ok := PackREDMultiIntoCap(buf[:0], REDPayloadType, DefaultPayloadType, false, 1, 960, 0x1, nil, []byte{0xaa, 0xbb}, MaxRTPDatagram)
	require.False(t, ok)
	require.Nil(t, pkt)

	// All previous blocks invalid (empty / 14-bit offset overflow / >1023 bytes).
	pkt, ok = PackREDMultiIntoCap(buf[:0], REDPayloadType, DefaultPayloadType, false, 2, 20000, 0x1, []REDBlock{
		{TS: 20000 - 16384, Payload: []byte{0x01}},
		{TS: 20000 - 960, Payload: nil},
		{TS: 20000 - 480, Payload: make([]byte, 1024)},
	}, []byte{0xaa, 0xbb}, MaxRTPDatagram)
	require.False(t, ok)
	require.Nil(t, pkt)

	// Valid block that does not fit within maxBytes -> sheds to 0 and returns (nil, false).
	pkt, ok = PackREDMultiIntoCap(buf[:0], REDPayloadType, DefaultPayloadType, false, 3, 2000, 0x1, []REDBlock{
		{TS: 2000 - 960, Payload: []byte{0x01, 0x02, 0x03, 0x04}},
	}, []byte{0xaa, 0xbb}, MinRTP+5+2)
	require.False(t, ok)
	require.Nil(t, pkt)
}

func TestParseCompoundStripsValidatedPaddingAndRejectsInvalid(t *testing.T) {
	// Port of Rust crates/media-rtp/src/rtcp.rs padded-NACK vector:
	// Leading empty RR (8 bytes) + 20-byte padded Generic NACK (P=1, FMT=1, PT=205,
	// pid=100, blp=0x0001 -> seq 101, 4 bytes padding [0x00, 0x00, 0x00, 0x04]).
	pkt := []byte{
		0x80, 201, 0, 1, 0, 0, 0, 1, // RR sender=1
		0xa1, 205, 0, 4, // P=1, FMT=1, PT=205, length=4 words (20 bytes total)
		0, 0, 0, 7, // sender SSRC
		0, 0, 0, 77, // media SSRC
		0, 100, 0, 1, // pid=100, blp=1 -> seq 101
		0, 0, 0, 4, // 4-byte padding
	}
	orig := append([]byte(nil), pkt...)
	parsed, err := ParseCompound(pkt)
	require.NoError(t, err)
	require.Equal(t, orig, pkt, "ParseCompound must not mutate caller buffer")
	require.Len(t, parsed, 2)
	nack, ok := parsed[1].(*rtcp.TransportLayerNack)
	require.True(t, ok)
	require.Equal(t, uint32(77), nack.MediaSSRC)
	var seqs []uint16
	for _, pair := range nack.Nacks {
		pair.Range(func(seq uint16) bool {
			seqs = append(seqs, seq)
			return true
		})
	}
	require.Equal(t, []uint16{100, 101}, seqs)

	// Invalid padding: pad=0, unaligned pad=2, pad > body, padding on non-final packet.
	badPadZero := append([]byte(nil), pkt...)
	badPadZero[len(badPadZero)-1] = 0
	_, err = ParseCompound(badPadZero)
	require.Error(t, err)

	badPadAlign := append([]byte(nil), pkt...)
	badPadAlign[len(badPadAlign)-1] = 2
	_, err = ParseCompound(badPadAlign)
	require.Error(t, err)

	badPadHuge := append([]byte(nil), pkt...)
	badPadHuge[len(badPadHuge)-1] = 20
	_, err = ParseCompound(badPadHuge)
	require.Error(t, err)

	nonLast := append(append([]byte(nil), pkt...), 0x80, 201, 0, 1, 0, 0, 0, 2)
	_, err = ParseCompound(nonLast)
	require.Error(t, err)

	// Bad version, truncated body, and NACK shorter than 12 bytes after stripping padding.
	badVer := append([]byte(nil), pkt...)
	badVer[8] = 0x61
	_, err = ParseCompound(badVer)
	require.Error(t, err)

	_, err = ParseCompound(pkt[:len(pkt)-2])
	require.Error(t, err)

	shortNack := []byte{
		0x80, 201, 0, 1, 0, 0, 0, 1,
		0xa1, 205, 0, 3,
		0, 0, 0, 7,
		0, 0, 0, 77,
		0, 0, 0, 4, // leaves 8-byte NACK body (< 12)
	}
	_, err = ParseCompound(shortNack)
	require.Error(t, err)
}

func TestRTXHistoryLookupForRTXCooldown(t *testing.T) {
	var h RTXHistory
	h.Store(10, 9600, false, []byte{1, 2, 3})
	_, _, payload, ok := h.LookupForRTX(10, 0, 40)
	require.True(t, ok)
	require.Equal(t, []byte{1, 2, 3}, payload)

	_, _, _, ok = h.LookupForRTX(10, 39, 40)
	require.False(t, ok)

	_, _, payload, ok = h.LookupForRTX(10, 40, 40)
	require.True(t, ok)
	require.Equal(t, []byte{1, 2, 3}, payload)
}

func TestParseREDRejectsZeroAndNonDecreasingOffsets(t *testing.T) {
	// Zero offset on redundant block.
	zeroOff := make([]byte, MinRTP+4+1+2+2)
	zeroOff[0], zeroOff[1] = 0x80, REDPayloadType
	binary.BigEndian.PutUint32(zeroOff[MinRTP:], uint32(0x80|DefaultPayloadType)<<24|0<<10|2)
	zeroOff[MinRTP+4] = DefaultPayloadType
	require.False(t, ValidRED(zeroOff))
	require.Nil(t, SplitRED(zeroOff, DefaultPayloadType))

	// Equal offsets across two redundant blocks (non-decreasing).
	eqOff := make([]byte, MinRTP+8+1+2+2+2)
	eqOff[0], eqOff[1] = 0x80, REDPayloadType
	binary.BigEndian.PutUint32(eqOff[MinRTP:], uint32(0x80|DefaultPayloadType)<<24|960<<10|2)
	binary.BigEndian.PutUint32(eqOff[MinRTP+4:], uint32(0x80|DefaultPayloadType)<<24|960<<10|2)
	eqOff[MinRTP+8] = DefaultPayloadType
	require.False(t, ValidRED(eqOff))
	require.Nil(t, SplitRED(eqOff, DefaultPayloadType))

	// Increasing offsets across two redundant blocks.
	incOff := make([]byte, MinRTP+8+1+2+2+2)
	incOff[0], incOff[1] = 0x80, REDPayloadType
	binary.BigEndian.PutUint32(incOff[MinRTP:], uint32(0x80|DefaultPayloadType)<<24|960<<10|2)
	binary.BigEndian.PutUint32(incOff[MinRTP+4:], uint32(0x80|DefaultPayloadType)<<24|1920<<10|2)
	incOff[MinRTP+8] = DefaultPayloadType
	require.False(t, ValidRED(incOff))
	require.Nil(t, SplitRED(incOff, DefaultPayloadType))
}

func TestParseAudioLevelExt(t *testing.T) {
	// One-byte profile with 2 CSRCs, id=1 len=1 (0x10), voice=1 dbov=42.
	oneByte := []byte{
		0x92, 111, 0, 1, 0, 0, 3, 192, 0, 0, 0, 7,
		0, 0, 0, 1, 0, 0, 0, 2,
		0xBE, 0xDE, 0, 1,
		0x10, 0x80 | 42, 0, 0,
		1, 2, 3,
	}
	ext, ok := ParseAudioLevelExt(oneByte, 1)
	require.True(t, ok)
	require.Equal(t, AudioLevelExt{DBov: 42, Voice: true}, ext)
	_, ok = ParseAudioLevelExt(oneByte, 2)
	require.False(t, ok)
	_, ok = ParseAudioLevelExt(oneByte, 0)
	require.False(t, ok)

	// Two-byte profile: id=12 len=1, voice=0 dbov=127.
	twoByte := []byte{
		0x90, 111, 0, 2, 0, 0, 0, 0, 0, 0, 0, 7,
		0x10, 0x00, 0, 1,
		12, 1, 127, 0,
		1, 2, 3,
	}
	ext, ok = ParseAudioLevelExt(twoByte, 12)
	require.True(t, ok)
	require.Equal(t, AudioLevelExt{DBov: 127, Voice: false}, ext)

	// X=0 fast path, wrong length, truncated block, bad version.
	noExt := []byte{0x80, 111, 0, 1, 0, 0, 0, 0, 0, 0, 0, 7, 1}
	_, ok = ParseAudioLevelExt(noExt, 1)
	require.False(t, ok)
	_, ok = ParseAudioLevelExt(noExt[:8], 1)
	require.False(t, ok)

	wrongLen := []byte{
		0x90, 111, 0, 1, 0, 0, 0, 0, 0, 0, 0, 7,
		0xBE, 0xDE, 0, 1,
		0x11, 10, 20, 0,
	}
	_, ok = ParseAudioLevelExt(wrongLen, 1)
	require.False(t, ok)
	_, ok = ParseAudioLevelExt(oneByte[:22], 1)
	require.False(t, ok)

	// Valid audio-level extension followed by a truncated trailing extension must fail.
	malformedTail := []byte{
		0x90, 111, 0, 1, 0, 0, 0, 0, 0, 0, 0, 7,
		0xBE, 0xDE, 0, 1,
		0x10, 0x80 | 12, 0x23, 0x01,
		1, 2, 3,
	}
	_, ok = ParseAudioLevelExt(malformedTail, 1)
	require.False(t, ok)

	// Invalid padding byte past payload start must fail.
	badPad := []byte{
		0xB0, 111, 0, 1, 0, 0, 0, 0, 0, 0, 0, 7,
		0xBE, 0xDE, 0, 1,
		0x10, 0x80 | 12, 0, 0,
		1, 9,
	}
	_, ok = ParseAudioLevelExt(badPad, 1)
	require.False(t, ok)
}
