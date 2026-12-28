package quicmedia

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAdaptiveREDTransitionsAndDecay(t *testing.T) {
	var ar AdaptiveRED
	require.Equal(t, uint8(0), ar.Depth(0))

	ar.OnReceiverReport(0, 100)
	require.Equal(t, uint8(0), ar.Depth(100))

	// Single NACK -> 1, decays at +6 s.
	ar.OnNACK(1, 1_000)
	require.Equal(t, uint8(1), ar.Depth(1_000))
	require.Equal(t, uint8(1), ar.Depth(6_999))
	require.Equal(t, uint8(0), ar.Depth(7_000))

	// Two single NACKs within 1 s -> 2; burst tiers expire independently (4 s vs 6 s).
	ar.OnNACK(1, 10_000)
	require.Equal(t, uint8(1), ar.Depth(10_000))
	ar.OnNACK(1, 10_400)
	require.Equal(t, uint8(2), ar.Depth(10_400))
	require.Equal(t, uint8(2), ar.Depth(14_399))
	require.Equal(t, uint8(1), ar.Depth(14_400))
	require.Equal(t, uint8(1), ar.Depth(16_399))
	require.Equal(t, uint8(0), ar.Depth(16_400))

	// Burst NACK (3) -> 3; later single NACK only refreshes tier 1 and must not pin tier 3.
	ar.OnNACK(3, 30_000)
	require.Equal(t, uint8(3), ar.Depth(30_000))
	ar.OnNACK(1, 33_000)
	require.Equal(t, uint8(3), ar.Depth(33_999))
	require.Equal(t, uint8(1), ar.Depth(34_000))
	require.Equal(t, uint8(1), ar.Depth(38_999))
	require.Equal(t, uint8(0), ar.Depth(39_000))

	// Backwards clock safe + long jump collapses to 0.
	ar.OnNACK(3, 40_000)
	require.Equal(t, uint8(3), ar.Depth(39_000))
	require.Equal(t, uint8(1), ar.Depth(44_000))
	require.Equal(t, uint8(0), ar.Depth(46_000))
	ar.OnNACK(3, 50_000)
	require.Equal(t, uint8(0), ar.Depth(80_000))

	// RR fraction_lost thresholds + reset + uplink drop.
	ar.OnReceiverReport(12, 90_000)
	require.Equal(t, uint8(1), ar.Depth(90_000))
	ar.OnReceiverReport(25, 90_500)
	require.Equal(t, uint8(2), ar.Depth(90_500))
	ar.OnReceiverReport(26, 91_000)
	require.Equal(t, uint8(3), ar.Depth(91_000))
	ar.Reset()
	require.Equal(t, uint8(0), ar.Depth(91_000))
	ar.OnUplinkDrop(95_000)
	require.Equal(t, uint8(1), ar.Depth(95_000))
}

func TestRTXHistoryMarkNACKed(t *testing.T) {
	var h RTXHistory
	h.Store(10, 9600, false, []byte("pkt"))
	require.True(t, h.MarkNACKed(10))
	require.False(t, h.MarkNACKed(10))
	require.False(t, h.MarkNACKed(11))
	h.Store(74, 71040, false, []byte("new"))
	require.True(t, h.MarkNACKed(74))
	require.False(t, h.MarkNACKed(10))
	h.Reset()
	require.False(t, h.MarkNACKed(74))
}
