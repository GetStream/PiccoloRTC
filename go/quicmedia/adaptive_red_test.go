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

	// Two single NACKs within 1 s -> 2, decays 2 -> 1 -> 0.
	ar.OnNACK(1, 10_000)
	require.Equal(t, uint8(1), ar.Depth(10_000))
	ar.OnNACK(1, 10_400)
	require.Equal(t, uint8(2), ar.Depth(10_400))
	require.Equal(t, uint8(2), ar.Depth(16_399))
	require.Equal(t, uint8(1), ar.Depth(16_400))
	require.Equal(t, uint8(1), ar.Depth(22_399))
	require.Equal(t, uint8(0), ar.Depth(22_400))

	// Burst NACK (>= 2) -> 2 directly; backwards clock safe.
	ar.OnNACK(2, 30_000)
	require.Equal(t, uint8(2), ar.Depth(29_000))
	require.Equal(t, uint8(0), ar.Depth(50_000))

	// RR fraction_lost thresholds + reset + uplink drop.
	ar.OnReceiverReport(25, 60_000)
	require.Equal(t, uint8(1), ar.Depth(60_000))
	ar.OnReceiverReport(26, 61_000)
	require.Equal(t, uint8(2), ar.Depth(61_000))
	ar.Reset()
	require.Equal(t, uint8(0), ar.Depth(61_000))
	ar.OnUplinkDrop(70_000)
	require.Equal(t, uint8(1), ar.Depth(70_000))
}
