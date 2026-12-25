package quicmedia

const (
	AdaptiveREDMaxDepth      = 3
	AdaptiveREDBurstWindowMs = uint64(1_000)
	AdaptiveREDHoldMs        = uint64(6_000)
	AdaptiveREDMedLossFrac   = uint8(13) // >= 5.1% RFC 3550 fraction_lost / 256
	AdaptiveREDHighLossFrac  = uint8(26) // >= 10.2% RFC 3550 fraction_lost / 256
)

// AdaptiveRED tracks RFC 2198 redundant block depth (0, 1, or 2) from loss signals.
// It starts at 0 on clean links, steps up immediately on NACK, RTCP RR fraction_lost,
// or uplink drops, and decays one level per clean AdaptiveREDHoldMs interval.
type AdaptiveRED struct {
	depth          uint8
	hasLoss        bool
	nacksInWindow  uint8
	windowStartMs  uint64
	lastLossMs     uint64
	lastStepDownMs uint64
}

func (a *AdaptiveRED) OnNACK(lostCount int, nowMs uint64) {
	if lostCount <= 0 {
		return
	}
	if a.nacksInWindow == 0 || subSatU64(nowMs, a.windowStartMs) > AdaptiveREDBurstWindowMs {
		a.windowStartMs = nowMs
		a.nacksInWindow = 1
	} else if a.nacksInWindow < 255 {
		a.nacksInWindow++
	}
	target := uint8(1)
	if lostCount >= 3 || a.nacksInWindow >= 4 {
		target = AdaptiveREDMaxDepth
	} else if lostCount >= 2 || a.nacksInWindow >= 2 {
		target = 2
	}
	if target > a.depth {
		a.depth = target
	}
	a.hasLoss = true
	a.lastLossMs = nowMs
	a.lastStepDownMs = nowMs
}

func (a *AdaptiveRED) OnReceiverReport(fractionLost uint8, nowMs uint64) {
	if fractionLost == 0 {
		return
	}
	target := uint8(1)
	if fractionLost >= AdaptiveREDHighLossFrac {
		target = AdaptiveREDMaxDepth
	} else if fractionLost >= AdaptiveREDMedLossFrac {
		target = 2
	}
	if target > a.depth {
		a.depth = target
	}
	a.hasLoss = true
	a.lastLossMs = nowMs
	a.lastStepDownMs = nowMs
}

func (a *AdaptiveRED) OnUplinkDrop(nowMs uint64) {
	a.OnNACK(1, nowMs)
}

func (a *AdaptiveRED) Depth(nowMs uint64) uint8 {
	if a.depth > 0 && a.hasLoss &&
		subSatU64(nowMs, a.lastLossMs) >= AdaptiveREDHoldMs &&
		subSatU64(nowMs, a.lastStepDownMs) >= AdaptiveREDHoldMs {
		elapsed := subSatU64(nowMs, a.lastStepDownMs)
		steps := elapsed / AdaptiveREDHoldMs
		if steps > uint64(a.depth) {
			steps = uint64(a.depth)
		}
		a.depth -= uint8(steps)
		a.lastStepDownMs += steps * AdaptiveREDHoldMs
	}
	return a.depth
}

func (a *AdaptiveRED) Reset() {
	*a = AdaptiveRED{}
}

func subSatU64(a, b uint64) uint64 {
	if a > b {
		return a - b
	}
	return 0
}
