package quicmedia

const (
	AdaptiveREDMaxDepth      = 3
	AdaptiveREDBurstWindowMs = uint64(1_000)
	AdaptiveREDHoldMs        = uint64(6_000)
	AdaptiveREDBurstHoldMs   = uint64(4_000)
	AdaptiveREDMedLossFrac   = uint8(13) // >= 5.1% RFC 3550 fraction_lost / 256
	AdaptiveREDHighLossFrac  = uint8(26) // >= 10.2% RFC 3550 fraction_lost / 256
)

// AdaptiveRED tracks RFC 2198 redundant block depth (0..=3) from loss signals.
// It starts at 0 on clean links, escalates immediately on NACK or RTCP RR
// fraction_lost, and holds each depth tier independently so a single isolated
// loss never pins burst depth indefinitely.
type AdaptiveRED struct {
	tierUntilMs   [AdaptiveREDMaxDepth]uint64
	nacksInWindow uint8
	windowStartMs uint64
}

func (a *AdaptiveRED) expire(nowMs uint64) {
	for i := range a.tierUntilMs {
		if a.tierUntilMs[i] != 0 && nowMs >= a.tierUntilMs[i] {
			a.tierUntilMs[i] = 0
		}
	}
}

func (a *AdaptiveRED) raiseTo(target uint8, nowMs uint64) {
	if target > AdaptiveREDMaxDepth {
		target = AdaptiveREDMaxDepth
	}
	for d := uint8(1); d <= target; d++ {
		hold := AdaptiveREDHoldMs
		if d > 1 {
			hold = AdaptiveREDBurstHoldMs
		}
		until := nowMs + hold
		if until > a.tierUntilMs[d-1] {
			a.tierUntilMs[d-1] = until
		}
	}
}

func (a *AdaptiveRED) OnNACK(lostCount int, nowMs uint64) {
	if lostCount <= 0 {
		return
	}
	a.expire(nowMs)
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
	a.raiseTo(target, nowMs)
}

func (a *AdaptiveRED) OnReceiverReport(fractionLost uint8, nowMs uint64) {
	if fractionLost == 0 {
		return
	}
	a.expire(nowMs)
	target := uint8(1)
	if fractionLost >= AdaptiveREDHighLossFrac {
		target = AdaptiveREDMaxDepth
	} else if fractionLost >= AdaptiveREDMedLossFrac {
		target = 2
	}
	a.raiseTo(target, nowMs)
}

func (a *AdaptiveRED) OnUplinkDrop(nowMs uint64) {
	a.OnNACK(1, nowMs)
}

func (a *AdaptiveRED) Depth(nowMs uint64) uint8 {
	a.expire(nowMs)
	var d uint8
	for i, until := range a.tierUntilMs {
		if until > nowMs {
			d = uint8(i + 1)
		}
	}
	return d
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
