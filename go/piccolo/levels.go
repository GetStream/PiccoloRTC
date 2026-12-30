package piccolo

import (
	"cmp"
	"math"
	"slices"
	"time"
)

const (
	// DefaultAudioLevelInterval is the default callback interval when interval <= 0.
	DefaultAudioLevelInterval = 100 * time.Millisecond
	// MinAudioLevelInterval is the minimum supported callback interval.
	MinAudioLevelInterval = 20 * time.Millisecond
	// MaxAudioLevelInterval is the maximum supported callback interval.
	MaxAudioLevelInterval = 2 * time.Second
	// DefaultAudioLevelExtID is the default RFC 8285 ID for RFC 6464 ssrc-audio-level.
	DefaultAudioLevelExtID uint8   = 1
	audioLevelExtHoldMs    uint64  = 500
	maxAudioLevelTracks            = 256
	defaultNoiseFloorDBov  float32 = 65.0
	minNoiseFloorDBov      float32 = 46.0
	maxNoiseFloorDBov      float32 = 75.0
	speechEnterFrames      uint32  = 2
)

// AudioLevel is a smoothed per-participant/per-track audio level sample.
type AudioLevel struct {
	ParticipantID uint32
	UserID        string
	SessionID     string
	TrackID       uint32
	SSRC          uint32
	Level         float32 // perceptual normalized [0.0, 1.0] (60 dB floor)
	DBov          uint8   // 0 = loudest (0 dBov), 127 = silence
	IsSpeaking    bool
	IsLocal       bool
	FromExtension bool
}

// AudioLevelDecoder is an optional caller-supplied PCM decoder (e.g. wrapping
// github.com/thesyncim/gopus) used only when RFC 6464 header extensions are absent.
// Implementations must not re-enter Call audio-level configuration or participant
// mute methods from inside DecodePCM or RemoveSSRC.
type AudioLevelDecoder interface {
	DecodePCM(ssrc uint32, payloadType uint8, payload []byte, dst []float32) (int, error)
	RemoveSSRC(ssrc uint32)
}

// 128-entry LUT mapping dBov attenuation (0..=127) to linear RMS (10^(-d/20)).
var dbovRMS = [128]float32{
	1.00000000, 0.89125094, 0.79432823, 0.70794578, 0.63095734, 0.56234133,
	0.50118723, 0.44668359, 0.39810717, 0.35481339, 0.31622777, 0.28183829,
	0.25118864, 0.22387211, 0.19952623, 0.17782794, 0.15848932, 0.14125375,
	0.12589254, 0.11220185, 0.10000000, 0.08912509, 0.07943282, 0.07079458,
	0.06309573, 0.05623413, 0.05011872, 0.04466836, 0.03981072, 0.03548134,
	0.03162278, 0.02818383, 0.02511886, 0.02238721, 0.01995262, 0.01778279,
	0.01584893, 0.01412538, 0.01258925, 0.01122018, 0.01000000, 0.00891251,
	0.00794328, 0.00707946, 0.00630957, 0.00562341, 0.00501187, 0.00446684,
	0.00398107, 0.00354813, 0.00316228, 0.00281838, 0.00251189, 0.00223872,
	0.00199526, 0.00177828, 0.00158489, 0.00141254, 0.00125893, 0.00112202,
	0.00100000, 0.00089125, 0.00079433, 0.00070795, 0.00063096, 0.00056234,
	0.00050119, 0.00044668, 0.00039811, 0.00035481, 0.00031623, 0.00028184,
	0.00025119, 0.00022387, 0.00019953, 0.00017783, 0.00015849, 0.00014125,
	0.00012589, 0.00011220, 0.00010000, 0.00008913, 0.00007943, 0.00007079,
	0.00006310, 0.00005623, 0.00005012, 0.00004467, 0.00003981, 0.00003548,
	0.00003162, 0.00002818, 0.00002512, 0.00002239, 0.00001995, 0.00001778,
	0.00001585, 0.00001413, 0.00001259, 0.00001122, 0.00001000, 0.00000891,
	0.00000794, 0.00000708, 0.00000631, 0.00000562, 0.00000501, 0.00000447,
	0.00000398, 0.00000355, 0.00000316, 0.00000282, 0.00000251, 0.00000224,
	0.00000200, 0.00000178, 0.00000158, 0.00000141, 0.00000126, 0.00000112,
	0.00000100, 0.00000089, 0.00000079, 0.00000071, 0.00000063, 0.00000056,
	0.00000050, 0.0,
}

func dbovToEnergy(dbov uint8) float32 {
	if dbov > 127 {
		dbov = 127
	}
	r := dbovRMS[dbov]
	return r * r
}

func rmsToDBov(rms float32) float32 {
	if math.IsNaN(float64(rms)) || math.IsInf(float64(rms), 0) || rms <= 0 {
		return 127.0
	}
	if rms >= 1.0 {
		return 0.0
	}
	if rms <= dbovRMS[126] {
		return 127.0
	}
	lo, hi := 0, 126
	for lo+1 < hi {
		mid := (lo + hi) >> 1
		if dbovRMS[mid] <= rms {
			hi = mid
		} else {
			lo = mid
		}
	}
	upper := dbovRMS[lo]
	lower := dbovRMS[hi]
	return float32(lo) + (upper-rms)/(upper-lower)
}

func dbovToLevel(dbovF float32) float32 {
	v := (60.0 - dbovF) / 60.0
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func computePCMRMS(pcm []float32) float32 {
	if len(pcm) == 0 {
		return 0
	}
	var sum float64
	for _, s := range pcm {
		f := float64(s)
		sum += f * f
	}
	mean := sum / float64(len(pcm))
	if math.IsInf(mean, 1) {
		return 1
	}
	if math.IsNaN(mean) || mean <= 0 {
		return 0
	}
	rms := math.Sqrt(mean)
	if rms > 1 {
		return 1
	}
	return float32(rms)
}

type levelOutput struct {
	level         float32
	dbov          uint8
	isSpeaking    bool
	fromExtension bool
}

type levelTracker struct {
	energySum        float32
	frameCount       uint32
	extFrames        uint32
	voiceVotes       uint32
	lastExtMs        uint64
	smoothed         float32
	isSpeaking       bool
	speechFrames     uint32
	peakSpeechFrames uint32
	silenceMs        uint32
	noiseFloorDBov   float32
	emittedActive    bool
	lastFromExt      bool
}

func (t *levelTracker) noiseFloor() float32 {
	if t.noiseFloorDBov <= 0 {
		return defaultNoiseFloorDBov
	}
	return t.noiseFloorDBov
}

func (t *levelTracker) enterThresholds() (float32, float32) {
	nf := t.noiseFloor()
	enter := min(max(nf-10.0, 34.0), 45.0)
	enterVoice := min(max(nf-6.0, 40.0), 55.0)
	return enter, enterVoice
}

func (t *levelTracker) holdThresholds() (float32, float32) {
	nf := t.noiseFloor()
	hold := min(max(nf-6.0, 38.0), 55.0)
	holdVoice := min(max(nf-3.0, 42.0), 60.0)
	return hold, holdVoice
}

func (t *levelTracker) recordSpeechFrame(loud bool) {
	if loud {
		t.speechFrames++
		if t.speechFrames > t.peakSpeechFrames {
			t.peakSpeechFrames = t.speechFrames
		}
	} else {
		t.speechFrames = 0
	}
}

func (t *levelTracker) recordExt(dbov uint8, voice bool, nowMs uint64) {
	if dbov > 127 {
		dbov = 127
	}
	t.energySum += dbovToEnergy(dbov)
	t.frameCount++
	t.extFrames++
	if voice {
		t.voiceVotes++
	}
	enterDBov, enterVoiceDBov := t.enterThresholds()
	dbovF := float32(dbov)
	t.recordSpeechFrame(dbovF <= enterDBov || (voice && dbovF <= enterVoiceDBov))
	if nowMs == 0 {
		t.lastExtMs = 1
	} else {
		t.lastExtMs = nowMs
	}
}

func (t *levelTracker) usingExt(nowMs uint64) bool {
	if t.lastExtMs == 0 || nowMs < t.lastExtMs {
		return false
	}
	return nowMs-t.lastExtMs <= audioLevelExtHoldMs
}

func (t *levelTracker) recordRMS(rms float32) {
	if math.IsNaN(float64(rms)) || math.IsInf(float64(rms), 0) || rms < 0 {
		rms = 0
	} else if rms > 1 {
		rms = 1
	}
	t.energySum += rms * rms
	t.frameCount++
	enterDBov, _ := t.enterThresholds()
	t.recordSpeechFrame(rmsToDBov(rms) <= enterDBov)
}

func (t *levelTracker) forceSilence() {
	t.energySum = 0
	t.frameCount = 0
	t.extFrames = 0
	t.voiceVotes = 0
	t.smoothed = 0
	t.isSpeaking = false
	t.speechFrames = 0
	t.peakSpeechFrames = 0
	t.silenceMs = 0
	t.lastFromExt = false
}

func (t *levelTracker) flush(dtMs uint32) (levelOutput, bool) {
	frames := t.frameCount
	rawDBovF := float32(127.0)
	var rawLevel float32
	var fromExt, extVoice bool
	if frames > 0 {
		meanEnergy := float64(t.energySum) / float64(frames)
		if meanEnergy < 0 {
			meanEnergy = 0
		}
		rawDBovF = rmsToDBov(float32(math.Sqrt(meanEnergy)))
		rawLevel = dbovToLevel(rawDBovF)
		fromExt = t.extFrames > 0
		extVoice = t.extFrames > 0 && uint64(t.voiceVotes)*2 >= uint64(t.extFrames)
	}
	peakFrames := t.peakSpeechFrames
	t.peakSpeechFrames = 0
	if frames == 0 {
		t.speechFrames = 0
	}
	t.energySum = 0
	t.frameCount = 0
	t.extFrames = 0
	t.voiceVotes = 0

	dt := float32(dtMs)
	if dt < 1 {
		dt = 1
	} else if dt > 2000 {
		dt = 2000
	}
	if frames > 0 && rawDBovF < 120.0 {
		nf := t.noiseFloor()
		if rawDBovF > nf {
			target := min(rawDBovF, maxNoiseFloorDBov)
			a := dt / (400.0 + dt)
			nf += a * (target - nf)
		} else if rawDBovF >= minNoiseFloorDBov {
			a := dt / (1200.0 + dt)
			nf += a * (rawDBovF - nf)
		}
		t.noiseFloorDBov = nf
	}
	tau := float32(200.0)
	if rawLevel > t.smoothed {
		tau = 35.0
	}
	alpha := dt / (tau + dt)
	t.smoothed += alpha * (rawLevel - t.smoothed)
	if t.smoothed < 0.005 {
		t.smoothed = 0
	}

	holdDBov, holdVoiceDBov := t.holdThresholds()
	aboveHold := rawDBovF <= holdDBov || (extVoice && rawDBovF <= holdVoiceDBov)

	if !t.isSpeaking {
		if peakFrames >= speechEnterFrames {
			t.isSpeaking = true
			t.silenceMs = 0
		}
	} else if aboveHold {
		t.silenceMs = 0
	} else {
		t.silenceMs += dtMs
		if t.silenceMs >= 300 {
			t.isSpeaking = false
			t.speechFrames = 0
			t.silenceMs = 0
		}
	}

	dbov := uint8(127)
	if t.smoothed > 0 {
		v := 60.0*(1.0-t.smoothed) + 0.5
		if v < 0 {
			dbov = 0
		} else if v > 127 {
			dbov = 127
		} else {
			dbov = uint8(v)
		}
	}

	if t.smoothed > 0 || t.isSpeaking {
		t.emittedActive = true
		if frames > 0 {
			t.lastFromExt = fromExt
		}
		return levelOutput{
			level:         t.smoothed,
			dbov:          dbov,
			isSpeaking:    t.isSpeaking,
			fromExtension: t.lastFromExt,
		}, true
	}
	if t.emittedActive {
		t.emittedActive = false
		t.lastFromExt = false
		return levelOutput{
			level: 0,
			dbov:  127,
		}, true
	}
	return levelOutput{}, false
}

type levelKey struct {
	participantID uint32
	trackID       uint32
}

type remoteLevelEntry struct {
	key       levelKey
	ssrc      uint32
	sessionID string
	tracker   levelTracker
}

type levelMeter struct {
	local   levelTracker
	remote  map[levelKey]*remoteLevelEntry
	removed []AudioLevel
}

func (m *levelMeter) ensureRemote(pid, tid, ssrc uint32, sessionID string) (*remoteLevelEntry, uint32) {
	if m.remote == nil {
		m.remote = make(map[levelKey]*remoteLevelEntry)
	}
	var displaced uint32
	k := levelKey{participantID: pid, trackID: tid}
	e := m.remote[k]
	if e == nil {
		if len(m.remote) >= maxAudioLevelTracks {
			for oldKey, old := range m.remote {
				displaced = old.ssrc
				if old.tracker.emittedActive {
					m.queueRemoved(old)
				}
				delete(m.remote, oldKey)
				break
			}
		}
		e = &remoteLevelEntry{key: k, ssrc: ssrc, sessionID: sessionID}
		m.remote[k] = e
	} else {
		if ssrc != 0 {
			if e.ssrc != 0 && e.ssrc != ssrc {
				displaced = e.ssrc
			}
			e.ssrc = ssrc
		}
		if sessionID != "" {
			e.sessionID = sessionID
		}
	}
	return e, displaced
}

func (m *levelMeter) queueRemoved(e *remoteLevelEntry) {
	if !e.tracker.emittedActive {
		return
	}
	for _, r := range m.removed {
		if !r.IsLocal && r.ParticipantID == e.key.participantID && r.TrackID == e.key.trackID {
			return
		}
	}
	m.removed = append(m.removed, AudioLevel{
		ParticipantID: e.key.participantID,
		SessionID:     e.sessionID,
		TrackID:       e.key.trackID,
		SSRC:          e.ssrc,
		Level:         0,
		DBov:          127,
	})
}

func (m *levelMeter) isUsingExt(pid, tid uint32, nowMs uint64) bool {
	if m.remote == nil {
		return false
	}
	e := m.remote[levelKey{participantID: pid, trackID: tid}]
	return e != nil && e.tracker.usingExt(nowMs)
}

func (m *levelMeter) tracksSSRC(pid, tid, ssrc uint32) bool {
	if m.remote == nil || ssrc == 0 {
		return false
	}
	e := m.remote[levelKey{participantID: pid, trackID: tid}]
	return e != nil && e.ssrc == ssrc
}

func (m *levelMeter) hasSSRC(ssrc uint32) bool {
	if ssrc == 0 || len(m.remote) == 0 {
		return false
	}
	for _, e := range m.remote {
		if e.ssrc == ssrc {
			return true
		}
	}
	return false
}

func (m *levelMeter) recordExt(pid, tid, ssrc uint32, sessionID string, dbov uint8, voice bool, nowMs uint64) uint32 {
	e, displaced := m.ensureRemote(pid, tid, ssrc, sessionID)
	e.tracker.recordExt(dbov, voice, nowMs)
	return displaced
}

func (m *levelMeter) recordRMS(pid, tid, ssrc uint32, sessionID string, rms float32, checkExt bool, nowMs uint64) uint32 {
	if checkExt && m.isUsingExt(pid, tid, nowMs) {
		return 0
	}
	e, displaced := m.ensureRemote(pid, tid, ssrc, sessionID)
	e.tracker.recordRMS(rms)
	return displaced
}

func (m *levelMeter) recordLocalRMS(rms float32) {
	m.local.recordRMS(rms)
}

func (m *levelMeter) forceLocalSilence() {
	m.local.forceSilence()
}

func (m *levelMeter) removeSession(sessionID string) []uint32 {
	if sessionID == "" || len(m.remote) == 0 {
		return nil
	}
	var ssrcs []uint32
	for k, e := range m.remote {
		if e.sessionID == sessionID {
			if e.ssrc != 0 {
				ssrcs = append(ssrcs, e.ssrc)
			}
			m.queueRemoved(e)
			delete(m.remote, k)
		}
	}
	return ssrcs
}

func (m *levelMeter) retainActive(activeSessions map[string]struct{}, activeIDs map[uint32]struct{}) []uint32 {
	if len(m.remote) == 0 {
		return nil
	}
	var ssrcs []uint32
	for k, e := range m.remote {
		var ok bool
		if e.sessionID != "" {
			_, ok = activeSessions[e.sessionID]
		} else {
			_, ok = activeIDs[e.key.participantID]
		}
		if !ok {
			if e.ssrc != 0 {
				ssrcs = append(ssrcs, e.ssrc)
			}
			m.queueRemoved(e)
			delete(m.remote, k)
		}
	}
	return ssrcs
}

func (m *levelMeter) allSSRCs() []uint32 {
	if len(m.remote) == 0 {
		return nil
	}
	out := make([]uint32, 0, len(m.remote))
	for _, e := range m.remote {
		if e.ssrc != 0 {
			out = append(out, e.ssrc)
		}
	}
	return out
}

func (m *levelMeter) reset() {
	m.local = levelTracker{}
	clear(m.remote)
	m.removed = m.removed[:0]
}

func (m *levelMeter) flush(dtMs uint32, localPID uint32, localSID string, localTrackID uint32, localSSRC uint32) []AudioLevel {
	var out []AudioLevel
	if lv, ok := m.local.flush(dtMs); ok {
		out = append(out, AudioLevel{
			ParticipantID: localPID,
			SessionID:     localSID,
			TrackID:       localTrackID,
			SSRC:          localSSRC,
			Level:         lv.level,
			DBov:          lv.dbov,
			IsSpeaking:    lv.isSpeaking,
			IsLocal:       true,
		})
	}
	for _, e := range m.remote {
		if lv, ok := e.tracker.flush(dtMs); ok {
			out = append(out, AudioLevel{
				ParticipantID: e.key.participantID,
				SessionID:     e.sessionID,
				TrackID:       e.key.trackID,
				SSRC:          e.ssrc,
				Level:         lv.level,
				DBov:          lv.dbov,
				IsSpeaking:    lv.isSpeaking,
				FromExtension: lv.fromExtension,
			})
		}
	}
	for _, rem := range m.removed {
		dup := false
		for _, cur := range out {
			if !cur.IsLocal && cur.ParticipantID == rem.ParticipantID && cur.TrackID == rem.TrackID {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, rem)
		}
	}
	m.removed = m.removed[:0]
	return out
}

func sortAudioLevels(out []AudioLevel) {
	if len(out) <= 1 {
		return
	}
	slices.SortFunc(out, func(a, b AudioLevel) int {
		if c := cmp.Compare(b.Level, a.Level); c != 0 {
			return c
		}
		if a.IsLocal != b.IsLocal {
			if a.IsLocal {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(a.ParticipantID, b.ParticipantID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.TrackID, b.TrackID); c != 0 {
			return c
		}
		return cmp.Compare(a.SSRC, b.SSRC)
	})
}

func clampAudioLevelInterval(interval time.Duration) time.Duration {
	if interval <= 0 {
		return DefaultAudioLevelInterval
	}
	if interval < MinAudioLevelInterval {
		return MinAudioLevelInterval
	}
	if interval > MaxAudioLevelInterval {
		return MaxAudioLevelInterval
	}
	return interval
}
