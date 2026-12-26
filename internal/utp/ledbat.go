package utp

import "time"

const (
	// target is how long packets may wait in the queue of the slowest link
	// because of us.
	target = 100 * time.Millisecond
	// maxGrowth is how many bytes the window grows in a round trip at most, once
	// it is about right.
	maxGrowth = 3000

	minWindow = 2 * maxPayload
	maxWindow = 8 << 20
)

// ledbat is the congestion control. It decides how much can be on the way.
//
// The other side sends back how long each packet took. The clocks of both sides
// differ, so the number means nothing alone. But the smallest one of the last
// minutes is from a packet that found all queues empty, and what others took
// longer is the time in queues.
type ledbat struct {
	window float64 // bytes
	slow   bool    // slow start: the window still doubles in each round trip
	thresh float64 // where slow start ends, half of what was too much the last time

	base    [3]uint32 // smallest delay of this and the previous minutes
	bases   int
	minute  time.Time // when base[0] began
	samples [4]uint32 // the last delays
	n       int
}

func (l *ledbat) init() {
	l.window = 10 * maxPayload
	l.slow, l.thresh = true, maxWindow
}

// before compares times that wrap around.
func before(a, b uint32) bool { return int32(a-b) < 0 }

// queued returns how long packets wait in queues, given another delay.
func (l *ledbat) queued(sample uint32, now time.Time) time.Duration {
	if l.bases == 0 || now.Sub(l.minute) > time.Minute {
		copy(l.base[1:], l.base[:])
		l.base[0] = sample
		l.bases = min(l.bases+1, len(l.base))
		l.minute = now
	} else if before(sample, l.base[0]) {
		l.base[0] = sample
	}
	base := l.base[0]
	for _, b := range l.base[:l.bases] {
		if before(b, base) {
			base = b
		}
	}
	// One packet can be late for other reasons, so the best of a few counts.
	l.samples[l.n%len(l.samples)] = sample
	l.n++
	best := sample
	for _, s := range l.samples[:min(l.n, len(l.samples))] {
		if before(s, best) {
			best = s
		}
	}
	return time.Duration(best-base) * time.Microsecond
}

// acked is called when bytes have arrived. Before that, flying bytes were on the
// way.
func (l *ledbat) acked(bytes, flying int, sample uint32, now time.Time) {
	wait := time.Duration(0)
	if sample != 0 {
		wait = l.queued(sample, now)
	}
	full := float64(flying+maxPayload) > l.window // otherwise it was not the limit
	if l.slow {
		if wait < target/2 {
			if full {
				l.window = min(l.window+float64(bytes), l.thresh)
			}
			l.slow = l.window < l.thresh
			return
		}
		l.slow = false
	}
	off := max(-1, float64(target-wait)/float64(target))
	if off > 0 && !full {
		return
	}
	share := min(1, float64(bytes)/l.window)
	l.window = min(max(l.window+maxGrowth*off*share, minWindow), maxWindow)
}

// lost is called once for all packets that got lost together.
func (l *ledbat) lost() {
	l.slow = false
	l.window = max(l.window/2, minWindow)
}

// timedOut is called when nothing has come back for a long time.
func (l *ledbat) timedOut() {
	l.thresh = max(l.window/2, minWindow)
	l.window = minWindow
	l.slow = l.window < l.thresh
}
