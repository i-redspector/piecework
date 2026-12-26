package piecework

import (
	"context"
	"sync"
	"time"
)

// limiter holds traffic below a rate. Nil has no limit.
type limiter struct {
	rate float64 // bytes per second

	mu   sync.Mutex
	free time.Time // when everything allowed so far has passed
}

func newLimiter(rate int) *limiter {
	if rate <= 0 {
		return nil
	}
	return &limiter{rate: float64(rate)}
}

// wait returns when n more bytes may pass.
func (l *limiter) wait(ctx context.Context, n int) {
	if l == nil {
		return
	}
	l.mu.Lock()
	now := time.Now()
	if l.free.Before(now) {
		l.free = now
	}
	d := l.free.Sub(now)
	l.free = l.free.Add(time.Duration(float64(n) / l.rate * float64(time.Second)))
	l.mu.Unlock()
	if d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
		}
	}
}

// meter measures a rate. It is told about bytes and has to be updated each
// second.
type meter struct {
	total int64
	last  int64
	rate  float64 // bytes per second, over about ten seconds
	now   float64 // the same for the last second
}

func (m *meter) add(n int) { m.total += int64(n) }

func (m *meter) tick() {
	m.now = float64(m.total - m.last)
	m.last = m.total
	m.rate += (m.now - m.rate) / 10
}
