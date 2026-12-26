package piecework

import (
	"testing"
	"time"
)

// BenchmarkLoopback sends a file from one client to another on this machine.
func BenchmarkLoopback(b *testing.B) {
	const size = 1 << 30
	dir, tor := content(b, 1<<20, size)
	b.SetBytes(size)
	for b.Loop() {
		b.StopTimer()
		seed := start(b, nil, dir)
		s := add(b, seed, tor)
		s.Wait(b.Context())
		for !s.complete() || s.Stats().Checking {
			time.Sleep(time.Millisecond)
		}
		c := start(b, nil, b.TempDir())
		b.StartTimer()
		x := add(b, c, tor, seed)
		wait(b, x, time.Minute)
		b.StopTimer()
		c.Close()
		seed.Close()
		b.StartTimer()
	}
}
