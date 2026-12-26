package piecework

import (
	"math/rand/v2"
	"slices"
	"testing"
)

func (p *picker) check(t *testing.T) {
	t.Helper()
	for i, x := range p.pos {
		if x >= 0 && p.order[x] != int32(i) {
			t.Fatalf("piece %d is not at %d", i, x)
		}
	}
	start := int32(0)
	for g, end := range p.end {
		for _, i := range p.order[start:end] {
			if p.avail[i] != int32(g) {
				t.Fatalf("piece %d with availability %d is in group %d", i, p.avail[i], g)
			}
		}
		start = end
	}
	if start != int32(len(p.order)) {
		t.Fatalf("groups end at %d of %d", start, len(p.order))
	}
}

func TestPicker(t *testing.T) {
	const n = 50
	p := newPicker(n)
	in := map[int]bool{}
	avail := make([]int32, n)
	for range 20000 {
		i := rand.IntN(n)
		switch rand.IntN(4) {
		case 0:
			p.inc(i)
			avail[i]++
		case 1:
			if avail[i] > 0 {
				p.dec(i)
				avail[i]--
			}
		case 2:
			if !in[i] {
				p.add(i)
				in[i] = true
			}
		case 3:
			if in[i] {
				p.remove(i)
				delete(in, i)
			}
		}
		p.check(t)
		if len(p.order) != len(in) || !slices.Equal(p.avail, avail) {
			t.Fatal("something is missing")
		}
		odd := func(i int) bool { return i%2 == 1 }
		best := int32(1 << 30)
		for i := range in {
			if odd(i) {
				best = min(best, avail[i])
			}
		}
		if got, ok := p.next(false, odd); ok != (best < 1<<30) || ok && (avail[got] != best || !odd(got) || !in[got]) {
			t.Fatalf("got piece %d, %v", got, ok)
		}
		if got, ok := p.next(true, odd); ok && (!odd(got) || !in[got]) {
			t.Fatalf("got piece %d, %v", got, ok)
		}
	}
}
