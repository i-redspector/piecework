package piecework

import (
	"math/rand/v2"
	"slices"
)

func (t *Torrent) unchoked() int {
	n := 0
	for p := range t.peers {
		if !p.amChoking && !p.closed {
			n++
		}
	}
	return n
}

// rechoke chooses who can download from us. All places but one go to the peers
// that send us most, so it pays to send something back. When the torrent is
// complete, they go to those that download fastest.
//
// The last place is for an optimistic unchoke: some peer gets a chance whatever
// it has done, and another one if rotate is set. That is how new peers get their
// first pieces, and how we find out who would be faster.
func (t *Torrent) rechoke(rotate bool) {
	var list []*peer
	for p := range t.peers {
		if p.peerInterested && !p.closed {
			list = append(list, p)
		}
	}
	rand.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
	complete := t.nhave == t.info.NumPieces()
	rate := func(p *peer) float64 {
		if complete {
			return p.up.rate
		}
		if p.snubbed {
			return -1
		}
		return p.down.rate
	}
	slices.SortStableFunc(list, func(a, b *peer) int {
		if x, y := rate(a), rate(b); x != y {
			if x > y {
				return -1
			}
			return 1
		}
		return 0
	})

	slots := t.c.cfg.UploadSlots
	best := list[:min(len(list), slots-1)]
	rest := list[len(best):]
	if rotate || t.optimistic == nil || !slices.Contains(rest, t.optimistic) {
		t.optimistic = nil
		if len(rest) > 0 {
			// Whoever is new has waited least, but also needs it most.
			var pool []*peer
			for _, p := range rest {
				pool = append(pool, p)
				if p.nhas == 0 {
					pool = append(pool, p, p)
				}
			}
			t.optimistic = pool[rand.IntN(len(pool))]
		}
	}
	for p := range t.peers {
		if p.amChoking || p == t.optimistic || slices.Contains(best, p) {
			continue
		}
		p.choke(true)
	}
	for _, p := range best {
		p.choke(false)
	}
	if t.optimistic != nil {
		t.optimistic.choke(false)
	}
}
