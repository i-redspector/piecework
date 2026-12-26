package piecework

import "math/rand/v2"

// picker chooses which piece to start next. It has all pieces that are neither
// there nor being downloaded, sorted by how many peers have them.
//
// The pieces are in groups with the same availability. When it changes by one,
// the piece only has to move across the border of its group, so a Have message
// costs a swap and not another sort.
type picker struct {
	order []int32 // pieces, those that few peers have come first
	pos   []int32 // where a piece is in order, -1 if it isn't
	avail []int32 // how many peers have a piece, without those that have all
	end   []int32 // where the group for each availability ends in order
}

func newPicker(n int) *picker {
	p := &picker{pos: make([]int32, n), avail: make([]int32, n), end: []int32{0}}
	for i := range p.pos {
		p.pos[i] = -1
	}
	return p
}

func (p *picker) swap(i, j int32) {
	a, b := p.order[i], p.order[j]
	p.order[i], p.order[j] = b, a
	p.pos[b], p.pos[a] = i, j
}

// shuffle puts the piece at i in a random place of the group g. Otherwise all
// peers would download equally rare pieces in the same order and had nothing to
// exchange.
func (p *picker) shuffle(i int32, g int) {
	start := int32(0)
	if g > 0 {
		start = p.end[g-1]
	}
	p.swap(i, start+rand.Int32N(p.end[g]-start))
}

func (p *picker) grow(g int) {
	for len(p.end) <= g {
		p.end = append(p.end, int32(len(p.order)))
	}
}

// inc notes that another peer has piece i.
func (p *picker) inc(i int) {
	g := int(p.avail[i])
	p.avail[i]++
	p.grow(g + 1)
	if p.pos[i] >= 0 {
		p.end[g]--
		p.swap(p.pos[i], p.end[g])
		p.shuffle(p.pos[i], g+1)
	}
}

// dec notes that one peer less has piece i.
func (p *picker) dec(i int) {
	g := int(p.avail[i])
	p.avail[i]--
	if p.pos[i] >= 0 {
		p.swap(p.pos[i], p.end[g-1])
		p.end[g-1]++
		p.shuffle(p.pos[i], g-1)
	}
}

// add makes piece i available for next.
func (p *picker) add(i int) {
	g := int(p.avail[i])
	p.grow(g)
	p.pos[i] = int32(len(p.order))
	p.order = append(p.order, int32(i))
	for h := len(p.end) - 1; h > g; h-- {
		p.swap(p.pos[i], p.end[h-1])
		p.end[h]++
	}
	p.end[g]++
	p.shuffle(p.pos[i], g)
}

// remove takes piece i out.
func (p *picker) remove(i int) {
	for h := int(p.avail[i]); h < len(p.end); h++ {
		p.end[h]--
		p.swap(p.pos[i], p.end[h])
	}
	p.order = p.order[:len(p.order)-1]
	p.pos[i] = -1
}

// next returns the rarest piece that ok accepts, or any if random is set.
func (p *picker) next(random bool, ok func(i int) bool) (int, bool) {
	if len(p.order) == 0 {
		return 0, false
	}
	start := 0
	if random {
		start = rand.IntN(len(p.order))
	}
	for n := range p.order {
		if i := int(p.order[(start+n)%len(p.order)]); ok(i) {
			return i, true
		}
	}
	return 0, false
}
