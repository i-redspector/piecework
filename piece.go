package piecework

import (
	"crypto/sha1"
	"slices"
	"time"

	"github.com/i-redspector/piecework/internal/wire"
	"github.com/i-redspector/piecework/metainfo"
)

const (
	// maxDepth is how many blocks can be requested from a peer at a time.
	maxDepth = 500
	// maxCopies is from how many peers a block is requested near the end.
	maxCopies = 3
	// endDepth is how many blocks that others were also asked for a peer gets.
	endDepth = 8
)

// active is a piece that is being downloaded.
type active struct {
	index  int
	blocks []block
	free   int // blocks nobody was asked for
	left   int // blocks that are not on the disk

	// After a failed check, the piece comes from one peer only. If it fails
	// again, it is clear who is to blame.
	alone bool
	owner *peer
}

type block struct {
	state  blockState
	copies int   // peers that were asked for it
	from   *peer // who sent it
}

type blockState uint8

const (
	missing blockState = iota
	arrived            // is being written
	written
)

func (t *Torrent) blockAt(index, i int) wire.Block {
	begin := int64(i) * wire.BlockSize
	return wire.Block{
		Index: uint32(index), Begin: uint32(begin),
		Length: uint32(min(wire.BlockSize, t.info.PieceSize(index)-begin)),
	}
}

func (t *Torrent) start(index int) *active {
	n := int((t.info.PieceSize(index)-1)/wire.BlockSize + 1)
	a := &active{index: index, blocks: make([]block, n), left: n}
	t.picker.remove(index)
	t.active[index] = a
	t.addFree(a, n)
	return a
}

// addFree changes how many blocks of a piece are free.
func (t *Torrent) addFree(a *active, n int) {
	was := a.free
	a.free += n
	if was == 0 && a.free > 0 {
		t.partial = append(t.partial, a)
	} else if was > 0 && a.free == 0 {
		i := slices.Index(t.partial, a)
		t.partial = slices.Delete(t.partial, i, i+1)
	}
}

// fill requests blocks from a peer until enough are on the way.
func (t *Torrent) fill(p *peer) {
	if t.picker == nil || p.wanted == 0 || p.closed || p.hold.After(time.Now()) {
		return
	}
	for len(p.requests) < p.depth {
		b, ok := t.next(p)
		if !ok {
			return
		}
		if len(p.requests) == 0 {
			p.progress = time.Now()
		}
		p.requests[b] = false
		p.send(&wire.Message{ID: wire.Request, Index: b.Index, Begin: b.Begin, Length: b.Length})
	}
}

// next chooses a block for a peer.
func (t *Torrent) next(p *peer) (wire.Block, bool) {
	may := func(i int) bool { return p.has.Has(i) && (!p.peerChoking || p.allowed[i]) }
	// Pieces that were started come first, since only whole ones can be shared.
	for _, a := range t.partial {
		if may(a.index) && (!a.alone || a.owner == nil || a.owner == p) {
			return t.request(p, a), true
		}
	}
	// The first piece is a random one. A rare piece would take longer, as only
	// few peers can send it, and we need something to exchange.
	if i, ok := t.picker.next(t.nhave == 0, may); ok {
		return t.request(p, t.start(i)), true
	}
	if len(t.partial) > 0 || len(t.picker.order) > 0 || len(p.requests) >= endDepth {
		return wire.Block{}, false
	}
	// All that is missing was requested somewhere. The last blocks could be on
	// their way from very slow peers, so others are asked for them as well.
	for _, a := range t.active {
		if a.alone || !may(a.index) {
			continue
		}
		for i := range a.blocks {
			b := t.blockAt(a.index, i)
			if _, asked := p.requests[b]; a.blocks[i].state == missing && a.blocks[i].copies < maxCopies && !asked {
				a.blocks[i].copies++
				return b, true
			}
		}
	}
	return wire.Block{}, false
}

// request returns the first free block of a piece that has one.
func (t *Torrent) request(p *peer, a *active) wire.Block {
	i := slices.IndexFunc(a.blocks, func(b block) bool { return b.state == missing && b.copies == 0 })
	a.blocks[i].copies++
	t.addFree(a, -1)
	if a.alone {
		a.owner = p
	}
	return t.blockAt(a.index, i)
}

// release notes that a block won't come from a peer that was asked for it.
func (t *Torrent) release(p *peer, b wire.Block) {
	a := t.active[int(b.Index)]
	if a == nil {
		return
	}
	bl := &a.blocks[b.Begin/wire.BlockSize]
	bl.copies--
	if bl.state != missing || bl.copies > 0 {
		return
	}
	t.addFree(a, 1)
	if a.alone && a.owner == p {
		// Someone else will start from the beginning, so that the piece still
		// has a single source.
		a.owner = nil
		for i := range a.blocks {
			if bl := &a.blocks[i]; bl.state == written {
				*bl = block{copies: bl.copies}
				a.left++
				t.addFree(a, 1)
			}
		}
	}
}

// receive handles the data of a block. It is called without mu.
func (t *Torrent) receive(p *peer, m *wire.Message) {
	b := m.Block()
	t.mu.Lock()
	released, asked := p.requests[b]
	if !asked {
		// It was requested before the peer has choked us, or it is junk.
		t.wasted += int64(b.Length)
		p.unasked++
		if p.unasked > 4*maxDepth {
			p.close(errJunk)
		}
		t.mu.Unlock()
		return
	}
	delete(p.requests, b)
	now := time.Now()
	p.down.add(len(m.Data))
	t.down.add(len(m.Data))
	p.progress, p.rejects = now, 0
	if p.snubbed {
		p.snubbed, p.depth = false, minDepth
	} else if p.growing && p.depth < p.maxDepth {
		p.depth++
	}
	a := t.active[int(b.Index)]
	i := int(b.Begin / wire.BlockSize)
	if a == nil || a.blocks[i].state != missing || a.alone && a.owner != p {
		t.wasted += int64(b.Length)
		if !released {
			t.release(p, b)
		}
		t.fill(p)
		t.mu.Unlock()
		return
	}
	bl := &a.blocks[i]
	others := bl.copies
	if !released {
		others--
	} else if others == 0 {
		t.addFree(a, -1)
	}
	bl.state, bl.from, bl.copies = arrived, p, 0
	if others > 0 {
		t.cancelOthers(b)
	}
	t.fill(p) // the next request should not wait for the disk
	store := t.store
	t.mu.Unlock()

	err := store.WriteAt(m.Data, int64(b.Index)*t.info.PieceLength+int64(b.Begin))
	if err != nil {
		t.fail(err)
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	bl.state = written
	if a.left--; a.left == 0 {
		t.wg.Go(func() { t.verifyPiece(a) })
	}
}

// cancelOthers takes back all requests for a block that has come.
func (t *Torrent) cancelOthers(b wire.Block) {
	for p := range t.peers {
		released, asked := p.requests[b]
		if !asked || released {
			continue
		}
		delete(p.requests, b)
		p.send(&wire.Message{ID: wire.Cancel, Index: b.Index, Begin: b.Begin, Length: b.Length})
		if p.fast {
			// The peer answers a Cancel with the block or a Reject.
			p.requests[b] = true
		}
		t.fill(p)
	}
}

// verifyPiece checks a piece that is complete.
func (t *Torrent) verifyPiece(a *active) {
	t.verify <- struct{}{}
	ok, err := t.store.Verify(a.index)
	<-t.verify
	if err != nil {
		t.fail(err)
		return
	}
	t.mu.Lock()
	suspects := len(t.suspects[a.index]) > 0
	t.mu.Unlock()
	var sums []metainfo.Hash
	if !ok || suspects {
		if sums, err = t.blockSums(a); err != nil {
			t.fail(err)
			return
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if !ok {
		t.failed(a, sums)
		return
	}
	for _, s := range t.suspects[a.index] {
		for i, p := range s.from {
			if p != nil && s.sums[i] != sums[i] {
				t.ban(p, "sent wrong data")
			}
		}
	}
	delete(t.suspects, a.index)
	delete(t.active, a.index)
	t.have.Set(a.index)
	t.nhave++
	t.left -= t.info.PieceSize(a.index)
	for p := range t.peers {
		if p.has != nil && p.has.Has(a.index) {
			p.wanted--
			p.updateInterest()
		} else {
			p.send(&wire.Message{ID: wire.Have, Index: uint32(a.index)})
		}
	}
	if t.nhave == t.info.NumPieces() {
		t.finished()
	}
}

// suspect remembers a piece that has failed: the hashes of its blocks and who
// sent them. The right data tells later who was wrong.
type suspect struct {
	sums []metainfo.Hash
	from []*peer
}

func (t *Torrent) blockSums(a *active) ([]metainfo.Hash, error) {
	sums := make([]metainfo.Hash, len(a.blocks))
	buf := make([]byte, wire.BlockSize)
	for i := range sums {
		b := t.blockAt(a.index, i)
		buf := buf[:b.Length]
		if err := t.store.ReadAt(buf, int64(b.Index)*t.info.PieceLength+int64(b.Begin)); err != nil {
			return nil, err
		}
		sums[i] = sha1.Sum(buf)
	}
	return sums, nil
}

// failed handles a piece with a wrong hash.
func (t *Torrent) failed(a *active, sums []metainfo.Hash) {
	t.wasted += t.info.PieceSize(a.index)
	s := suspect{sums: sums}
	single := true
	for i := range a.blocks {
		p := a.blocks[i].from
		s.from = append(s.from, p)
		single = single && p.addr.Addr() == a.blocks[0].from.addr.Addr()
		a.blocks[i] = block{}
	}
	t.log.Warn("piece is wrong", "piece", a.index, "single", single)
	if single {
		t.ban(s.from[0], "sent a wrong piece")
	} else {
		t.suspects[a.index] = append(t.suspects[a.index], s)
	}
	a.left, a.alone, a.owner = len(a.blocks), true, nil
	t.addFree(a, len(a.blocks))
	for p := range t.peers {
		t.fill(p)
	}
}
