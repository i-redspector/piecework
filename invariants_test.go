package piecework

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/wire"
)

// check compares all numbers that are kept with what they should count.
func (t *Torrent) check() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.have == nil {
		return nil
	}
	n := t.info.NumPieces()
	copies := map[wire.Block]int{}
	avail := make([]int32, n)
	for p := range t.peers {
		for b, released := range p.requests {
			if !released {
				copies[b]++
			}
		}
		if len(p.requests) > maxDepth+1 {
			return fmt.Errorf("%d requests", len(p.requests))
		}
		if p.has.Count() != p.nhas {
			return fmt.Errorf("peer has %d pieces, counted %d", p.has.Count(), p.nhas)
		}
		wanted := 0
		for i := range n {
			if p.has.Has(i) {
				if p.counted {
					avail[i]++
				}
				if !t.have.Has(i) {
					wanted++
				}
			}
		}
		if wanted != p.wanted || !p.closed && p.amInterested != (wanted > 0) {
			return fmt.Errorf("%d pieces wanted, counted %d, interested %v", wanted, p.wanted, p.amInterested)
		}
	}
	partial := map[*active]bool{}
	for _, a := range t.partial {
		if partial[a] {
			return fmt.Errorf("piece %d is twice in partial", a.index)
		}
		partial[a] = true
	}
	have := 0
	for i := range n {
		places := 0
		if t.have.Has(i) {
			have++
			places++
		}
		if t.picker.pos[i] >= 0 {
			places++
		}
		if t.picker.avail[i] != avail[i] {
			return fmt.Errorf("piece %d has availability %d, want %d", i, t.picker.avail[i], avail[i])
		}
		a := t.active[i]
		if a != nil {
			places++
			free, left := 0, 0
			for j, b := range a.blocks {
				if got := copies[t.blockAt(i, j)]; b.state == missing && got != b.copies {
					return fmt.Errorf("block %d of piece %d was requested %d times, counted %d", j, i, got, b.copies)
				}
				if b.state == missing && b.copies == 0 {
					free++
				}
				if b.state != written {
					left++
				}
			}
			if free != a.free || left != a.left || partial[a] != (free > 0) {
				return fmt.Errorf("piece %d has %d free and %d left, counted %d and %d, in partial %v", i, free, left, a.free, a.left, partial[a])
			}
		}
		if places != 1 {
			return fmt.Errorf("piece %d is in %d places", i, places)
		}
	}
	if have != t.nhave {
		return fmt.Errorf("have %d pieces, counted %d", have, t.nhave)
	}
	return nil
}

// watch checks a torrent again and again until it is complete.
func watch(t *testing.T, x *Torrent) {
	ctx := x.ctx
	go func() {
		for ctx.Err() == nil && !x.complete() {
			if err := x.check(); err != nil {
				t.Error(err)
				return
			}
			time.Sleep(37 * time.Millisecond)
		}
	}()
}

// FuzzPeer sends any bytes after the handshake. The torrent must stay in order.
func FuzzPeer(f *testing.F) {
	msg := func(list ...wire.Message) (b []byte) {
		for _, m := range list {
			b = m.Append(b)
		}
		return b
	}
	f.Add(true, msg(wire.Message{ID: wire.HaveAll}, wire.Message{ID: wire.Unchoke}, wire.Message{ID: wire.Interested},
		wire.Message{ID: wire.Request, Index: 1, Length: 1 << 14}, wire.Message{ID: wire.Reject, Index: 2, Length: 1 << 14},
		wire.Message{ID: wire.Piece, Index: 2, Data: make([]byte, 1<<14)}, wire.Message{ID: wire.Choke}))
	f.Add(false, msg(wire.Message{ID: wire.Bitfield, Data: []byte{0xf0, 0x0f, 0}}, wire.Message{ID: wire.Unchoke},
		wire.Message{ID: wire.Have, Index: 7}, wire.Message{ID: wire.Port, Index: 7}, wire.Message{ID: wire.Choke},
		wire.Message{ID: wire.Cancel, Index: 1, Length: 1}, wire.Message{ID: wire.NotInterested}))
	f.Add(true, msg(wire.Message{ID: wire.Extended, Data: []byte("d1:md11:ut_metadatai3e6:ut_pexi4ee13:metadata_sizei99e1:pi5ee")},
		wire.Message{ID: wire.Extended, Ext: extMetadata, Data: []byte("d8:msg_typei0e5:piecei0ee")},
		wire.Message{ID: wire.Extended, Ext: extPEX, Data: bencode.Append(nil, bencode.Dict{"added": "123456"})},
		wire.Message{ID: wire.AllowedFast, Index: 3}))
	// A torrent with half of the pieces.
	dir, tor := content(f, 1<<15, 700000)
	name := filepath.Join(dir, tor.Info.Files[0].Path)
	b, _ := os.ReadFile(name)
	clear(b[300000:])
	os.WriteFile(name, b, 0o644)
	c := start(f, nil, dir, func(c *Config) { c.NoUTP = true })
	f.Cleanup(func() { c.Close() })
	x := add(f, c, tor)
	for x.Stats().Checking || x.Stats().Pieces == 0 {
		time.Sleep(time.Millisecond)
	}
	f.Fuzz(func(t *testing.T, fast bool, b []byte) {
		ours, theirs := net.Pipe()
		done := make(chan error)
		go func() {
			h := &wire.Handshake{Extended: true, Fast: fast, InfoHash: tor.Info.Hash()}
			done <- x.serve(ours, netip.MustParseAddrPort("127.0.0.1:5"), h, true, false)
		}()
		go io.Copy(io.Discard, theirs)
		theirs.SetWriteDeadline(time.Now().Add(5 * time.Second))
		theirs.Write(b)
		if err := x.check(); err != nil {
			t.Error(err)
		}
		theirs.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("connection does not end")
		}
		if err := x.check(); err != nil {
			t.Error(err)
		}
		if x.ctx.Err() != nil {
			t.Fatal("torrent has failed:", context.Cause(x.ctx))
		}
	})
}
