package piecework

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/simnet"
	"github.com/i-redspector/piecework/internal/wire"
	"github.com/i-redspector/piecework/metainfo"
)

var fastLink = simnet.Link{Up: mb, Down: 10 * mb, Delay: 10 * time.Millisecond}

// copyDir copies the files of a torrent. With spoil, one byte in each block is
// wrong.
func copyDir(t *testing.T, info *metainfo.Info, from string, spoil bool) string {
	to := t.TempDir()
	for _, f := range info.Files {
		b, err := os.ReadFile(filepath.Join(from, f.Path))
		if err != nil {
			t.Fatal(err)
		}
		if spoil {
			for i := 7; i < len(b); i += wire.BlockSize {
				b[i]++
			}
		}
		name := filepath.Join(to, f.Path)
		os.MkdirAll(filepath.Dir(name), 0o755)
		if err := os.WriteFile(name, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return to
}

// Some peers send wrong data. The download must be right in the end, the liars
// must be banned and nobody else.
func TestPoison(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<18, 8*mb)
		n := newNet(t)
		to := t.TempDir()
		c := start(t, n.Host("10.0.0.99", fastLink), to)
		defer c.Close()
		x := add(t, c, tor)
		watch(t, x)
		for i := range 8 {
			from := copyDir(t, tor.Info, dir, false)
			p := start(t, n.Host(fmt.Sprintf("10.0.0.%d", i+1), fastLink), from, func(c *Config) { c.Log = nil })
			defer p.Close()
			s := add(t, p, tor)
			wait(t, s, time.Second)
			if i < 3 {
				// The client believes that its files are right. Now they no
				// longer are.
				bad := copyDir(t, tor.Info, dir, true)
				b, _ := os.ReadFile(filepath.Join(bad, tor.Info.Files[0].Path))
				os.WriteFile(filepath.Join(from, tor.Info.Files[0].Path), b, 0o644)
			}
			x.AddPeer(p.testAddr())
		}
		d := wait(t, x, time.Minute)
		same(t, tor.Info, dir, to)
		for i := range 8 {
			if got, want := c.banned(netip.MustParseAddr(fmt.Sprintf("10.0.0.%d", i+1))), i < 3; got != want {
				t.Errorf("host %d is banned: %v", i+1, got)
			}
		}
		t.Logf("took %v, wasted %d", d, x.Stats().Wasted)
	})
}

// poisoned starts peers that have all files, most of them with wrong data.
func poisoned(t *testing.T, tor *metainfo.Torrent, dir string, x *Torrent, n *simnet.Net, link simnet.Link, liars, honest int) {
	for i := range liars + honest {
		from := copyDir(t, tor.Info, dir, false)
		p := start(t, n.Host(fmt.Sprintf("10.0.1.%d", i+1), link), from, func(c *Config) { c.Log = nil })
		t.Cleanup(func() { p.Close() })
		wait(t, add(t, p, tor), time.Second)
		if i < liars {
			b, _ := os.ReadFile(filepath.Join(copyDir(t, tor.Info, dir, true), tor.Info.Files[0].Path))
			os.WriteFile(filepath.Join(from, tor.Info.Files[0].Path), b, 0o644)
		}
		x.AddPeer(p.testAddr())
	}
}

// A single liar is found with the first piece.
func TestOneLiar(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<16, 5*mb)
		n := newNet(t)
		c := start(t, n.Host("10.0.0.99", fastLink), t.TempDir(), func(c *Config) { c.Log = nil })
		defer c.Close()
		x := add(t, c, tor)
		watch(t, x)
		poisoned(t, tor, dir, x, n, fastLink, 1, 0)
		time.Sleep(2 * time.Second)
		if !c.banned(netip.MustParseAddr("10.0.1.1")) {
			t.Error("the liar is not banned")
		}
	})
}

// The peers are so slow that all of them send a part of each piece, and most of
// them lie. If pieces were just tried again, hardly any would ever be right.
func TestManyLiars(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<21, 8*mb)
		n := newNet(t)
		to := t.TempDir()
		c := start(t, n.Host("10.0.0.99", fastLink), to, func(c *Config) { c.Log = nil })
		defer c.Close()
		x := add(t, c, tor)
		watch(t, x)
		poisoned(t, tor, dir, x, n, simnet.Link{Up: 100e3, Delay: 20 * time.Millisecond}, 9, 3)
		d := wait(t, x, 10*time.Minute)
		same(t, tor.Info, dir, to)
		s := x.Stats()
		t.Logf("took %v, wasted %d", d, s.Wasted)
		if s.Wasted > 4*tor.Info.Length {
			t.Errorf("wasted %d bytes", s.Wasted)
		}
		for i := range 12 {
			if got, want := c.banned(netip.MustParseAddr(fmt.Sprintf("10.0.1.%d", i+1))), i < 9; got && !want {
				t.Errorf("host %d is banned", i+1)
			}
		}
	})
}

// raw is a peer that does what a test wants.
type raw struct {
	net.Conn
	r *wire.Reader
}

// accept makes a listening peer. For each connection, it does the handshake and
// calls serve.
func accept(t *testing.T, h *simnet.Host, hash metainfo.Hash, serve func(c *raw)) netip.AddrPort {
	ln, err := h.Listen(6000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				if _, err := wire.ReadHandshake(conn); err != nil {
					return
				}
				hs := wire.Handshake{Extended: true, Fast: true, InfoHash: hash, PeerID: [20]byte([]byte("-XX0000-" + h.Addr().StringExpanded() + "xxxxxxxxxxxx")[:20])}
				conn.Write(hs.Append(nil))
				serve(&raw{conn, wire.NewReader(conn, 1<<20)})
			}()
		}
	}()
	return netip.AddrPortFrom(h.Addr(), 6000)
}

func (c *raw) send(m wire.Message) { c.Write(m.Append(nil)) }

func (c *raw) drain() {
	var m wire.Message
	for c.r.Read(&m) == nil {
		m.Release()
	}
}

// Peers that promise everything and send nothing must not stop a download.
func TestSilentPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<18, 5*mb)
		n := newNet(t)
		to := t.TempDir()
		c := start(t, n.Host("10.0.0.99", fastLink), to)
		defer c.Close()
		x := add(t, c, tor)
		watch(t, x)
		for i := range 5 {
			x.AddPeer(accept(t, n.Host(fmt.Sprintf("10.0.0.%d", i+1), fastLink), tor.Info.Hash(), func(c *raw) {
				c.send(wire.Message{ID: wire.HaveAll})
				c.send(wire.Message{ID: wire.Unchoke})
				c.drain()
			}))
		}
		time.Sleep(time.Second) // they get all the first requests
		x.mu.Lock()
		if len(x.active) == 0 {
			t.Error("nothing was requested")
		}
		x.mu.Unlock()
		time.Sleep(snubTime + time.Second)
		x.mu.Lock()
		for _, a := range x.active {
			if a.free < len(a.blocks) {
				t.Errorf("only %d of %d blocks of piece %d can be requested from others", a.free, len(a.blocks), a.index)
			}
		}
		x.mu.Unlock()
		seed := start(t, n.Host("10.0.0.50", fastLink), dir)
		defer seed.Close()
		add(t, seed, tor)
		x.AddPeer(seed.testAddr())
		if d := wait(t, x, time.Minute); d > 10*time.Second {
			t.Error("took", d)
		}
		same(t, tor.Info, dir, to)
	})
}

// The last blocks must not wait for a very slow peer.
func TestSlowPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<18, 5*mb)
		n := newNet(t)
		to := t.TempDir()
		c := start(t, n.Host("10.0.0.99", simnet.Link{Delay: 20 * time.Millisecond}), to)
		defer c.Close()
		x := add(t, c, tor)
		watch(t, x)
		for i, up := range []float64{2e3, 1 * mb} {
			seed := start(t, n.Host(fmt.Sprintf("10.0.0.%d", i+1), simnet.Link{Up: up, Delay: 20 * time.Millisecond}), dir)
			defer seed.Close()
			add(t, seed, tor)
			x.AddPeer(seed.testAddr())
			time.Sleep(time.Second) // the slow one gets the first requests
		}
		d := wait(t, x, time.Minute)
		t.Log("took", d)
		if d > 8*time.Second {
			t.Error("too slow")
		}
		same(t, tor.Info, dir, to)
	})
}

// A peer that rejects everything must not cause an endless exchange.
func TestRejectingPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, tor := content(t, 1<<18, 5*mb)
		n := newNet(t)
		c := start(t, n.Host("10.0.0.99", fastLink), t.TempDir())
		defer c.Close()
		x := add(t, c, tor)
		watch(t, x)
		var mu sync.Mutex
		requests := 0
		x.AddPeer(accept(t, n.Host("10.0.0.1", fastLink), tor.Info.Hash(), func(c *raw) {
			c.send(wire.Message{ID: wire.HaveAll})
			c.send(wire.Message{ID: wire.Unchoke})
			var m wire.Message
			for c.r.Read(&m) == nil {
				if m.ID == wire.Request {
					mu.Lock()
					requests++
					mu.Unlock()
					c.send(wire.Message{ID: wire.Reject, Index: m.Index, Begin: m.Begin, Length: m.Length})
				}
			}
		}))
		time.Sleep(time.Minute)
		mu.Lock()
		defer mu.Unlock()
		if requests < 50 || requests > 100 {
			t.Error(requests, "requests in a minute")
		}
	})
}

// Each of these peers breaks the protocol, and must be disconnected without any
// harm.
func TestViolations(t *testing.T) {
	b := func(m wire.Message) string { return string(m.Append(nil)) }
	ext := func(id byte, s string) string { return b(wire.Message{ID: wire.Extended, Ext: id, Data: []byte(s)}) }
	for name, s := range map[string]string{
		"junk":                  strings.Repeat("junk", 100),
		"have after the end":    b(wire.Message{ID: wire.Have, Index: 20}),
		"have far away":         b(wire.Message{ID: wire.Have, Index: 1<<32 - 1}),
		"short bit field":       b(wire.Message{ID: wire.Bitfield, Data: []byte{0xff, 0xff}}),
		"spare bits":            b(wire.Message{ID: wire.Bitfield, Data: []byte{0xff, 0xff, 0xff}}),
		"request of nothing":    b(wire.Message{ID: wire.Request}),
		"request after the end": b(wire.Message{ID: wire.Request, Index: 20, Length: 1}),
		"request too long":      b(wire.Message{ID: wire.Request, Length: 1 << 17}),
		"request overflows":     b(wire.Message{ID: wire.Request, Begin: 1<<32 - 1, Length: 1 << 14}),
		"reject after the end":  b(wire.Message{ID: wire.Reject, Index: 1 << 31, Length: 1}),
		"bad ext handshake":     ext(0, "d1:m"),
		"bad metadata":          ext(extMetadata, "x"),
		"metadata without type": ext(extMetadata, "de"),
		"negative metadata":     ext(extMetadata, "d8:msg_typei0e5:piecei-1ee"),
		"bad pex":               ext(extPEX, "i"),
		"huge message":          "\x7f\xff\xff\xff\x05",
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, tor := content(t, 1<<18, 5*mb) // 20 pieces
				n := newNet(t)
				c := start(t, n.Host("10.0.0.99", fastLink), t.TempDir(), func(c *Config) { c.Log = nil })
				defer c.Close()
				x := add(t, c, tor)
				watch(t, x)
				gone := make(chan bool, 1)
				x.AddPeer(accept(t, n.Host("10.0.0.1", fastLink), tor.Info.Hash(), func(c *raw) {
					io.WriteString(c, s)
					c.drain()
					select {
					case gone <- true:
					default:
					}
				}))
				select {
				case <-gone:
				case <-time.After(5 * time.Second):
					t.Error("still connected")
				}
			})
		})
	}
}

// Harmless oddities must be survived.
func TestOddities(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<18, mb)
		data, _ := os.ReadFile(filepath.Join(dir, tor.Info.Files[0].Path))
		n := newNet(t)
		to := t.TempDir()
		c := start(t, n.Host("10.0.0.99", fastLink), to)
		defer c.Close()
		x := add(t, c, tor)
		watch(t, x)
		x.AddPeer(accept(t, n.Host("10.0.0.1", fastLink), tor.Info.Hash(), func(c *raw) {
			io.WriteString(c, "\x00\x00\x00\x03\x63??\x00\x00\x00\x00") // unknown message, keep-alive
			c.send(wire.Message{ID: wire.Piece, Data: make([]byte, 100)})
			c.send(wire.Message{ID: wire.Piece, Index: 1 << 31, Data: make([]byte, 100)})
			c.send(wire.Message{ID: wire.HaveNone})
			c.send(wire.Message{ID: wire.Bitfield, Data: []byte{0x80}})
			c.send(wire.Message{ID: wire.Extended, Ext: 77, Data: []byte("?")})
			c.send(wire.Message{ID: wire.Extended, Data: []byte("d1:mli1ee4:reqqi-5e1:p1:x1:v3:\x1b[Je")})
			for i := range uint32(4) {
				c.send(wire.Message{ID: wire.Have, Index: i})
				c.send(wire.Message{ID: wire.Have, Index: i})
			}
			c.send(wire.Message{ID: wire.Unchoke})
			c.send(wire.Message{ID: wire.Cancel, Length: 5})
			var m wire.Message
			for c.r.Read(&m) == nil {
				if m.ID == wire.Request {
					off := int(m.Index)<<18 + int(m.Begin)
					p := wire.Message{ID: wire.Piece, Index: m.Index, Begin: m.Begin, Data: data[off : off+int(m.Length)]}
					c.send(p)
					c.send(p)
				}
			}
		}))
		wait(t, x, time.Minute)
		same(t, tor.Info, dir, to)
	})
}

// A peer that never reads must not fill our memory.
func TestDeafPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<14, 5*mb)
		n := newNet(t)
		seed := start(t, n.Host("10.0.0.99", fastLink), dir)
		defer seed.Close()
		x := add(t, seed, tor)
		h := n.Host("10.0.0.1", fastLink)
		wait(t, x, time.Second)
		time.Sleep(time.Second)
		conn, err := h.Dial(t.Context(), seed.testAddr())
		if err != nil {
			t.Fatal(err)
		}
		hs := wire.Handshake{Extended: true, Fast: true, InfoHash: tor.Info.Hash()}
		conn.Write(hs.Append(nil))
		req := wire.Message{ID: wire.Request, Length: 1 << 14}
		b := bytes.Repeat(req.Append(nil), 1000)
		for err == nil {
			_, err = conn.Write(b) // all rejected, since we are choked
			x.mu.Lock()
			for p := range x.peers {
				if len(p.out) > 2*maxOut || len(p.uploads) > maxUploads {
					t.Errorf("%d bytes and %d blocks are waiting", len(p.out), len(p.uploads))
				}
			}
			x.mu.Unlock()
		}
		if len(x.Peers()) > 0 {
			time.Sleep(time.Second)
		}
		if n := len(x.Peers()); n > 0 {
			t.Error(n, "peers are left")
		}
	})
}

func TestResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<16, 6*mb, 4*mb)
		n := newNet(t)
		seed := start(t, n.Host("10.0.0.1", fastLink), dir)
		defer seed.Close()
		add(t, seed, tor)
		to, state := t.TempDir(), t.TempDir()
		host := n.Host("10.0.0.2", fastLink)
		keep := func(c *Config) { c.StateDir = state }
		begin := func() (*Client, *Torrent) {
			c := start(t, host, to, keep)
			return c, add(t, c, tor, seed)
		}
		var total int64
		for i := range 3 { // three times 2 s
			c, x := begin()
			time.Sleep(2 * time.Second)
			if checked := x.Stats().Checked; checked > 0 && i > 0 {
				t.Error(checked, "pieces were checked after a clean stop")
			}
			c.Close()
			total += x.Stats().Downloaded
		}
		// What was in unfinished pieces is lost.
		c, x := begin()
		if d := wait(t, x, time.Minute); d > 7*time.Second {
			t.Error("the rest took", d)
		}
		total += x.Stats().Downloaded
		if lost := total - tor.Info.Length; lost < 0 || lost > 40*(1<<16) {
			t.Errorf("downloaded %d bytes too many", lost)
		}
		same(t, tor.Info, dir, to)
		c.Close()

		// Complete torrents are also there at once.
		c, x = begin()
		wait(t, x, time.Second)
		if x.Stats().Checked > 0 {
			t.Error("complete torrent was checked")
		}
		c.Close()

		// Someone has changed a file. This must be noticed.
		name := filepath.Join(to, tor.Info.Files[0].Path)
		b, _ := os.ReadFile(name)
		b[100]++
		os.WriteFile(name, b, 0o644)
		os.Chtimes(name, time.Time{}, time.Now().Add(time.Hour))
		c, x = begin()
		wait(t, x, time.Minute)
		if s := x.Stats(); s.Downloaded < 1<<16 || s.Downloaded > 2<<16 {
			t.Errorf("downloaded %d bytes to repair one", s.Downloaded)
		}
		same(t, tor.Info, dir, to)
		c.Close()
	})
}

// If the program is killed, the saved state is older than the files. Then all
// pieces must be checked.
func TestResumeAfterKill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<16, 5*mb)
		n := newNet(t)
		seed := start(t, n.Host("10.0.0.1", fastLink), dir)
		defer seed.Close()
		add(t, seed, tor)
		to, state := t.TempDir(), t.TempDir()
		keep := func(c *Config) { c.StateDir = state }
		c := start(t, n.Host("10.0.0.2", fastLink), to, keep)
		x := add(t, c, tor, seed)
		watch(t, x)
		time.Sleep(3 * time.Second)
		saved, err := os.ReadFile(c.statePath(tor.Info.Hash()))
		if err != nil {
			t.Fatal(err)
		}
		c.Close()
		had := x.Stats().Have
		os.WriteFile(c.statePath(tor.Info.Hash()), saved, 0o600) // as if Close had not been called
		c = start(t, n.Host("10.0.0.3", fastLink), to, keep)
		defer c.Close()
		x = add(t, c, tor)
		time.Sleep(time.Second)
		if s := x.Stats(); s.Checked != s.Pieces || s.Have != had || had == 0 {
			t.Errorf("had %d pieces, now %+v", had, s)
		}
	})
}

func TestForeignFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, tor := content(t, 1<<16, mb)
		to := t.TempDir()
		name := filepath.Join(to, tor.Info.Files[0].Path)
		os.MkdirAll(filepath.Dir(name), 0o755)
		os.WriteFile(name, []byte("precious"), 0o644)
		c := start(t, newNet(t).Host("10.0.0.2", fastLink), to)
		defer c.Close()
		x := add(t, c, tor)
		watch(t, x)
		if err := x.Wait(t.Context()); err == nil || errors.Is(err, ErrClosed) {
			t.Error("got", err)
		}
		if b, _ := os.ReadFile(name); string(b) != "precious" {
			t.Error("file has changed")
		}
	})
}

// A client that finds itself, or the same peer twice, keeps one connection to
// each peer.
func TestConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, tor := content(t, 1<<16, mb)
		n := newNet(t)
		var clients []*Client
		var torrents []*Torrent
		for i := range 5 {
			c := start(t, n.Host(fmt.Sprintf("10.0.0.%d", i+1), fastLink), t.TempDir(), func(c *Config) { c.Log = nil })
			defer c.Close()
			clients = append(clients, c)
			torrents = append(torrents, add(t, c, tor))
		}
		for _, x := range torrents {
			for _, c := range clients {
				x.AddPeer(c.testAddr())
			}
		}
		time.Sleep(3 * time.Minute)
		for i, x := range torrents {
			seen := map[netip.Addr]bool{}
			for _, p := range x.Peers() {
				seen[p.Addr.Addr()] = true
			}
			if peers := x.Peers(); len(peers) != 4 || len(seen) != 4 {
				t.Errorf("client %d has %d connections to %d peers", i+1, len(peers), len(seen))
			}
		}
	})
}

func TestLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, up := range []bool{true, false} {
			dir, tor := content(t, 1<<16, mb)
			n := newNet(t)
			seed := start(t, n.Host("10.0.0.1", fastLink), dir, func(c *Config) {
				if up {
					c.UploadLimit = 100e3
				}
			})
			add(t, seed, tor)
			c := start(t, n.Host("10.0.0.2", fastLink), t.TempDir(), func(c *Config) {
				if !up {
					c.DownloadLimit = 100e3
				}
			})
			if d := wait(t, add(t, c, tor, seed), time.Minute); d < 7*time.Second || d > 12*time.Second {
				t.Errorf("1 MB at 100 kB/s took %v", d)
			}
			c.Close()
			seed.Close()
		}
	})
}

func TestMagnet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<14, 25*mb) // the info has 30 kB
		n := newNet(t)
		seed := start(t, n.Host("10.0.0.1", fastLink), dir)
		defer seed.Close()
		add(t, seed, tor)
		// One peer sends a wrong info dictionary, one never answers and one
		// claims that it has 16 MB.
		size := len(tor.Info.Bytes())
		liar := func(size int, answer bool) func(c *raw) {
			return func(c *raw) {
				c.send(wire.Message{ID: wire.HaveAll})
				c.send(wire.Message{ID: wire.Extended, Data: bencode.Append(nil, bencode.Dict{
					"m": bencode.Dict{"ut_metadata": 9}, "metadata_size": size})})
				var m wire.Message
				for c.r.Read(&m) == nil {
					if m.ID != wire.Extended || m.Ext != 9 || !answer {
						continue
					}
					d, _, _ := bencode.DecodePrefix(m.Data)
					i, _ := d.Get("piece").Int()
					b := bencode.Append(nil, bencode.Dict{"msg_type": 1, "piece": i, "total_size": size})
					b = append(b, make([]byte, min(infoPiece, size-int(i)*infoPiece))...)
					c.send(wire.Message{ID: wire.Extended, Ext: extMetadata, Data: b})
				}
			}
		}
		to := t.TempDir()
		c := start(t, n.Host("10.0.0.9", fastLink), to)
		defer c.Close()
		m := tor.Magnet()
		m.Peers = []string{
			accept(t, n.Host("10.0.0.2", fastLink), m.Hash, liar(size, true)).String(),
			accept(t, n.Host("10.0.0.3", fastLink), m.Hash, liar(size, false)).String(),
			accept(t, n.Host("10.0.0.4", fastLink), m.Hash, liar(maxInfo, true)).String(),
		}
		x, err := c.AddMagnet(m)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		x.AddPeer(seed.testAddr())
		info, err := x.Info(t.Context())
		if err != nil || !bytes.Equal(info.Bytes(), tor.Info.Bytes()) {
			t.Fatal("wrong info", err)
		}
		wait(t, x, 5*time.Minute)
		same(t, tor.Info, dir, to)
		if !c.banned(netip.MustParseAddr("10.0.0.2")) {
			t.Error("the liar is not banned")
		}
	})
}

// Peers find each other through a third one.
func TestPEX(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, tor := content(t, 1<<16, mb)
		n := newNet(t)
		hub := start(t, n.Host("10.0.0.1", fastLink), t.TempDir(), func(c *Config) { c.Log = nil })
		defer hub.Close()
		add(t, hub, tor)
		var torrents []*Torrent
		for i := range 6 {
			c := start(t, n.Host(fmt.Sprintf("10.0.0.%d", i+2), fastLink), t.TempDir(), func(c *Config) { c.Log = nil })
			defer c.Close()
			torrents = append(torrents, add(t, c, tor, hub))
		}
		time.Sleep(3 * time.Minute)
		for i, x := range torrents {
			if got := len(x.Peers()); got != 6 {
				t.Errorf("client %d has %d peers", i, got)
			}
		}
	})
}

func TestStrangeAddresses(t *testing.T) {
	c := start(t, simnet.New().Host("10.0.0.1", fastLink), t.TempDir())
	defer c.Close()
	x := newTorrent(c, metainfo.Hash{})
	global, local := netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("192.168.1.1")
	for _, tt := range []struct {
		from   source
		origin netip.Addr
		addr   string
		want   bool
	}{
		{fromPEX, global, "9.9.9.9:6881", true},
		{fromPEX, global, "[2001:4860::1]:6881", true},
		{fromPEX, global, "9.9.9.9:25", false},
		{fromDHT, global, "9.9.9.9:443", false},
		{fromTracker, global, "9.9.9.9:443", true},
		{fromPEX, global, "192.168.1.1:8080", false},
		{fromTracker, global, "127.0.0.1:6881", false},
		{fromDHT, global, "10.1.1.1:6881", false},
		{fromDHT, global, "100.64.0.1:6881", false},
		{fromDHT, global, "169.254.1.1:6881", false},
		{fromPEX, global, "[::1]:6881", false},
		{fromPEX, global, "[fd00::1]:6881", false},
		{fromPEX, global, "[::ffff:127.0.0.1]:6881", false},
		{fromPEX, local, "192.168.1.7:6881", true},
		{fromPEX, local, "0.0.0.0:6881", false},
		{fromPEX, local, "224.0.0.1:6881", false},
		{fromPEX, local, "255.255.255.255:6881", false},
		{fromTracker, local, "192.168.1.7:0", false},
	} {
		clear(x.candidates)
		x.addPeers(tt.from, tt.origin, []netip.AddrPort{netip.MustParseAddrPort(tt.addr)})
		if got := len(x.candidates) > 0; got != tt.want {
			t.Errorf("%s from %v at %v: %v", tt.addr, tt.from, tt.origin, got)
		}
	}
	for i := range maxCandidates + 100 {
		x.addPeers(fromPEX, global, []netip.AddrPort{netip.AddrPortFrom(global, uint16(2000+i))})
	}
	if len(x.candidates) != maxCandidates {
		t.Error(len(x.candidates), "candidates")
	}
}

// Someone who wants to share files must not get them overwritten because they are
// not the right ones.
func TestSeedOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<16, mb)
		changed := copyDir(t, tor.Info, dir, true)
		name := filepath.Join(changed, tor.Info.Files[0].Path)
		before, _ := os.ReadFile(name)
		n := newNet(t)
		seed := start(t, n.Host("10.0.0.1", fastLink), dir)
		defer seed.Close()
		add(t, seed, tor)
		c := start(t, n.Host("10.0.0.2", fastLink), changed, func(c *Config) { c.SeedOnly = true })
		defer c.Close()
		x := add(t, c, tor, seed)
		if err := x.Wait(t.Context()); err == nil || !strings.Contains(err.Error(), "0 of 16") {
			t.Error("got", err)
		}
		time.Sleep(time.Minute)
		if after, _ := os.ReadFile(name); !bytes.Equal(before, after) {
			t.Error("the file has changed")
		}
	})
}

// When the disk is full or gone, the torrent stops and says why.
func TestDiskError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<16, 5*mb)
		n := newNet(t)
		seed := start(t, n.Host("10.0.0.1", fastLink), dir)
		defer seed.Close()
		add(t, seed, tor)
		c := start(t, n.Host("10.0.0.2", fastLink), t.TempDir())
		defer c.Close()
		x := add(t, c, tor, seed)
		time.Sleep(time.Second)
		x.mu.Lock()
		store := x.store
		x.mu.Unlock()
		store.Close()
		if err := x.Wait(t.Context()); !errors.Is(err, os.ErrClosed) {
			t.Error("got", err)
		}
		<-x.Stopped()
	})
}
