package piecework

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/i-redspector/piecework/internal/simnet"
	"github.com/i-redspector/piecework/metainfo"
)

const mb = 1e6

// content makes a directory with random files and a torrent for it.
func content(t testing.TB, pieceLen int64, sizes ...int) (dir string, tor *metainfo.Torrent) {
	dir = t.TempDir()
	rnd := rand.NewChaCha8([32]byte{byte(len(sizes)), byte(pieceLen >> 14)})
	for i, n := range sizes {
		b := make([]byte, n)
		rnd.Read(b)
		name := filepath.Join(dir, "stuff", fmt.Sprint("dir", i%2), fmt.Sprint("file", i))
		os.MkdirAll(filepath.Dir(name), 0o755)
		if err := os.WriteFile(name, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	info, err := metainfo.Create(t.Context(), filepath.Join(dir, "stuff"), metainfo.Options{PieceLength: pieceLen})
	if err != nil {
		t.Fatal(err)
	}
	return dir, &metainfo.Torrent{Info: info}
}

// same fails if the files of two directories are different.
func same(t testing.TB, info *metainfo.Info, a, b string) {
	t.Helper()
	for _, f := range info.Files {
		x, err1 := os.ReadFile(filepath.Join(a, f.Path))
		y, err2 := os.ReadFile(filepath.Join(b, f.Path))
		if err1 != nil || err2 != nil || !bytes.Equal(x, y) {
			t.Fatalf("%s is different in %s: %v, %v", f.Path, b, err1, err2)
		}
	}
}

type testLog struct{ t testing.TB }

func (l testLog) Write(b []byte) (int, error) {
	l.t.Logf("%s", bytes.TrimSpace(b))
	return len(b), nil
}

// start starts a client on a simulated host, or on the real network without one.
func start(t testing.TB, h *simnet.Host, dir string, change ...func(*Config)) *Client {
	t.Helper()
	cfg := Config{Dir: dir, NoDHT: true}
	if h != nil {
		cfg.network = h
		cfg.Port = 6000
		cfg.Log = slog.New(slog.NewTextHandler(testLog{t}, nil)).With("host", h.Addr())
	}
	for _, f := range change {
		f(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func add(t testing.TB, c *Client, tor *metainfo.Torrent, peers ...*Client) *Torrent {
	t.Helper()
	x, err := c.Add(tor)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range peers {
		x.AddPeer(p.testAddr())
	}
	return x
}

func (c *Client) testAddr() netip.AddrPort {
	a := netip.MustParseAddrPort(c.ln.Addr().String()).Addr()
	if a.IsUnspecified() {
		a = netip.AddrFrom4([4]byte{127, 0, 0, 1})
	}
	return netip.AddrPortFrom(a, uint16(c.port))
}

func wait(t testing.TB, x *Torrent, limit time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	if err := x.Wait(ctx); err != nil {
		t.Fatalf("after %v: %v, %+v", time.Since(start), err, x.Stats())
	}
	return time.Since(start)
}

func TestTransfer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<16, 3*mb, 0, 100, 2*mb, 70000)
		n := newNet(t)
		link := simnet.Link{Up: mb, Down: 10 * mb, Delay: 20 * time.Millisecond}
		seed := start(t, n.Host("10.0.0.1", link), dir)
		defer seed.Close()
		add(t, seed, tor)
		to := t.TempDir()
		c := start(t, n.Host("10.0.0.2", link), to)
		defer c.Close()
		x := add(t, c, tor, seed)
		d := wait(t, x, time.Minute)
		same(t, tor.Info, dir, to)
		t.Log("done after", d)
		if d > 6*time.Second {
			t.Error("5 MB at 1 MB/s took", d)
		}
		if s := x.Stats(); s.Wasted > 0 || s.Downloaded != tor.Info.Length || s.Left != 0 {
			t.Errorf("%+v", s)
		}
	})
}

// All peers have the same speed, so the seed alone would need as long as for
// all of them one after the other. Together they are about as fast as if each had
// the seed for itself.
func TestSwarm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<16, 20*mb)
		n := newNet(t)
		link := simnet.Link{Up: mb, Down: 8 * mb, Delay: 25 * time.Millisecond}
		seed := start(t, n.Host("10.0.0.1", link), dir)
		defer seed.Close()
		add(t, seed, tor)
		var clients []*Client
		var torrents []*Torrent
		var dirs []string
		for i := range 30 {
			dirs = append(dirs, t.TempDir())
			c := start(t, n.Host(fmt.Sprintf("10.0.1.%d", i+1), link), dirs[i])
			defer c.Close()
			clients = append(clients, c)
			torrents = append(torrents, add(t, c, tor, seed))
		}
		for _, x := range torrents {
			for _, c := range clients {
				x.AddPeer(c.testAddr())
			}
		}
		begin := time.Now()
		var wasted int64
		for i, x := range torrents {
			wait(t, x, 30*time.Minute)
			same(t, tor.Info, dir, dirs[i])
			wasted += x.Stats().Wasted
		}
		d := time.Since(begin)
		// No swarm can be faster than the seed can send one copy.
		best := time.Duration(20 * mb / link.Up * float64(time.Second))
		t.Logf("30 peers took %v, at least %v is possible, one after the other %v, wasted %d", d, best, 30*best, wasted)
		if d > 5*best/2 {
			t.Error("too slow")
		}
	})
}

// newNet returns a network. At the end of the test, everything that is still on
// the way has time to arrive, because synctest wants all goroutines to end.
func newNet(t *testing.T) *simnet.Net {
	t.Cleanup(func() { time.Sleep(time.Hour) })
	return simnet.New()
}
