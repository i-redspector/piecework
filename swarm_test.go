package piecework

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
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
		watch(t, x)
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
			watch(t, torrents[i])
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

// Clients that know nothing but one node of the DHT find each other, get the info
// dictionary and download, although no TCP gets through to the one that has the
// files.
func TestDHTAndUTP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, tor := content(t, 1<<16, 3*mb, mb)
		n := newNet(t)
		quiet := func(nodes ...string) func(*Config) {
			return func(c *Config) { c.NoDHT, c.DHTNodes, c.Log = false, nodes, nil }
		}
		var first string
		for i := range 20 {
			c := start(t, n.Host(fmt.Sprintf("20.0.%d.1", i), fastLink), t.TempDir(), quiet(first))
			defer c.Close()
			if i == 0 {
				first = c.testAddr().String()
			}
			time.Sleep(10 * time.Second)
		}
		h := n.Host("30.0.0.1", fastLink)
		h.BlockTCP()
		seed := start(t, h, dir, quiet(first))
		defer seed.Close()
		add(t, seed, tor)
		time.Sleep(time.Minute)
		to := t.TempDir()
		c := start(t, n.Host("30.0.0.2", fastLink), to, quiet(first))
		defer c.Close()
		x, err := c.AddMagnet(&metainfo.Magnet{Hash: tor.Info.Hash()})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan bool)
		go func() {
			for !x.complete() {
				for _, p := range x.Peers() {
					if !p.UTP {
						t.Error("connected over TCP")
					}
				}
				time.Sleep(time.Second)
			}
			close(done)
		}()
		t.Log("took", wait(t, x, 2*time.Minute))
		<-done
		same(t, tor.Info, dir, to)
	})
}

// Two trackers of the first tier, one of which fails, and one that must not be
// asked.
func TestTrackers(t *testing.T) {
	var mu sync.Mutex
	var log []string
	peers := map[string]bool{}
	serve := func(name string, fail bool) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			q := r.URL.Query()
			log = append(log, fmt.Sprint(name, " ", q.Get("event"), " ", q.Get("left") == "0"))
			if fail {
				http.Error(w, "broken", 500)
				return
			}
			var list []byte
			for p := range peers {
				list = append(list, p...)
			}
			port, _ := strconv.Atoi(q.Get("port"))
			peers[string([]byte{127, 0, 0, 1, byte(port >> 8), byte(port)})] = true
			w.Write(bencode.Append(nil, bencode.Dict{"interval": 1800, "peers": list}))
		}))
		t.Cleanup(s.Close)
		return s
	}
	bad, good, other := serve("bad", true), serve("good", false), serve("other", false)
	dir, tor := content(t, 1<<16, mb)
	tor.Trackers = [][]string{{bad.URL + "/announce", good.URL + "/announce"}, {other.URL + "/announce"}}
	seed := start(t, nil, dir)
	wait(t, add(t, seed, tor), 10*time.Second)
	for {
		mu.Lock()
		n := len(peers)
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	to := t.TempDir()
	c := start(t, nil, to)
	x := add(t, c, tor)
	wait(t, x, 20*time.Second)
	for want := "good completed true"; ; time.Sleep(time.Millisecond) {
		mu.Lock()
		ok := slices.Contains(log, want)
		mu.Unlock()
		if ok {
			break
		}
	}
	c.Close()
	seed.Close()
	same(t, tor.Info, dir, to)
	count := map[string]int{}
	for _, l := range log {
		count[l]++
	}
	if count["good started true"] != 1 || count["good started false"] != 1 || count["good completed true"] != 1 ||
		count["good stopped true"] != 2 || count["other started true"]+count["other started false"] > 0 {
		t.Error("trackers were told", count)
	}
}
