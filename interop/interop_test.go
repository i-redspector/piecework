// Package interop tests piecework together with other clients: Transmission,
// libtorrent and aria2. On Debian and Ubuntu, this installs them:
//
//	apt install transmission-daemon transmission-cli aria2 python3-libtorrent
//
// The tests for those that are not there are skipped.
package interop

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/i-redspector/piecework"
	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/metainfo"
)

// address returns one of this machine. Transmission connects to no peer at
// 127.0.0.1.
func address(t *testing.T) netip.Addr {
	list, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range list {
		if n, ok := a.(*net.IPNet); ok && !n.IP.IsLoopback() && n.IP.To4() != nil {
			ip, _ := netip.AddrFromSlice(n.IP.To4())
			return ip
		}
	}
	t.Skip("no network interface")
	return netip.Addr{}
}

// startTracker starts a tracker for one torrent. It says that all peers have ip.
func startTracker(t *testing.T, ip netip.Addr) string {
	var mu sync.Mutex
	peers := map[uint16]bool{}
	ln, err := net.Listen("tcp", netip.AddrPortFrom(ip, 0).String())
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		port, _ := strconv.ParseUint(r.URL.Query().Get("port"), 10, 16)
		mu.Lock()
		defer mu.Unlock()
		var list []byte
		for p := range peers {
			if p != uint16(port) {
				list = append(append(list, ip.AsSlice()...), byte(p>>8), byte(p))
			}
		}
		if r.URL.Query().Get("event") == "stopped" {
			delete(peers, uint16(port))
		} else {
			peers[uint16(port)] = true
		}
		w.Write(bencode.Append(nil, bencode.Dict{"interval": 5, "min interval": 5, "peers": list}))
	}))
	s.Listener.Close()
	s.Listener = ln
	s.Start()
	t.Cleanup(s.Close)
	return s.URL + "/announce"
}

var lastPort atomic.Int32

// freePort returns a port below those that the system gives to others.
func freePort(t *testing.T) int {
	lastPort.CompareAndSwap(0, 10000+rand.Int32N(15000))
	for range 1000 {
		port := int(lastPort.Add(1))
		ln, err := net.Listen("tcp", fmt.Sprint(":", port))
		if err != nil {
			continue
		}
		ln.Close()
		if pc, err := net.ListenPacket("udp", fmt.Sprint(":", port)); err == nil {
			pc.Close()
			return port
		}
	}
	t.Fatal("no free port")
	return 0
}

// options for a client.
type options struct {
	source string // torrent file or magnet link
	dir    string
	port   int
	utp    bool     // no TCP
	dht    []string // addresses of nodes, no DHT if it is empty
}

type client struct {
	name  string
	start func(t *testing.T, o options)
	noUTP bool
	noDHT bool
}

func command(t *testing.T, name string, args ...string) *exec.Cmd {
	c := exec.Command(name, args...)
	c.Env = append(os.Environ(), "http_proxy=", "HTTP_PROXY=", "no_proxy=*", "NO_PROXY=*")
	var out bytes.Buffer
	c.Stdout, c.Stderr = &out, &out
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.Process.Kill()
		c.Wait()
		if t.Failed() {
			t.Logf("output of %s:\n%.10000s", name, out.String())
		}
	})
	return c
}

var clients = []client{
	{name: "transmission", start: func(t *testing.T, o options) {
		need(t, "transmission-daemon", "transmission-remote")
		dir, rpc := t.TempDir(), freePort(t)
		settings, _ := json.Marshal(map[string]any{
			"download-dir": o.dir, "incomplete-dir-enabled": false, "peer-port": o.port, "rpc-port": rpc,
			"rpc-bind-address": "127.0.0.1", "rpc-authentication-required": false, "dht-enabled": o.dht != nil,
			"lpd-enabled": false, "utp-enabled": true, "tcp-enabled": !o.utp, "port-forwarding-enabled": false,
			"encryption": 1, "start-added-torrents": true, "ratio-limit-enabled": false,
		})
		os.WriteFile(filepath.Join(dir, "settings.json"), settings, 0o600)
		if o.dht != nil {
			nodes := strings.ReplaceAll(strings.Join(o.dht, "\n")+"\n", ":", " ")
			os.WriteFile(filepath.Join(dir, "dht.bootstrap"), []byte(nodes), 0o600)
		}
		command(t, "transmission-daemon", "-f", "-g", dir)
		for i := 0; ; i++ {
			out, err := exec.Command("transmission-remote", fmt.Sprint(rpc), "-a", o.source).CombinedOutput()
			if err == nil {
				return
			}
			if i == 50 {
				t.Fatalf("%v: %s", err, out)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}},
	{name: "libtorrent", start: func(t *testing.T, o options) {
		for _, python := range []string{"python3", "/usr/bin/python3.12", "/usr/bin/python3"} {
			if exec.Command(python, "-c", "import libtorrent").Run() != nil {
				continue
			}
			args := []string{"lt.py", "--port", fmt.Sprint(o.port), o.source, o.dir}
			if o.utp {
				args = append(args, "--utp")
			}
			if o.dht != nil {
				args = append(args, "--dht", o.dht[0])
			}
			command(t, python, args...)
			return
		}
		missing(t, "libtorrent")
	}},
	{name: "aria2", noUTP: true, noDHT: true, start: func(t *testing.T, o options) {
		need(t, "aria2c")
		command(t, "aria2c", "--no-conf", "--dir", o.dir, fmt.Sprintf("--listen-port=%d", o.port), "--enable-dht=false",
			"--enable-dht6=false", "--enable-peer-exchange=true", "--bt-enable-lpd=false", "--seed-ratio=0.0",
			"--check-integrity=true", "--allow-overwrite=true", "--file-allocation=none", "--follow-torrent=mem",
			"--bt-tracker-interval=2", o.source)
	}},
}

func need(t *testing.T, names ...string) {
	if runtime.GOOS == "windows" {
		// Package managers put a small program in place of the real one there.
		// Killing that leaves the real one running.
		t.Skip("programs can't be stopped reliably on Windows")
	}
	for _, n := range names {
		if _, err := exec.LookPath(n); err != nil {
			missing(t, n)
		}
	}
}

// missing skips a test, but not on GitHub Actions, where all clients should be
// there.
func missing(t *testing.T, name string) {
	if os.Getenv("ALL_CLIENTS") != "" {
		t.Fatal(name, "is missing")
	}
	t.Skip(name, "is not installed")
}

// content makes files and a torrent for them.
func content(t *testing.T, tracker string) (dir, file string, tor *metainfo.Torrent) {
	dir = t.TempDir()
	rnd := rand.NewChaCha8([32]byte{1})
	for name, size := range map[string]int64{"stuff/a/large": 30e6, "stuff/a/small": 5, "stuff/empty": 0, "stuff/é": 1e6} {
		name = filepath.Join(dir, name)
		os.MkdirAll(filepath.Dir(name), 0o755)
		f, err := os.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		io.CopyN(f, rnd, size)
		f.Close()
	}
	info, err := metainfo.Create(t.Context(), filepath.Join(dir, "stuff"), metainfo.Options{})
	if err != nil {
		t.Fatal(err)
	}
	tor = &metainfo.Torrent{Info: info}
	if tracker != "" {
		tor.Trackers = [][]string{{tracker}}
	}
	file = filepath.Join(t.TempDir(), "x.torrent")
	if err := os.WriteFile(file, tor.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir, file, tor
}

// waitFor waits until the files are complete in dir.
func waitFor(t *testing.T, info *metainfo.Info, from, dir string) {
	t.Helper()
	ok := func() bool {
		for _, f := range info.Files {
			if f.Length == 0 {
				continue // Transmission doesn't make empty files
			}
			st, err := os.Stat(filepath.Join(dir, f.Path))
			if err != nil || st.Size() != f.Length {
				return false
			}
			a, _ := os.ReadFile(filepath.Join(from, f.Path))
			b, _ := os.ReadFile(filepath.Join(dir, f.Path))
			if !bytes.Equal(a, b) {
				return false
			}
		}
		return true
	}
	for begin := time.Now(); !ok(); time.Sleep(200 * time.Millisecond) {
		if time.Since(begin) > 60*time.Second {
			t.Fatal("not complete after", time.Since(begin).Round(time.Second))
		}
	}
}

type testLog struct {
	t  *testing.T
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *testLog) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(b)
}

// ours starts piecework.
func ours(t *testing.T, tor *metainfo.Torrent, dir string, magnet bool, change ...func(*piecework.Config)) (*piecework.Client, *piecework.Torrent) {
	log := &testLog{t: t}
	cfg := piecework.Config{Dir: dir, NoDHT: true, Log: slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug}))}
	for _, f := range change {
		f(&cfg)
	}
	c, err := piecework.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.Close()
		if t.Failed() {
			t.Logf("log of piecework:\n%.10000s", log.b.String())
		}
	})
	var x *piecework.Torrent
	if magnet {
		x, err = c.AddMagnet(tor.Magnet())
	} else {
		x, err = c.Add(tor)
	}
	if err != nil {
		t.Fatal(err)
	}
	return c, x
}

// each runs a test for all other clients, with a torrent file and with a magnet
// link.
func each(t *testing.T, test func(t *testing.T, c client, magnet bool)) {
	for _, c := range clients {
		for _, magnet := range []bool{false, true} {
			name := c.name + "/file"
			if magnet {
				name = c.name + "/magnet"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, c, magnet)
			})
		}
	}
}

func TestDownload(t *testing.T) {
	t.Parallel()
	each(t, func(t *testing.T, c client, magnet bool) {
		ip := address(t)
		dir, file, tor := content(t, startTracker(t, ip))
		port := freePort(t)
		c.start(t, options{source: file, dir: dir, port: port})
		to := t.TempDir()
		_, x := ours(t, tor, to, magnet)
		x.AddPeer(netip.AddrPortFrom(ip, uint16(port)))
		waitFor(t, tor.Info, dir, to)
		if s := x.Stats(); s.Wasted > 5e6 {
			t.Errorf("%+v", s)
		}
	})
}

func TestShare(t *testing.T) {
	t.Parallel()
	each(t, func(t *testing.T, c client, magnet bool) {
		dir, file, tor := content(t, startTracker(t, address(t)))
		ours(t, tor, dir, false)
		if magnet {
			file = tor.Magnet().String()
		}
		time.Sleep(time.Second) // the tracker should know us first
		to := t.TempDir()
		c.start(t, options{source: file, dir: to, port: freePort(t)})
		waitFor(t, tor.Info, dir, to)
	})
}

// The same without TCP, in both directions.
func TestUTP(t *testing.T) {
	t.Parallel()
	for _, c := range clients {
		if c.noUTP {
			continue
		}
		t.Run(c.name+"/download", func(t *testing.T) {
			t.Parallel()
			ip := address(t)
			dir, file, tor := content(t, startTracker(t, ip))
			port := freePort(t)
			c.start(t, options{source: file, dir: dir, port: port, utp: true})
			to := t.TempDir()
			_, x := ours(t, tor, to, false)
			x.AddPeer(netip.AddrPortFrom(ip, uint16(port)))
			sawUTP := false
			for x.Stats().Left > 0 && !t.Failed() {
				for _, p := range x.Peers() {
					sawUTP = sawUTP || p.UTP
				}
				if t.Context().Err() != nil {
					break
				}
				time.Sleep(time.Millisecond)
			}
			waitFor(t, tor.Info, dir, to)
			if !sawUTP {
				t.Error("no connection with uTP")
			}
		})
		t.Run(c.name+"/share", func(t *testing.T) {
			t.Parallel()
			ip := address(t)
			dir, file, tor := content(t, startTracker(t, ip))
			_, x := ours(t, tor, dir, false)
			time.Sleep(time.Second)
			to, port := t.TempDir(), freePort(t)
			c.start(t, options{source: file, dir: to, port: port, utp: true})
			time.Sleep(2 * time.Second)
			x.AddPeer(netip.AddrPortFrom(ip, uint16(port))) // Transmission doesn't try uTP by itself
			waitFor(t, tor.Info, dir, to)
			if x.Stats().Uploaded < tor.Info.Length {
				t.Errorf("%+v", x.Stats())
			}
		})
	}
}

// All that the clients know is the address of one of our nodes. They must find
// each other through it.
func TestDHT(t *testing.T) {
	t.Parallel()
	for _, c := range clients {
		if c.noDHT {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ip := address(t)
			dir, file, tor := content(t, "")
			with := func(nodes ...string) func(*piecework.Config) {
				return func(c *piecework.Config) { c.NoDHT, c.DHTNodes = false, append([]string{}, nodes...) }
			}
			// Some nodes with nothing to share.
			var nodes []string
			for range 12 {
				node, err := piecework.New(piecework.Config{Dir: t.TempDir(), DHTNodes: append([]string{}, nodes...)})
				if err != nil {
					t.Fatal(err)
				}
				defer node.Close()
				nodes = append(nodes, netip.AddrPortFrom(ip, uint16(node.Port())).String())
			}
			c.start(t, options{source: file, dir: dir, port: freePort(t), dht: nodes})
			to := t.TempDir()
			ours(t, tor, to, true, with(nodes[0]))
			waitFor(t, tor.Info, dir, to)
		})
	}
}

// One of us has the files, and all clients download at the same time.
func TestMixedSwarm(t *testing.T) {
	t.Parallel()
	ip := address(t)
	dir, file, tor := content(t, startTracker(t, ip))
	ours(t, tor, dir, false, func(c *piecework.Config) { c.UploadLimit = 10e6 })
	time.Sleep(time.Second)
	var dirs []string
	for _, c := range clients {
		dirs = append(dirs, t.TempDir())
		c.start(t, options{source: file, dir: dirs[len(dirs)-1], port: freePort(t)})
	}
	for range 2 {
		dirs = append(dirs, t.TempDir())
		ours(t, tor, dirs[len(dirs)-1], false)
	}
	for _, d := range dirs {
		waitFor(t, tor.Info, dir, d)
	}
}
