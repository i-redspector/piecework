// Package piecework is a BitTorrent client.
//
// A Client has a port where peers can connect, and any number of torrents:
//
//	c, err := piecework.New(piecework.Config{Dir: "downloads"})
//	defer c.Close()
//	t, err := c.Add(torrent)
//	err = t.Wait(ctx)
package piecework

import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/i-redspector/piecework/internal/dht"
	"github.com/i-redspector/piecework/internal/tracker"
	"github.com/i-redspector/piecework/internal/utp"
	"github.com/i-redspector/piecework/internal/wire"
	"github.com/i-redspector/piecework/metainfo"
)

// Version is what other clients are told.
const Version = "piecework 0.1"

// peerIDPrefix is the name and version in the style of BEP 20.
const peerIDPrefix = "-PW0010-"

// Config has the settings of a Client. The zero value of each field is the
// default.
type Config struct {
	Dir           string // for the files, the current directory by default
	StateDir      string // for what is known about torrents, nothing is kept without it
	Port          int    // for TCP and UDP, any free one by default
	MaxPeers      int    // for each torrent, 60 by default
	UploadSlots   int    // peers that can download at the same time, 8 by default
	UploadLimit   int    // bytes per second for all torrents, no limit by default
	DownloadLimit int
	SeedOnly      bool // torrents fail if their files are not complete
	NoDHT         bool
	DHTNodes      []string // to ask first instead of those in the variable DHTNodes
	NoPEX         bool
	NoUTP         bool
	Log           *slog.Logger // nothing is logged by default

	network network // for tests
}

// network is what the client needs from the operating system. Tests have one
// that is only in memory.
type network interface {
	Listen(port int) (net.Listener, error)
	ListenPacket(port int) (net.PacketConn, error)
	Dial(ctx context.Context, addr netip.AddrPort) (net.Conn, error)
}

// Client downloads and shares torrents.
type Client struct {
	cfg       Config
	log       *slog.Logger
	net       network
	id        [20]byte
	port      int
	ctx       context.Context
	cancel    context.CancelFunc
	ln        net.Listener
	udp       net.PacketConn // nil without DHT and uTP
	utp       *utp.Socket
	trackers  *tracker.Client
	up, down  *limiter
	dht       *dht.Node
	verifiers int
	wg        sync.WaitGroup
	greeting  chan struct{} // holds a token for each handshake

	mu       sync.Mutex
	closed   bool
	torrents map[metainfo.Hash]*Torrent
	bans     map[netip.Addr]bool
}

// New starts a client.
func New(cfg Config) (*Client, error) {
	if cfg.MaxPeers == 0 {
		cfg.MaxPeers = 60
	}
	if cfg.UploadSlots == 0 {
		cfg.UploadSlots = 8
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	if cfg.network == nil {
		cfg.network = osNetwork{}
	}
	dir, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, err
	}
	cfg.Dir = dir
	if cfg.StateDir != "" {
		if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
			return nil, err
		}
	}
	c := &Client{
		cfg: cfg, log: cfg.Log, net: cfg.network, up: newLimiter(cfg.UploadLimit), down: newLimiter(cfg.DownloadLimit),
		verifiers: runtime.GOMAXPROCS(0), greeting: make(chan struct{}, 50),
		torrents: map[metainfo.Hash]*Torrent{}, bans: map[netip.Addr]bool{},
	}
	copy(c.id[:], peerIDPrefix)
	rand.Read(c.id[len(peerIDPrefix):])
	c.trackers = &tracker.Client{ListenPacket: func() (net.PacketConn, error) { return c.net.ListenPacket(0) }}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	for try := 1; ; try++ {
		if c.ln, err = c.net.Listen(cfg.Port); err != nil {
			return nil, err
		}
		c.port = portOf(c.ln.Addr())
		if err = c.startUDP(); err == nil {
			break
		}
		c.ln.Close()
		if cfg.Port != 0 || try == 10 {
			return nil, err
		}
		// Any port will do, but it must be free for TCP and UDP.
	}
	c.wg.Go(func() { c.accept(c.ln, false) })
	return c, nil
}

func portOf(a net.Addr) int {
	ap, err := netip.ParseAddrPort(a.String())
	if err != nil {
		return 0
	}
	return int(ap.Port())
}

type osNetwork struct{}

func (osNetwork) Listen(port int) (net.Listener, error) {
	return net.Listen("tcp", fmt.Sprintf(":%d", port))
}

func (osNetwork) ListenPacket(port int) (net.PacketConn, error) {
	return net.ListenPacket("udp", fmt.Sprintf(":%d", port))
}

func (osNetwork) Dial(ctx context.Context, a netip.AddrPort) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "tcp", a.String())
}

// Port returns the port where peers can connect.
func (c *Client) Port() int { return c.port }

// Add starts a torrent. If the client already has it, that one is returned.
func (c *Client) Add(m *metainfo.Torrent) (*Torrent, error) {
	return c.add(m.Info.Hash(), func(t *Torrent) {
		t.trackers = m.Trackers
		t.setInfo(m.Info)
	})
}

// AddMagnet starts a torrent that gets its info dictionary from other peers.
func (c *Client) AddMagnet(m *metainfo.Magnet) (*Torrent, error) {
	return c.add(m.Hash, func(t *Torrent) {
		t.name = printable(m.Name)
		if len(m.Trackers) > 0 {
			// A magnet link has no tiers. They are all asked, one after the other.
			t.trackers = [][]string{m.Trackers}
		}
		for _, p := range m.Peers {
			if a, err := netip.ParseAddrPort(p); err == nil {
				t.addCandidate(a)
			}
		}
		// An earlier run may have got the info already.
		if s := c.loadState(m.Hash); s != nil && sha1.Sum(s.info) == m.Hash {
			if info, err := metainfo.ParseInfo(slices.Clone(s.info)); err == nil {
				t.setInfo(info)
			}
		}
	})
}

func (c *Client) add(hash metainfo.Hash, setup func(t *Torrent)) (*Torrent, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("client is closed")
	}
	if t := c.torrents[hash]; t != nil {
		return t, nil
	}
	t := newTorrent(c, hash)
	setup(t)
	c.torrents[hash] = t
	c.wg.Go(t.run)
	return t, nil
}

func (c *Client) forget(t *Torrent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.torrents[t.hash] == t {
		delete(c.torrents, t.hash)
	}
}

// Close closes all torrents and stops the client.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	torrents := make([]*Torrent, 0, len(c.torrents))
	for _, t := range c.torrents {
		torrents = append(torrents, t)
	}
	c.mu.Unlock()
	for _, t := range torrents {
		t.cancel(ErrClosed)
	}
	c.ln.Close()
	for _, t := range torrents {
		<-t.stopped
	}
	c.cancel()
	if c.utp != nil {
		c.utp.Close()
	}
	if c.udp != nil {
		c.udp.Close()
	}
	c.wg.Wait()
	if c.dht != nil && c.cfg.StateDir != "" && c.dht.Len() > 0 {
		return writeFile(filepath.Join(c.cfg.StateDir, "dht"), c.dht.Save())
	}
	return nil
}

// accept takes connections from other peers.
func (c *Client) accept(ln net.Listener, utp bool) {
	for {
		conn, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			c.log.Warn("cannot accept", "err", err)
			time.Sleep(100 * time.Millisecond) // too many open files, probably
			continue
		}
		select {
		case c.greeting <- struct{}{}:
		default:
			conn.Close()
			continue
		}
		c.wg.Go(func() { c.greet(conn, utp) })
	}
}

// greet finds out which torrent an incoming connection is for.
func (c *Client) greet(conn net.Conn, utp bool) {
	waiting := true
	done := func() {
		if waiting {
			waiting = false
			<-c.greeting
		}
	}
	defer done()
	defer conn.Close()
	ap, err := netip.ParseAddrPort(conn.RemoteAddr().String())
	if err != nil {
		return
	}
	addr := netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
	if c.banned(addr.Addr()) {
		return
	}
	conn.SetDeadline(time.Now().Add(handshakeTime))
	h, err := wire.ReadHandshake(conn)
	if err != nil {
		return
	}
	c.mu.Lock()
	t := c.torrents[h.InfoHash]
	c.mu.Unlock()
	if t == nil {
		return
	}
	t.mu.Lock()
	checking := t.info != nil && t.have == nil
	t.mu.Unlock()
	if checking {
		return
	}
	if _, err := conn.Write(t.handshake().Append(nil)); err != nil {
		return
	}
	done()
	t.serve(conn, addr, &h, true, utp)
}

// dial connects to a peer, with TCP if possible. Behind some routers a peer can
// only be reached with uTP, so that is tried when TCP fails or takes long.
func (c *Client) dial(ctx context.Context, a netip.AddrPort) (conn net.Conn, overUTP bool, err error) {
	if c.utp == nil {
		conn, err = c.net.Dial(ctx, a)
		return conn, false, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		conn net.Conn
		utp  bool
		err  error
	}
	results := make(chan result)
	try := func(utp bool, dial func(context.Context, netip.AddrPort) (net.Conn, error)) {
		conn, err := dial(ctx, a)
		select {
		case results <- result{conn, utp, err}:
		case <-ctx.Done():
			if err == nil {
				conn.Close() // the other one was faster
			}
		}
	}
	c.wg.Go(func() { try(false, c.net.Dial) })
	late := time.NewTimer(2 * time.Second)
	defer late.Stop()
	second, running := false, 1
	for {
		start := false
		select {
		case r := <-results:
			if r.err == nil {
				return r.conn, r.utp, nil
			}
			err, start = r.err, true
			running--
		case <-late.C:
			start = true
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
		if start && !second {
			second = true
			running++
			c.wg.Go(func() { try(true, c.utp.Dial) })
		}
		if running == 0 {
			return nil, false, err
		}
	}
}

func (c *Client) banned(ip netip.Addr) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bans[ip]
}

// ban hangs up on everyone at the address of p and takes no more connections
// from there. It is called with mu held.
func (t *Torrent) ban(p *peer, why string) {
	ip := p.addr.Addr()
	t.c.mu.Lock()
	known := t.c.bans[ip]
	t.c.bans[ip] = true
	t.c.mu.Unlock()
	if !known {
		t.log.Warn("banned", "addr", ip, "client", p.client, "reason", why)
	}
	for q := range t.peers {
		if q.addr.Addr() == ip {
			q.close(errBanned)
		}
	}
}
