package piecework

import (
	"context"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/i-redspector/piecework/internal/dht"
	"github.com/i-redspector/piecework/internal/tracker"
	"github.com/i-redspector/piecework/internal/utp"
)

const (
	minInterval = time.Minute // between announces, whatever the tracker says
	maxInterval = 2 * time.Hour
	dhtInterval = 15 * time.Minute // announced peers are forgotten after 30
	fewPeers    = 10               // with less, the DHT is asked more often
)

// DHTNodes are the nodes that a new client asks first.
var DHTNodes = []string{
	"dht.libtorrent.org:25401",
	"dht.transmissionbt.com:6881",
	"router.bittorrent.com:6881",
	"router.utorrent.com:6881",
}

// discover looks for peers until the torrent is closed.
func (t *Torrent) discover() {
	var wg sync.WaitGroup
	if len(t.trackers) > 0 {
		wg.Go(t.askTrackers)
	}
	if t.c.dht != nil {
		wg.Go(t.askDHT)
	}
	wg.Wait()
}

func (t *Torrent) askDHT() {
	for soon := 10 * time.Second; ; {
		select {
		case <-t.gotInfo:
			if t.info.Private {
				return
			}
		default:
		}
		t.c.dht.Peers(t.ctx, dht.ID(t.hash), t.c.port, func(origin netip.Addr, peers []netip.AddrPort) {
			t.addPeers(fromDHT, origin, peers)
		})
		wait := dhtInterval
		t.mu.Lock()
		if len(t.peers) < fewPeers && !t.complete() {
			// Someone else may have started a moment ago too.
			wait = soon
			soon = min(2*soon, time.Minute)
		}
		t.mu.Unlock()
		if t.c.dht.Len() == 0 {
			wait = 5 * time.Second // it is still starting
		}
		if !t.sleep(wait) {
			return
		}
	}
}

// sleep returns false if the torrent is closed.
func (t *Torrent) sleep(d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-t.ctx.Done():
		return false
	}
}

// askTrackers announces the torrent as BEP 12 says: the trackers of a tier are
// tried in random order, those that work come first from then on, and the next
// tier is only for when all of the previous one fail.
func (t *Torrent) askTrackers() {
	var tiers [][]string
	for _, tier := range t.trackers {
		tier = slices.Clone(tier)
		rand.Shuffle(len(tier), func(i, j int) { tier[i], tier[j] = tier[j], tier[i] })
		tiers = append(tiers, tier)
	}
	key := rand.Uint32()
	started := map[string]bool{} // trackers that know about us
	completed := t.done
	// Whoever had everything from the beginning has not completed a download.
	announce := func(ctx context.Context, url string, event tracker.Event) (*tracker.Response, error) {
		t.mu.Lock()
		r := tracker.Request{
			InfoHash: t.hash, PeerID: t.c.id, Port: t.c.port, Key: key, NumWant: 80, Event: event,
			Uploaded: t.up.total, Downloaded: t.down.total, Left: t.left,
		}
		if t.info == nil {
			r.Left = 1 // is not known, but 0 would mean a seed
		}
		t.mu.Unlock()
		if event == tracker.Stopped {
			r.NumWant = 0
		}
		return t.c.trackers.Announce(ctx, url, r)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for url := range started {
			wg.Go(func() { announce(ctx, url, tracker.Stopped) })
		}
		wg.Wait()
	}()

	// The number of pieces that are left should be right from the beginning.
	select {
	case <-t.gotInfo:
		if !t.waitReady() {
			return
		}
	default:
	}
	if t.complete() {
		completed = nil
	}
	fails := 0
	event := tracker.None
	for {
		wait := time.Duration(0)
		func() {
			for _, tier := range tiers {
				for i, url := range tier {
					ev := event
					if !started[url] {
						ev = tracker.Started
					}
					r, err := announce(t.ctx, url, ev)
					if t.ctx.Err() != nil {
						return
					}
					if err != nil {
						t.log.Warn("tracker failed", "url", printableURL(url), "err", err)
						continue
					}
					t.log.Info("tracker answered", "url", printableURL(url), "peers", len(r.Peers))
					started[url] = true
					t.addPeers(fromTracker, r.Origin, r.Peers)
					copy(tier[1:i+1], tier[:i])
					tier[0] = url
					wait = min(max(r.Interval, minInterval), maxInterval)
					return
				}
			}
		}()
		event = tracker.None
		if wait == 0 {
			wait = min(30*time.Second<<fails, time.Hour)
			fails = min(fails+1, 10)
		} else {
			fails = 0
		}
		select {
		case <-time.After(wait):
		case <-completed:
			completed, event = nil, tracker.Completed
		case <-t.ctx.Done():
			return
		}
	}
}

// waitReady waits until the files have been checked.
func (t *Torrent) waitReady() bool {
	for {
		t.mu.Lock()
		ready := t.have != nil
		t.mu.Unlock()
		if ready {
			return true
		}
		if !t.sleep(100 * time.Millisecond) {
			return false
		}
	}
}

func printableURL(s string) string {
	if s = printable(s); len(s) == 40 {
		s += "..."
	}
	return s
}

// startUDP opens the port for UDP, which the DHT and uTP share.
func (c *Client) startUDP() error {
	if c.cfg.NoDHT && c.cfg.NoUTP {
		return nil
	}
	pc, err := c.net.ListenPacket(c.port)
	if err != nil {
		return err
	}
	if u, ok := pc.(*net.UDPConn); ok {
		u.SetReadBuffer(4 << 20) // the system may allow less
	}
	c.udp = pc
	send := func(b []byte, to netip.AddrPort) { pc.WriteTo(b, net.UDPAddrFromAddrPort(to)) }
	if !c.cfg.NoUTP {
		c.utp = utp.New(pc.LocalAddr(), send)
		c.wg.Go(func() { c.accept(c.utp, true) })
	}
	if !c.cfg.NoDHT {
		var saved []byte
		if c.cfg.StateDir != "" {
			saved, _ = os.ReadFile(filepath.Join(c.cfg.StateDir, "dht"))
		}
		nodes := c.cfg.DHTNodes
		if nodes == nil {
			nodes = DHTNodes
		}
		c.dht = dht.New(dht.Config{Send: send, Bootstrap: nodes, Saved: saved, Log: c.log})
		c.wg.Go(func() { c.dht.Run(c.ctx) })
	}
	c.wg.Go(func() { c.readPackets(pc) })
	return nil
}

func (c *Client) readPackets(pc net.PacketConn) {
	b := make([]byte, 64<<10)
	for {
		n, from, err := pc.ReadFrom(b)
		if c.ctx.Err() != nil {
			return
		}
		if err != nil {
			// On Windows, an ICMP message for an earlier packet is an error here.
			c.log.Debug("cannot read from UDP", "err", err)
			time.Sleep(time.Millisecond)
			continue
		}
		a := from.(*net.UDPAddr).AddrPort()
		a = netip.AddrPortFrom(a.Addr().Unmap(), a.Port())
		// Messages of the DHT are dictionaries, and those of uTP begin with a
		// byte whose lower half is 1.
		if n > 0 && b[0] == 'd' {
			if c.dht != nil {
				c.dht.Handle(b[:n], a)
			}
		} else if c.utp != nil {
			c.utp.Handle(b[:n], a)
		}
	}
}
