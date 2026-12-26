package piecework

import (
	"context"
	"math/rand/v2"
	"net/netip"
	"time"

	"github.com/i-redspector/piecework/internal/wire"
)

const (
	maxCandidates = 2000
	maxDialing    = 20
	maxFails      = 4
)

// candidate is an address where a peer could be.
type candidate struct {
	next   time.Time // not before this time
	fails  int
	seed   bool // is not needed when we are complete
	dialed bool // a connection is open or being opened
}

// source tells who has given us an address.
type source int

const (
	fromUser source = iota
	fromTracker
	fromDHT
	fromPEX
)

// addPeers adds addresses that someone on the network has sent. The sender is at
// origin.
//
// Anyone can send any address, for example to find out what is in our local
// network or to make many clients connect to a victim. So strangers on the
// internet cannot send us to local addresses, and those that are easiest to use
// (the DHT and other peers) not to the ports of well-known services either.
func (t *Torrent) addPeers(from source, origin netip.Addr, addrs []netip.AddrPort) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, a := range addrs {
		a = netip.AddrPortFrom(a.Addr().Unmap(), a.Port())
		if !isGlobal(a.Addr()) && isGlobal(origin) || from >= fromDHT && a.Port() < 1024 {
			continue
		}
		t.addCandidate(a)
	}
	t.wake()
}

func (t *Torrent) addCandidate(a netip.AddrPort) {
	a = netip.AddrPortFrom(a.Addr().Unmap(), a.Port())
	ip := a.Addr()
	if !a.IsValid() || a.Port() == 0 || ip.IsUnspecified() || ip.IsMulticast() || ip == netip.AddrFrom4([4]byte{255, 255, 255, 255}) {
		return
	}
	if t.candidates[a] != nil {
		return
	}
	if len(t.candidates) >= maxCandidates {
		// Something must go. The order of a map is random enough.
		for old, c := range t.candidates {
			if !c.dialed {
				delete(t.candidates, old)
				break
			}
		}
	}
	t.candidates[a] = &candidate{}
}

var sharedNet = netip.MustParsePrefix("100.64.0.0/10")

// isGlobal tells whether an address is on the internet and not in a local
// network.
func isGlobal(ip netip.Addr) bool {
	ip = ip.Unmap()
	return ip.IsGlobalUnicast() && !ip.IsPrivate() && !sharedNet.Contains(ip)
}

// dialMore opens connections as long as there are too few.
func (t *Torrent) dialMore() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx.Err() != nil || t.info != nil && t.have == nil {
		return
	}
	now := time.Now()
	complete := t.complete()
	for t.dialing < maxDialing && len(t.peers)+t.dialing < t.c.cfg.MaxPeers {
		var addr netip.AddrPort
		var best *candidate
		n := 0
		for a, c := range t.candidates {
			if c.dialed || c.next.After(now) || complete && c.seed || t.connected(a) {
				continue
			}
			if best == nil || c.fails < best.fails {
				addr, best, n = a, c, 1
			} else if n++; c.fails == best.fails && rand.IntN(n) == 0 {
				addr, best = a, c
			}
		}
		if best == nil {
			return
		}
		best.dialed = true
		t.dialing++
		t.wg.Go(func() { t.dial(addr, best) })
	}
}

// connected tells whether a peer can be reached at a.
func (t *Torrent) connected(a netip.AddrPort) bool {
	for p := range t.peers {
		if p.listen == a {
			return true
		}
	}
	return false
}

// dial connects to an address and stays there until the connection ends.
func (t *Torrent) dial(a netip.AddrPort, c *candidate) {
	open := false
	opened := func() {
		if !open {
			open = true
			t.mu.Lock()
			t.dialing--
			t.mu.Unlock()
		}
	}
	defer t.wake()
	defer opened()

	start := time.Now()
	err := func() error {
		if t.c.banned(a.Addr()) {
			return errBanned
		}
		ctx, cancel := context.WithTimeout(t.ctx, handshakeTime)
		defer cancel()
		conn, utp, err := t.c.dial(ctx, a)
		if err != nil {
			return err
		}
		stop := context.AfterFunc(ctx, func() { conn.Close() })
		conn.SetDeadline(time.Now().Add(handshakeTime))
		h, err := func() (wire.Handshake, error) {
			if _, err := conn.Write(t.handshake().Append(nil)); err != nil {
				return wire.Handshake{}, err
			}
			return wire.ReadHandshake(conn)
		}()
		if !stop() || err != nil {
			conn.Close()
			if err == nil {
				err = ctx.Err()
			}
			return err
		}
		if h.InfoHash != t.hash {
			conn.Close()
			return violation("another info hash")
		}
		opened()
		return t.serve(conn, a, &h, false, utp)
	}()

	t.mu.Lock()
	defer t.mu.Unlock()
	c.dialed = false
	t.log.Debug("connection ended", "addr", a, "err", err)
	switch {
	case err == errSelf || err == errBanned:
		delete(t.candidates, a)
		return
	case time.Since(start) > time.Minute:
		c.fails = 0
	default:
		c.fails++
	}
	if c.fails >= maxFails {
		delete(t.candidates, a) // the tracker may name it again
		return
	}
	c.next = time.Now().Add(15 * time.Second << (2 * c.fails))
}
