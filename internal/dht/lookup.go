package dht

import (
	"context"
	"net/netip"
	"slices"
	"sync"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/netaddr"
)

const (
	parallel   = 4   // queries of a lookup at the same time
	maxVisited = 200 // nodes that a lookup asks at most
)

type step struct {
	contact
	state stepState
	token []byte
}

type stepState int

const (
	waiting stepState = iota
	asked
	answered
	silent
)

// lookup asks nodes closer and closer to target, until the k closest ones have
// answered. It returns those.
func (n *Node) lookup(ctx context.Context, target ID, method string, found func(origin netip.Addr, r bencode.Value)) []*step {
	args := bencode.Dict{"target": target[:]}
	if method == "get_peers" {
		args = bencode.Dict{"info_hash": target[:]}
	}
	var mu sync.Mutex
	var list []*step // sorted by distance
	seen := map[netip.AddrPort]bool{}
	self := ID(n.self())
	insert := func(c contact) {
		if seen[c.addr] || c.id == self || len(seen) >= 10*maxVisited {
			return
		}
		seen[c.addr] = true
		i, _ := slices.BinarySearchFunc(list, c.id, func(s *step, id ID) int {
			if closer(target, s.id, id) {
				return -1
			}
			return 1
		})
		list = slices.Insert(list, i, &step{contact: c})
	}
	n.mu.Lock()
	for _, c := range n.table.closest(target, 2*k) {
		insert(c)
	}
	n.mu.Unlock()

	// next returns the closest node that wasn't asked, unless k closer ones have
	// already answered. done is set if there will be no more.
	visited, running := 0, 0
	next := func() (s *step, done bool) {
		good := 0
		for _, s := range list {
			switch s.state {
			case answered:
				good++
			case waiting:
				if visited < maxVisited {
					s.state = asked
					visited++
					return s, false
				}
			}
			if good == k {
				break
			}
		}
		return nil, running == 0
	}
	change := sync.NewCond(&mu)
	var wg sync.WaitGroup
	for range parallel {
		wg.Go(func() {
			mu.Lock()
			defer mu.Unlock()
			for ctx.Err() == nil {
				s, done := next()
				if done {
					return
				}
				if s == nil {
					change.Wait()
					continue
				}
				running++
				mu.Unlock()
				r, err := n.query(ctx, s.addr, method, args)
				if err == nil && found != nil {
					found(s.addr.Addr(), r)
				}
				mu.Lock()
				running--
				s.state = silent
				if id := r.Get("id").Bytes(); err == nil && len(id) == 20 {
					// If it isn't who the others say, it doesn't count.
					if ID(id) == s.id {
						s.state, s.token = answered, r.Get("token").Bytes()
					}
					nodes := contacts(r.Get("nodes").Bytes())
					for _, c := range nodes[:min(len(nodes), 2*k)] {
						if netaddr.Believe(c.addr, s.addr.Addr()) {
							insert(c)
						}
					}
				}
				change.Broadcast()
			}
		})
	}
	wg.Wait()
	list = slices.DeleteFunc(list, func(s *step) bool { return s.state != answered })
	return list[:min(k, len(list))]
}

// Peers looks for peers with a torrent and calls found with those that a node at
// origin knows, from several goroutines. If port isn't 0, it is announced to the
// nodes nearest to the hash.
func (n *Node) Peers(ctx context.Context, hash ID, port int, found func(origin netip.Addr, peers []netip.AddrPort)) {
	list := n.lookup(ctx, hash, "get_peers", func(origin netip.Addr, r bencode.Value) {
		var peers []netip.AddrPort
		for v := range r.Get("values").List() {
			if b := v.Bytes(); len(b) == 6 || len(b) == 18 {
				peers = append(peers, netaddr.Parse(b, len(b))...)
			}
		}
		if len(peers) > 0 {
			found(origin, peers)
		}
	})
	if port == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, s := range list {
		if len(s.token) > 0 {
			wg.Go(func() {
				n.query(ctx, s.addr, "announce_peer", bencode.Dict{"info_hash": hash[:], "port": port, "token": s.token})
			})
		}
	}
	wg.Wait()
}
