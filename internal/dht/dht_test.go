package dht

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/simnet"
)

// The test vectors of BEP 42.
func TestSecureID(t *testing.T) {
	for _, tt := range []struct {
		ip     string
		r      byte
		prefix string
	}{
		{"124.31.75.21", 1, "5fbfbf"}, {"21.75.31.124", 86, "5a3ce9"}, {"65.23.51.170", 22, "a5d432"},
		{"84.124.73.14", 65, "1b0321"}, {"43.213.53.83", 90, "e56f6c"},
	} {
		ip := netip.MustParseAddr(tt.ip)
		want, _ := hex.DecodeString(tt.prefix)
		for range 10 {
			id := secureID(ip, tt.r)
			if id[0] != want[0] || id[1] != want[1] || id[2]&0xf8 != want[2]&0xf8 || id[19] != tt.r || !secure(id, ip) {
				t.Errorf("%s: got %x, want %s", tt.ip, id, tt.prefix)
			}
			if secure(id, netip.MustParseAddr("8.8.8.8")) {
				t.Error("ID is good for another address")
			}
		}
	}
}

func TestDistance(t *testing.T) {
	for range 1000 {
		a, b, c := randomID(), randomID(), randomID()
		var x, y [20]byte
		for i := range a {
			x[i], y[i] = a[i]^c[i], b[i]^c[i]
		}
		if closer(c, a, b) != (bytes.Compare(x[:], y[:]) < 0) || near(a, a) != 160 {
			t.Fatal("wrong for", a, b, c)
		}
		n := rand.IntN(160)
		d := a
		d[n/8] ^= 0x80 >> (n % 8)
		if near(a, d) != n {
			t.Fatal("near is", near(a, d), "want", n)
		}
	}
}

// testNode is a node in a simulated network.
type testNode struct {
	*Node
	addr netip.AddrPort
	stop func()
}

func run(t *testing.T, h *simnet.Host, cfg Config) *testNode {
	pc, err := h.ListenPacket(6881)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Send = func(b []byte, to netip.AddrPort) { pc.WriteTo(b, net.UDPAddrFromAddrPort(to)) }
	cfg.Log = slog.New(slog.DiscardHandler)
	n := New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		b := make([]byte, 2000)
		for {
			size, from, err := pc.ReadFrom(b)
			if err != nil {
				return
			}
			n.Handle(b[:size], from.(*net.UDPAddr).AddrPort())
		}
	})
	wg.Go(func() { n.Run(ctx) })
	return &testNode{n, netip.AddrPortFrom(h.Addr(), 6881), func() { cancel(); pc.Close(); wg.Wait() }}
}

// 300 nodes that only know the first one at the beginning find each other, and
// whoever looks for a torrent finds those that have announced it. A tenth of all
// packets gets lost.
func TestNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := simnet.New()
		defer time.Sleep(time.Minute)
		var nodes []*testNode
		for i := range 300 {
			link := simnet.Link{Delay: rand.N(100 * time.Millisecond), Loss: 0.1}
			cfg := Config{}
			if i > 0 {
				cfg.Bootstrap = []string{nodes[0].addr.String()}
			}
			n := run(t, sim.Host(fmt.Sprintf("20.%d.%d.1", i/200, i%200), link), cfg)
			defer func() { n.stop() }()
			nodes = append(nodes, n)
			time.Sleep(time.Second)
		}
		time.Sleep(20 * time.Minute)

		// Enough others say which address a node has, so its ID fits it.
		fits := 0
		for _, n := range nodes {
			if secure(n.id, n.addr.Addr()) {
				fits++
			}
		}
		if fits < 290 {
			t.Error("only", fits, "IDs fit the address")
		}

		look := func(n *testNode, hash ID, port int) (peers []netip.AddrPort) {
			var mu sync.Mutex
			n.Peers(t.Context(), hash, port, func(_ netip.Addr, list []netip.AddrPort) {
				mu.Lock()
				defer mu.Unlock()
				peers = append(peers, list...)
			})
			slices.SortFunc(peers, netip.AddrPort.Compare)
			return slices.Compact(peers)
		}
		found, all := 0, 0
		for i := range 30 {
			hash := randomID()
			a, b, c := nodes[rand.IntN(100)], nodes[100+rand.IntN(100)], nodes[200+rand.IntN(100)]
			look(a, hash, 1000+i)
			look(b, hash, 2000+i)
			begin := time.Now()
			got := look(c, hash, 0)
			for _, want := range []netip.AddrPort{
				netip.AddrPortFrom(a.addr.Addr(), uint16(1000+i)), netip.AddrPortFrom(b.addr.Addr(), uint16(2000+i)),
			} {
				all++
				if slices.Contains(got, want) {
					found++
				}
			}
			if len(got) > 2 {
				t.Error("too many peers:", got)
			}
			if d := time.Since(begin); d > 30*time.Second {
				t.Error("search took", d)
			}
		}
		t.Logf("found %d of %d", found, all)
		if found < all {
			t.Error("some were not found")
		}

		// A node that starts again needs nobody to help it.
		saved := nodes[50].Save()
		nodes[50].stop()
		again := run(t, sim.Host("20.3.0.1", simnet.Link{Delay: 10 * time.Millisecond}), Config{Saved: saved})
		defer again.stop()
		time.Sleep(time.Minute)
		if again.Len() < 20 {
			t.Error("only", again.Len(), "nodes after a restart")
		}

		// After half an hour, announced peers are forgotten.
		time.Sleep(peerLifetime + 2*time.Minute)
		for i, n := range nodes {
			n.mu.Lock()
			if len(n.peers) > 0 && i != 50 {
				t.Error("node", i, "still has peers")
			}
			n.mu.Unlock()
		}
	})
}

func send(n *Node, d bencode.Dict, from string) bencode.Value {
	var out []byte
	n.cfg.Send = func(b []byte, _ netip.AddrPort) { out = b }
	n.Handle(bencode.Append(nil, d), netip.MustParseAddrPort(from))
	v, _ := bencode.Decode(out)
	return v
}

func TestTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := New(Config{Log: slog.New(slog.DiscardHandler)})
		id, hash := randomID(), randomID()
		// Read-only, so that the node doesn't ask back.
		q := func(method string, args bencode.Dict, from string) bencode.Value {
			args["id"], args["info_hash"] = id[:], hash[:]
			return send(n, bencode.Dict{"t": "x", "y": "q", "q": method, "a": args, "ro": 1}, from)
		}
		token := q("get_peers", bencode.Dict{}, "1.2.3.4:5").Get("r").Get("token").String()
		announce := func(token, from string) bool {
			v := q("announce_peer", bencode.Dict{"token": token, "port": 77}, from)
			return v.Get("y").String() == "r"
		}
		if token == "" || !announce(token, "1.2.3.4:9") {
			t.Error("good token was refused")
		}
		if announce(token, "1.2.3.5:5") || announce("", "1.2.3.4:5") || announce(token[1:], "1.2.3.4:5") {
			t.Error("bad token was accepted")
		}
		time.Sleep(secretTime + time.Second)
		if !announce(token, "1.2.3.4:5") {
			t.Error("token of 5 minutes was refused")
		}
		time.Sleep(secretTime + time.Second)
		if announce(token, "1.2.3.4:5") {
			t.Error("token of 10 minutes was accepted")
		}
		v := q("get_peers", bencode.Dict{}, "9.9.9.9:9")
		for p := range v.Get("r").Get("values").List() {
			if p.String() != "\x01\x02\x03\x04\x00\x4d" {
				t.Errorf("peer is %q", p)
			}
		}
		if ip := v.Get("ip").String(); ip != "\x09\x09\x09\x09\x00\x09" {
			t.Errorf("ip is %q", ip)
		}
	})
}

// However much is announced, the memory and the answers stay small.
func TestFlood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := New(Config{Log: slog.New(slog.DiscardHandler)})
		from := func(i int) netip.AddrPort {
			return netip.AddrPortFrom(netip.AddrFrom4([4]byte{50, byte(i >> 16), byte(i >> 8), byte(i)}), 1000)
		}
		for i := range 5000 {
			n.store(randomID(), from(i))
			n.store(ID{1}, from(i))
		}
		if len(n.peers) > maxHashes || len(n.peers[ID{1}]) > maxPeers {
			t.Error(len(n.peers), "hashes,", len(n.peers[ID{1}]), "peers")
		}
		hash, id := ID{1}, randomID()
		get := bencode.Dict{"t": "x", "y": "q", "q": "get_peers", "ro": 1, "a": bencode.Dict{"id": id[:], "info_hash": hash[:]}}
		if v := send(n, get, "1.2.3.4:5"); len(v.Raw()) > 700 {
			t.Error("answer has", len(v.Raw()), "bytes")
		}
		answers := 0
		for range 10 * rateLimit {
			if send(n, get, "1.2.3.4:5").Exists() {
				answers++
			}
		}
		if answers >= rateLimit {
			t.Error(answers, "answers in no time")
		}
		// An answer must come from the node that was asked.
		var asked []byte
		n.cfg.Send = func(b []byte, _ netip.AddrPort) { asked = b }
		go n.query(t.Context(), from(1), "ping", nil)
		synctest.Wait()
		q, _ := bencode.Decode(asked)
		answer := bencode.Append(nil, bencode.Dict{"t": q.Get("t"), "y": "r", "r": bencode.Dict{"id": id[:]}})
		n.Handle(answer, from(2))
		if n.Len() > 0 {
			t.Error("answer from someone else was accepted")
		}
		n.Handle(answer, from(1))
		if n.Len() != 1 {
			t.Error("answer was not accepted")
		}
		n.table = table{}
		// Whoever fakes an answer must guess the number of the query.
		for i := range 1000 {
			n.Handle(bencode.Append(nil, bencode.Dict{"t": fmt.Sprint(i), "y": "r", "r": bencode.Dict{"id": id[:]}}), from(i))
		}
		if n.Len() > 0 {
			t.Error("unknown nodes are in the table")
		}
	})
}

// Nodes that don't keep each other must not send pings back and forth.
func TestNoPingStorm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := simnet.New()
		defer time.Sleep(time.Minute)
		h := sim.Host("20.0.0.1", simnet.Link{Delay: time.Millisecond})
		var nodes []*Node
		for i := range 10 { // all at the same address
			pc, _ := h.ListenPacket(1000 + i)
			defer pc.Close()
			n := New(Config{Log: slog.New(slog.DiscardHandler),
				Send: func(b []byte, to netip.AddrPort) { pc.WriteTo(b, net.UDPAddrFromAddrPort(to)) }})
			nodes = append(nodes, n)
			go func() {
				b := make([]byte, 2000)
				for {
					size, from, err := pc.ReadFrom(b)
					if err != nil {
						return
					}
					n.Handle(b[:size], from.(*net.UDPAddr).AddrPort())
				}
			}()
		}
		for i := range nodes {
			for j := range nodes {
				nodes[i].AddNode(t.Context(), netip.AddrPortFrom(h.Addr(), uint16(1000+j)))
			}
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if h.Sent > 100000 {
			t.Error("10 nodes have sent", h.Sent, "bytes")
		}
	})
}

func TestTable(t *testing.T) {
	var tab table
	self := randomID()
	now := time.Now()
	addr := func(i int) netip.AddrPort {
		return netip.AddrPortFrom(netip.AddrFrom4([4]byte{60, 0, byte(i >> 8), byte(i)}), 1000)
	}
	var all []contact
	for i := range 3000 {
		c := contact{randomID(), addr(i)}
		tab.add(self, c, now)
		all = append(all, c)
	}
	for i, b := range tab {
		if len(b) > k {
			t.Errorf("bucket %d has %d nodes", i, len(b))
		}
		for _, e := range b {
			if near(self, e.id) != i {
				t.Errorf("node with %d common bits is in bucket %d", near(self, e.id), i)
			}
		}
	}
	// A bucket that isn't full has all nodes that belong there.
	count := map[int]int{}
	for _, c := range all {
		count[near(self, c.id)]++
	}
	for i, b := range tab {
		if len(b) != min(k, count[i]) {
			t.Errorf("bucket %d has %d of %d nodes", i, len(b), count[i])
		}
	}
	got := tab.closest(self, k)
	if !slices.IsSortedFunc(got, func(a, b contact) int {
		if closer(self, a.id, b.id) {
			return -1
		}
		return 1
	}) || len(got) != k || near(got[0].id, self) < 8 {
		t.Error("closest nodes are", got)
	}
	// One that never answers makes room for another.
	full := tab[0][0]
	for range 2 {
		tab.failed(full.addr)
	}
	c := contact{full.id, addr(5000)}
	c.id[19]++
	if _, room := tab.seen(self, c, now); !room {
		t.Error("no room in place of a silent node")
	}
	tab.add(self, c, now)
	if tab.find(full.addr) != nil || tab.find(c.addr) == nil {
		t.Error("silent node was not replaced")
	}
	// Many IDs at one address get one place.
	tab = table{}
	for range 1000 {
		tab.add(self, contact{randomID(), netip.AddrPortFrom(addr(1).Addr(), uint16(1+rand.IntN(60000)))}, now)
	}
	for i, b := range tab {
		if len(b) > 1 {
			t.Errorf("bucket %d has %d nodes with the same address", i, len(b))
		}
	}
	id, stale := tab.stale(self, now.Add(time.Hour))
	if !stale || near(id, self) > 12 {
		t.Error("stale bucket is", near(id, self), stale)
	}
}

func FuzzHandle(f *testing.F) {
	id := randomID()
	for _, q := range []string{"ping", "find_node", "get_peers", "announce_peer"} {
		f.Add(bencode.Append(nil, bencode.Dict{"t": "x", "y": "q", "q": q, "a": bencode.Dict{"id": id[:], "target": id[:],
			"info_hash": id[:], "port": 5, "token": "x"}}))
	}
	f.Add(bencode.Append(nil, bencode.Dict{"t": "abcd", "y": "r", "ip": "123456", "r": bencode.Dict{"id": id[:], "nodes": "x"}}))
	from := netip.MustParseAddrPort("1.2.3.4:5")
	n := New(Config{Log: slog.New(slog.DiscardHandler), Send: func([]byte, netip.AddrPort) {}})
	f.Fuzz(func(t *testing.T, b []byte) {
		n.mu.Lock()
		n.queries["abcd"] = &query{to: from, answer: make(chan bencode.Value, 1)}
		clear(n.rates)
		n.mu.Unlock()
		n.Handle(b, from)
	})
}
