// Package dht is a node of the distributed hash table that finds peers without a
// tracker (BEP 5).
//
// Millions of clients form the table. Each has an ID, and keeps the addresses of
// the peers for info hashes that are near its ID, where near means that the XOR
// of both is a small number. To find the nodes near a hash, a node asks the
// nearest ones it knows, which know nearer ones, and so on.
package dht

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"log/slog"
	"math/bits"
	mathrand "math/rand/v2"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/netaddr"
)

// ID is a position in the table. Info hashes are as well.
type ID [20]byte

// near returns how many bits at the start of a and b are the same.
func near(a, b ID) int {
	for i := range a {
		if x := a[i] ^ b[i]; x != 0 {
			return i*8 + bits.LeadingZeros8(x)
		}
	}
	return len(a) * 8
}

// closer tells whether a is closer to target than b.
func closer(target, a, b ID) bool {
	for i := range target {
		if x, y := a[i]^target[i], b[i]^target[i]; x != y {
			return x < y
		}
	}
	return false
}

func randomID() (id ID) {
	rand.Read(id[:])
	return id
}

const (
	queryTimeout = 3 * time.Second
	peerLifetime = 30 * time.Minute
	maxHashes    = 2000 // for which peers are kept
	maxPeers     = 200  // for each of them
	maxValues    = 50   // that fit in an answer without making it a large packet
	maxQueries   = 1000 // that wait for an answer
	maxPinged    = 1000 // new nodes that are asked in a minute
	secretTime   = 5 * time.Minute

	// Each address can ask this often. More would only be useful to make us send
	// packets to someone else.
	rateTime  = 10 * time.Second
	rateLimit = 100
)

// Config has what a node needs.
type Config struct {
	// Send sends a packet.
	Send func(b []byte, to netip.AddrPort)
	// Bootstrap has nodes that are asked if no others are known, as host:port.
	Bootstrap []string
	// Saved is what Save has returned in an earlier run.
	Saved []byte
	Log   *slog.Logger
}

// Node is a node of the table.
type Node struct {
	cfg Config

	mu       sync.Mutex
	id       ID
	table    table
	queries  map[string]*query
	peers    map[ID]map[netip.AddrPort]time.Time // and when they were announced
	secret   [2][20]byte                         // the current and the previous one
	changed  time.Time                           // when the secret did
	rates    map[netip.Addr]int
	rateFrom time.Time
	pinged   map[netip.AddrPort]bool   // in the last minute, because of their queries
	votes    map[netip.Addr]netip.Addr // who says that we have which address
	saved    []contact
}

type query struct {
	to     netip.AddrPort
	answer chan bencode.Value
}

type contact struct {
	id   ID
	addr netip.AddrPort
}

// New returns a node. Handle has to be called for all packets that come, and Run
// must be running.
func New(cfg Config) *Node {
	n := &Node{
		cfg: cfg, id: randomID(), queries: map[string]*query{}, peers: map[ID]map[netip.AddrPort]time.Time{},
		rates: map[netip.Addr]int{}, votes: map[netip.Addr]netip.Addr{}, pinged: map[netip.AddrPort]bool{},
	}
	rand.Read(n.secret[0][:])
	rand.Read(n.secret[1][:])
	n.changed = time.Now()
	if v, err := bencode.Decode(cfg.Saved); err == nil {
		if id := v.Get("id").Bytes(); len(id) == len(n.id) {
			n.id = ID(id)
		}
		n.saved = contacts(v.Get("nodes").Bytes())
	}
	return n
}

// Save returns the ID and the known nodes for the next run.
func (n *Node) Save() []byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	var b []byte
	for _, bucket := range n.table {
		for _, e := range bucket {
			if e.fails == 0 {
				b = appendContact(b, e.contact)
			}
		}
	}
	return bencode.Append(nil, bencode.Dict{"id": n.id[:], "nodes": b})
}

// Len returns how many nodes are in the routing table.
func (n *Node) Len() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.table.len()
}

const contactLen = 26

func contacts(b []byte) []contact {
	var list []contact
	for ; len(b) >= contactLen; b = b[contactLen:] {
		list = append(list, contact{ID(b[:20]), netaddr.Parse(b[20:contactLen], 6)[0]})
	}
	return list
}

func appendContact(b []byte, c contact) []byte {
	if !c.addr.Addr().Is4() {
		return b
	}
	return netaddr.Append(append(b, c.id[:]...), c.addr)
}

// Run keeps the routing table up to date until ctx ends.
func (n *Node) Run(ctx context.Context) {
	n.join(ctx)
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for minutes := 1; ; minutes++ {
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
		n.mu.Lock()
		n.expire()
		old := n.table.questionable(time.Now())
		size := n.table.len()
		target, stale := n.table.stale(n.id, time.Now())
		n.mu.Unlock()
		for _, c := range old {
			go n.query(ctx, c.addr, "ping", nil)
		}
		if size < 8 {
			n.join(ctx)
		} else if stale {
			n.lookup(ctx, target, "find_node", nil)
		}
	}
}

// join finds nodes near ours.
func (n *Node) join(ctx context.Context) {
	n.mu.Lock()
	saved := n.saved
	n.mu.Unlock()
	var wg sync.WaitGroup
	for i, c := range saved {
		if i == 50 {
			break
		}
		wg.Go(func() { n.query(ctx, c.addr, "ping", nil) })
	}
	wg.Wait()
	if n.Len() < 8 {
		for _, host := range n.cfg.Bootstrap {
			wg.Go(func() {
				for _, a := range resolve(ctx, host) {
					n.query(ctx, a, "find_node", bencode.Dict{"target": n.self()})
				}
			})
		}
		wg.Wait()
	}
	if n.Len() > 0 {
		id := n.self()
		n.lookup(ctx, ID(id), "find_node", nil)
		n.cfg.Log.Info("joined the DHT", "nodes", n.Len())
	}
}

func (n *Node) self() []byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	return bytes.Clone(n.id[:])
}

func resolve(ctx context.Context, host string) []netip.AddrPort {
	if a, err := netip.ParseAddrPort(host); err == nil {
		return []netip.AddrPort{a}
	}
	name, port, err := net.SplitHostPort(host)
	if err != nil {
		return nil
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return nil
	}
	ips, _ := net.DefaultResolver.LookupNetIP(ctx, "ip4", name)
	var list []netip.AddrPort
	for _, ip := range ips {
		list = append(list, netip.AddrPortFrom(ip.Unmap(), uint16(p)))
	}
	return list
}

// expire is called each minute and forgets what is old.
func (n *Node) expire() {
	now := time.Now()
	clear(n.pinged)
	for h, peers := range n.peers {
		for a, t := range peers {
			if now.Sub(t) > peerLifetime {
				delete(peers, a)
			}
		}
		if len(peers) == 0 {
			delete(n.peers, h)
		}
	}
}

// AddNode asks a node whether it is there, and keeps it if it answers.
func (n *Node) AddNode(ctx context.Context, a netip.AddrPort) {
	if a.Addr().Unmap().Is4() && netaddr.Usable(a) {
		go n.query(ctx, a, "ping", nil)
	}
}

var (
	errTimeout = errors.New("no answer")
	errBusy    = errors.New("too many queries")
)

// query sends a query and waits for the answer.
func (n *Node) query(ctx context.Context, to netip.AddrPort, method string, args bencode.Dict) (bencode.Value, error) {
	a := bencode.Dict{}
	for k, v := range args {
		a[k] = v
	}
	// Answers are only believed with this number, which nobody else can know.
	var tx [4]byte
	rand.Read(tx[:])
	q := &query{to: to, answer: make(chan bencode.Value, 1)}
	n.mu.Lock()
	if len(n.queries) >= maxQueries {
		n.mu.Unlock()
		return bencode.Value{}, errBusy
	}
	n.queries[string(tx[:])] = q
	a["id"] = bytes.Clone(n.id[:])
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		delete(n.queries, string(tx[:]))
		n.mu.Unlock()
	}()
	n.cfg.Send(bencode.Append(nil, bencode.Dict{"t": tx[:], "y": "q", "q": method, "a": a, "v": version}), to)
	timer := time.NewTimer(queryTimeout)
	defer timer.Stop()
	select {
	case r := <-q.answer:
		return r, nil
	case <-timer.C:
		n.mu.Lock()
		n.table.failed(to)
		n.mu.Unlock()
		return bencode.Value{}, errTimeout
	case <-ctx.Done():
		return bencode.Value{}, ctx.Err()
	}
}

const version = "PW\x00\x01"

// Handle handles a packet.
func (n *Node) Handle(b []byte, from netip.AddrPort) {
	v, err := bencode.Decode(b)
	if err != nil || !v.IsDict() || !netaddr.Usable(from) {
		return
	}
	switch v.Get("y").String() {
	case "q":
		if r := n.answer(v, from); r != nil {
			r["t"], r["v"], r["ip"] = v.Get("t"), version, netaddr.Append(nil, from)
			n.cfg.Send(bencode.Append(nil, r), from)
		}
	case "r", "e":
		n.mu.Lock()
		q := n.queries[v.Get("t").String()]
		if q == nil || q.to != from {
			n.mu.Unlock()
			return
		}
		delete(n.queries, v.Get("t").String())
		if id := v.Get("r").Get("id").Bytes(); len(id) == 20 && from.Addr().Is4() {
			n.table.add(n.id, contact{ID(id), from}, time.Now())
			n.vote(from.Addr(), v.Get("ip").Bytes())
		}
		n.mu.Unlock()
		q.answer <- bencodeClone(v).Get("r")
	}
}

// bencodeClone copies a value out of the buffer that it was read into.
func bencodeClone(v bencode.Value) bencode.Value {
	c, _ := bencode.Decode(bytes.Clone(v.Raw()))
	return c
}

func krpcError(code int, text string) bencode.Dict {
	return bencode.Dict{"y": "e", "e": bencode.List{code, text}}
}

// answer returns the answer to a query, or nil if there is none.
func (n *Node) answer(v bencode.Value, from netip.AddrPort) bencode.Dict {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.allow(from.Addr()) || len(v.Get("t").Bytes()) > 32 || !v.Get("t").IsString() {
		return nil
	}
	args := v.Get("a")
	id := args.Get("id").Bytes()
	if len(id) != 20 {
		return krpcError(203, "bad id")
	}
	// A node that says it is read-only (BEP 43) is not worth keeping.
	if ro, _ := v.Get("ro").Int(); ro != 1 && from.Addr().Is4() {
		known, room := n.table.seen(n.id, contact{ID(id), from}, time.Now())
		if !known && room && !n.pinged[from] && len(n.pinged) < maxPinged {
			// It gets a place only when it has answered us, since the sender of
			// a packet can be a lie. One try a minute is enough. Without that
			// limit, two nodes that both don't keep the other for some reason
			// would send each other pings without end.
			n.pinged[from] = true
			go n.query(context.Background(), from, "ping", nil)
		}
	}
	r := bencode.Dict{"id": bytes.Clone(n.id[:])}
	switch v.Get("q").String() {
	case "ping":
	case "find_node", "get_peers":
		key := "target"
		if v.Get("q").String() == "get_peers" {
			key = "info_hash"
		}
		target := args.Get(key).Bytes()
		if len(target) != 20 {
			return krpcError(203, "bad "+key)
		}
		var nodes []byte
		for _, c := range n.table.closest(ID(target), k) {
			nodes = appendContact(nodes, c)
		}
		r["nodes"] = nodes
		if key == "info_hash" {
			r["token"] = n.token(from.Addr(), 0)
			var values bencode.List
			for a := range n.peers[ID(target)] { // in random order
				if len(values) == maxValues {
					break
				}
				values = append(values, netaddr.Append(nil, a))
			}
			if len(values) > 0 {
				r["values"] = values
			}
		}
	case "announce_peer":
		hash := args.Get("info_hash").Bytes()
		port, _ := args.Get("port").Int()
		if implied, _ := args.Get("implied_port").Int(); implied != 0 {
			port = int64(from.Port())
		}
		if len(hash) != 20 || port <= 0 || port >= 1<<16 {
			return krpcError(203, "bad info_hash or port")
		}
		token := args.Get("token").Bytes()
		if !hmac.Equal(token, n.token(from.Addr(), 0)) && !hmac.Equal(token, n.token(from.Addr(), 1)) {
			return krpcError(203, "bad token")
		}
		n.store(ID(hash), netip.AddrPortFrom(from.Addr(), uint16(port)))
	default:
		return krpcError(204, "unknown method")
	}
	return bencode.Dict{"y": "r", "r": r}
}

// allow counts the queries from an address.
func (n *Node) allow(ip netip.Addr) bool {
	if now := time.Now(); now.Sub(n.rateFrom) > rateTime {
		clear(n.rates)
		n.rateFrom = now
	}
	if len(n.rates) > 100000 {
		return false
	}
	n.rates[ip]++
	return n.rates[ip] <= rateLimit
}

// token returns what a node must send with announce_peer. It proves that the node
// gets packets at its address, so nobody can announce someone else.
func (n *Node) token(ip netip.Addr, age int) []byte {
	if now := time.Now(); now.Sub(n.changed) > secretTime {
		n.secret[1] = n.secret[0]
		rand.Read(n.secret[0][:])
		n.changed = now
	}
	m := hmac.New(sha1.New, n.secret[age][:])
	m.Write(ip.AsSlice())
	return m.Sum(nil)[:8]
}

func (n *Node) store(h ID, a netip.AddrPort) {
	peers := n.peers[h]
	if peers == nil {
		if len(n.peers) >= maxHashes {
			return
		}
		peers = map[netip.AddrPort]time.Time{}
		n.peers[h] = peers
	}
	if _, ok := peers[a]; !ok && len(peers) >= maxPeers {
		for old := range peers {
			delete(peers, old)
			break
		}
	}
	peers[a] = time.Now()
}

// Votes that are needed to believe that we have an address.
const minVotes = 5

// vote notes which address a node sees us at. With BEP 42, the start of an ID
// depends on the address, so that one computer cannot have any ID it wants, and
// some nodes trust only those. Once enough nodes agree on our address, the ID is
// changed to one that fits.
func (n *Node) vote(from netip.Addr, b []byte) {
	if len(b) != 6 {
		return
	}
	if len(n.votes) >= 100 {
		clear(n.votes) // the address can change
	}
	ip := netaddr.Parse(b, 6)[0].Addr()
	n.votes[from] = ip
	count := 0
	for _, v := range n.votes {
		if v == ip {
			count++
		}
	}
	if count < minVotes || count*2 <= len(n.votes) || !netaddr.Global(ip) || secure(n.id, ip) {
		return
	}
	n.id = secureID(ip, byte(mathrand.Uint32()))
	n.cfg.Log.Info("changed the DHT ID to fit the address", "ip", ip)
	old := n.table
	n.table = table{}
	for _, bucket := range old {
		for _, e := range bucket {
			n.table.insert(n.id, e)
		}
	}
	clear(n.votes)
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// secureSum returns the bits that the ID of a node at ip must start with. Only
// the first 21 count.
func secureSum(ip netip.Addr, r byte) uint32 {
	v := binary.BigEndian.Uint32(ip.AsSlice()) & 0x030f3fff
	v |= uint32(r&7) << 29
	return crc32.Checksum(binary.BigEndian.AppendUint32(nil, v), castagnoli)
}

func secureID(ip netip.Addr, r byte) ID {
	id := randomID()
	sum := secureSum(ip, r)
	id[0], id[1] = byte(sum>>24), byte(sum>>16)
	id[2] = byte(sum>>8)&0xf8 | id[2]&7
	id[19] = r
	return id
}

// secure tells whether an ID fits an address. In local networks, all do.
func secure(id ID, ip netip.Addr) bool {
	if !ip.Is4() || !netaddr.Global(ip) {
		return true
	}
	sum := secureSum(ip, id[19])
	return id[0] == byte(sum>>24) && id[1] == byte(sum>>16) && id[2]&0xf8 == byte(sum>>8)&0xf8
}
