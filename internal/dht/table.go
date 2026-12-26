package dht

import (
	"net/netip"
	"slices"
	"time"

	"github.com/i-redspector/piecework/internal/netaddr"
)

// k is the size of a bucket, and how many nodes near a hash keep its peers.
const k = 8

const goodTime = 15 * time.Minute

// table has the nodes that a node knows. Bucket i is for those whose ID has the
// same first i bits as ours. Half of all nodes belong in the first one and only
// very near ones in the last, so we know our neighbours best.
//
// BEP 5 describes one bucket that is split again and again. That gives the same
// buckets.
type table [160][]*entry

type entry struct {
	contact
	answered time.Time // when it last answered one of our queries
	seen     time.Time // when it last sent anything
	fails    int       // queries without an answer since then
}

func (e *entry) good(now time.Time) bool { return e.fails == 0 && now.Sub(e.seen) < goodTime }

func (t *table) bucket(self, id ID) *[]*entry {
	return &t[min(near(self, id), len(t)-1)]
}

func (t *table) len() int {
	n := 0
	for _, b := range t {
		n += len(b)
	}
	return n
}

func (t *table) find(a netip.AddrPort) *entry {
	for _, b := range t {
		for _, e := range b {
			if e.addr == a {
				return e
			}
		}
	}
	return nil
}

// add puts in a node that has answered.
func (t *table) add(self ID, c contact, now time.Time) {
	if c.id == self {
		return
	}
	if e := t.find(c.addr); e != nil {
		if e.id == c.id {
			e.answered, e.seen, e.fails = now, now, 0
			return
		}
		t.remove(self, e)
	}
	t.insert(self, &entry{contact: c, answered: now, seen: now})
}

func (t *table) remove(self ID, e *entry) {
	b := t.bucket(self, e.id)
	*b = slices.DeleteFunc(*b, func(o *entry) bool { return o == e })
}

func (t *table) insert(self ID, e *entry) {
	b := t.bucket(self, e.id)
	switch i := place(*b, e.contact); {
	case i == len(*b):
		*b = append(*b, e)
	case i >= 0:
		(*b)[i] = e
	}
}

// place returns where a node can go in a bucket, or -1.
func place(b []*entry, c contact) int {
	for i, o := range b {
		// One address gets one place in a bucket. Otherwise a single computer
		// could fill it.
		if o.id == c.id || o.addr.Addr() == c.addr.Addr() && netaddr.Global(c.addr.Addr()) {
			if o.fails > 0 {
				return i
			}
			return -1
		}
	}
	if len(b) < k {
		return len(b)
	}
	for i, o := range b {
		if o.fails > 0 || secure(c.id, c.addr.Addr()) && !secure(o.id, o.addr.Addr()) {
			return i
		}
	}
	return -1
}

// seen notes a query from a node. It returns whether the node is known, and
// whether there is room for it.
func (t *table) seen(self ID, c contact, now time.Time) (known, room bool) {
	if c.id == self {
		return false, false
	}
	b := *t.bucket(self, c.id)
	for _, e := range b {
		if e.contact == c {
			e.seen = now
			return true, false
		}
	}
	return false, place(b, c) >= 0
}

// failed notes that a node has not answered.
func (t *table) failed(a netip.AddrPort) {
	for i, b := range t {
		for j, e := range b {
			if e.addr != a {
				continue
			}
			if e.fails++; e.fails >= 3 {
				t[i] = slices.Delete(b, j, j+1)
			}
			return
		}
	}
}

// closest returns up to n nodes that are close to target.
func (t *table) closest(target ID, n int) []contact {
	var list []contact
	for _, b := range t {
		for _, e := range b {
			if e.fails == 0 {
				list = append(list, e.contact)
			}
		}
	}
	slices.SortFunc(list, func(a, b contact) int {
		if closer(target, a.id, b.id) {
			return -1
		}
		return 1
	})
	return list[:min(n, len(list))]
}

// questionable returns some nodes that should be asked whether they are still
// there.
func (t *table) questionable(now time.Time) []contact {
	var list []contact
	for _, b := range t {
		for _, e := range b {
			if !e.good(now) && len(list) < 20 {
				list = append(list, e.contact)
			}
		}
	}
	return list
}

// stale returns an ID that belongs in a bucket without recent answers.
func (t *table) stale(self ID, now time.Time) (ID, bool) {
	last := 0
	for i, b := range t {
		if len(b) > 0 {
			last = i
		}
	}
	for i := range last + 1 {
		fresh := false
		for _, e := range t[i] {
			fresh = fresh || now.Sub(e.answered) < goodTime
		}
		if fresh {
			continue
		}
		// The first i bits are ours, the next is not, and the rest is random.
		id := randomID()
		for j := range i + 1 {
			bit := byte(0x80) >> (j % 8)
			id[j/8] = id[j/8]&^bit | self[j/8]&bit
			if j == i {
				id[j/8] ^= bit
			}
		}
		return id, true
	}
	return ID{}, false
}
