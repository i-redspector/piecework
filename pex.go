package piecework

import (
	"net/netip"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/netaddr"
	"github.com/i-redspector/piecework/internal/wire"
)

// maxPEX is how many addresses are sent in a message, as BEP 11 says.
const maxPEX = 50

// sendPEX tells a peer about others that have come or gone since the last time.
func (p *peer) sendPEX() {
	now := map[netip.AddrPort]byte{}
	for q := range p.t.peers {
		if q == p || q.closed || !q.listen.IsValid() || q.listen == p.listen {
			continue
		}
		if !netaddr.Global(q.listen.Addr()) && netaddr.Global(p.addr.Addr()) {
			continue // would be of no use there
		}
		flags := byte(0)
		if q.isSeed() {
			flags |= 0x02
		}
		if q.utp {
			flags |= 0x04
		}
		if !q.incoming {
			flags |= 0x10
		}
		now[q.listen] = flags
	}
	var added, added6, flags, flags6, dropped, dropped6 []byte
	n := 0
	for a, f := range now {
		if n == maxPEX || p.pexSent[a] {
			continue
		}
		if p.pexSent == nil {
			p.pexSent = map[netip.AddrPort]bool{}
		}
		p.pexSent[a] = true
		n++
		if a.Addr().Is4() {
			added, flags = netaddr.Append(added, a), append(flags, f)
		} else {
			added6, flags6 = netaddr.Append(added6, a), append(flags6, f)
		}
	}
	m := 0
	for a := range p.pexSent {
		if _, ok := now[a]; ok || m == maxPEX {
			continue
		}
		delete(p.pexSent, a)
		m++
		if a.Addr().Is4() {
			dropped = netaddr.Append(dropped, a)
		} else {
			dropped6 = netaddr.Append(dropped6, a)
		}
	}
	if n+m == 0 {
		return
	}
	d := bencode.Dict{"added": added, "added.f": flags, "dropped": dropped,
		"added6": added6, "added6.f": flags6, "dropped6": dropped6}
	p.send(&wire.Message{ID: wire.Extended, Ext: p.pexID, Data: bencode.Append(nil, d)})
}

// gotPEX handles the addresses that a peer sends.
func (p *peer) gotPEX(b []byte) error {
	t := p.t
	d, err := bencode.Decode(b)
	if err != nil {
		return violation("ut_pex: %w", err)
	}
	// One a minute is allowed. More would only push out other candidates.
	if t.private() || t.c.cfg.NoPEX || time.Now().Before(p.pexNext) {
		return nil
	}
	p.pexNext = time.Now().Add(45 * time.Second)
	list := append(netaddr.Parse(d.Get("added").Bytes(), 6), netaddr.Parse(d.Get("added6").Bytes(), 18)...)
	if len(list) > 2*maxPEX {
		list = list[:2*maxPEX]
	}
	// Without mu, because this is called with it.
	go t.addPeers(fromPEX, p.addr.Addr(), list)
	return nil
}
