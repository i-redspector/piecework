package piecework

import (
	"crypto/sha1"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/wire"
	"github.com/i-redspector/piecework/metainfo"
)

const (
	// maxInfo is the largest info dictionary that is fetched from peers. It is
	// enough for 800,000 pieces.
	maxInfo = 16 << 20
	// maxFetches is from how many peers the info is fetched at the same time.
	maxFetches  = 3
	fetchDepth  = 8
	fetchTime   = 30 * time.Second
	infoPiece   = 16 << 10
	maxInfoSent = 3 // times that a peer can get the whole info
)

// metaFetch is the info dictionary on its way from one peer (BEP 9).
//
// The pieces have no hashes of their own. If they came from several peers, one
// liar could spoil the result and nobody would know who it was. So each peer has
// to send all of it, and the first complete one wins.
type metaFetch struct {
	buf      []byte
	next     int // piece to be requested
	got      wire.Bits
	left     int // pieces
	progress time.Time
}

// fetchInfo asks more peers for the info dictionary if needed.
func (t *Torrent) fetchInfo() {
	now := time.Now()
	n := 0
	for p := range t.peers {
		if p.meta != nil && now.Sub(p.meta.progress) > fetchTime {
			p.meta, p.noMeta = nil, now
		}
		if p.meta != nil {
			n++
		}
	}
	for p := range t.peers {
		if n >= maxFetches {
			return
		}
		if p.closed || p.meta != nil || p.metaID == 0 || p.metaSize == 0 || !p.noMeta.IsZero() && now.Sub(p.noMeta) < time.Minute {
			continue
		}
		pieces := (p.metaSize-1)/infoPiece + 1
		p.meta = &metaFetch{got: wire.NewBits(pieces), left: pieces, progress: now}
		for range min(pieces, fetchDepth) {
			p.requestInfo()
		}
		n++
	}
}

func (p *peer) requestInfo() {
	p.sendMetadata(bencode.Dict{"msg_type": 0, "piece": p.meta.next}, nil)
	p.meta.next++
}

func (p *peer) sendMetadata(d bencode.Dict, data []byte) {
	p.send(&wire.Message{ID: wire.Extended, Ext: p.metaID, Data: append(bencode.Append(nil, d), data...)})
}

// metadata handles a message of ut_metadata.
func (p *peer) metadata(b []byte) error {
	t := p.t
	d, data, err := bencode.DecodePrefix(b)
	if err != nil {
		return violation("ut_metadata: %w", err)
	}
	kind, ok1 := d.Get("msg_type").Int()
	piece, ok2 := d.Get("piece").Int()
	if !ok1 || !ok2 || piece < 0 {
		return violation("ut_metadata without type or piece")
	}
	switch kind {
	case 0:
		if p.metaID == 0 {
			return nil
		}
		reject := bencode.Dict{"msg_type": 2, "piece": piece}
		if t.info == nil {
			p.sendMetadata(reject, nil)
			return nil
		}
		info := t.info.Bytes()
		if piece > int64(len(info)-1)/infoPiece || p.metaSent > maxInfoSent*len(info) {
			p.sendMetadata(reject, nil)
			return nil
		}
		part := info[piece*infoPiece : min((piece+1)*infoPiece, int64(len(info)))]
		p.metaSent += len(part)
		p.sendMetadata(bencode.Dict{"msg_type": 1, "piece": piece, "total_size": len(info)}, part)
	case 1:
		m := p.meta
		if m == nil || piece >= int64(m.next) || m.got.Has(int(piece)) {
			return nil // is no longer needed
		}
		off := int(piece) * infoPiece
		if len(data) != min(infoPiece, p.metaSize-off) {
			return violation("%d bytes in piece %d of the info", len(data), piece)
		}
		// The memory grows with what has really come.
		if end := off + len(data); end > len(m.buf) {
			m.buf = append(m.buf, make([]byte, end-len(m.buf))...)
		}
		copy(m.buf[off:], data)
		m.got.Set(int(piece))
		m.progress = time.Now()
		if m.left--; m.left > 0 {
			if m.next < len(m.got)*8 && m.next*infoPiece < p.metaSize {
				p.requestInfo()
			}
			return nil
		}
		p.meta = nil
		if sha1.Sum(m.buf) != t.hash {
			t.ban(p, "sent a wrong info dictionary")
			return nil
		}
		info, err := metainfo.ParseInfo(m.buf)
		if err != nil {
			// The hash is right, so all others have the same.
			t.fail(err)
			return nil
		}
		for q := range t.peers {
			q.meta = nil
		}
		t.log.Info("got the info dictionary", "bytes", len(m.buf))
		t.setInfo(info)
	case 2:
		if p.meta != nil {
			p.meta, p.noMeta = nil, time.Now()
			t.fetchInfo()
		}
	}
	return nil
}
