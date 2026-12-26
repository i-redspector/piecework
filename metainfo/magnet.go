package metainfo

import (
	"encoding/base32"
	"errors"
	"net/url"
	"strings"
)

// Magnet is the content of a magnet link. It has only the info hash, and the
// info dictionary must be fetched from other peers.
type Magnet struct {
	Hash     Hash
	Name     string // to be shown until the real name is known
	Trackers []string
	Peers    []string // as host:port
}

// ParseMagnet reads a magnet link.
func ParseMagnet(s string) (*Magnet, error) {
	u, err := url.Parse(s)
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(u.Scheme, "magnet") {
		return nil, errors.New("not a magnet link")
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, err
	}
	m := &Magnet{Name: q.Get("dn"), Trackers: q["tr"], Peers: q["x.pe"]}
	v2 := false
	for _, xt := range q["xt"] {
		if strings.HasPrefix(xt, "urn:btmh:") {
			v2 = true
		}
		id, ok := strings.CutPrefix(xt, "urn:btih:")
		if !ok {
			continue
		}
		if len(id) == 32 {
			b, err := base32.StdEncoding.DecodeString(strings.ToUpper(id))
			if err != nil {
				return nil, errors.New("bad info hash in magnet link")
			}
			m.Hash = Hash(b)
			return m, nil
		}
		m.Hash, err = ParseHash(id)
		return m, err
	}
	if v2 {
		return nil, errors.New("magnet link only for version 2 of BitTorrent, which is not supported")
	}
	return nil, errors.New("magnet link without an info hash")
}

func (m *Magnet) String() string {
	var b strings.Builder
	b.WriteString("magnet:?xt=urn:btih:" + m.Hash.String())
	if m.Name != "" {
		b.WriteString("&dn=" + url.QueryEscape(m.Name))
	}
	for _, t := range m.Trackers {
		b.WriteString("&tr=" + url.QueryEscape(t))
	}
	for _, p := range m.Peers {
		b.WriteString("&x.pe=" + url.QueryEscape(p))
	}
	return b.String()
}

// Magnet returns a magnet link for the torrent.
func (t *Torrent) Magnet() *Magnet {
	m := &Magnet{Hash: t.Info.hash, Name: t.Info.Name}
	for _, tier := range t.Trackers {
		m.Trackers = append(m.Trackers, tier...)
	}
	return m
}
