package piecework

import "net/netip"

type dhtNode struct{}

func (*dhtNode) Ping(netip.AddrPort) {}

func (t *Torrent) discover() {}
