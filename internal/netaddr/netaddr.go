// Package netaddr has what several packages need to know about addresses.
package netaddr

import (
	"encoding/binary"
	"net/netip"
)

// special are networks that look like others but are not on the internet, from
// the registry in RFC 6890.
var special = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"), // between a provider and its customers
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"), // this and the next three are for examples and tests
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
}

// Global tells whether an address is on the internet and not in a local network.
func Global(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return false
	}
	for _, p := range special {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}

// Usable tells whether a packet can be sent to an address at all.
func Usable(a netip.AddrPort) bool {
	ip := a.Addr().Unmap()
	return a.IsValid() && a.Port() != 0 && !ip.IsUnspecified() && !ip.IsMulticast() &&
		ip != netip.AddrFrom4([4]byte{255, 255, 255, 255})
}

// Believe tells whether to use an address that the host at origin has sent.
// Nobody on the internet has a reason to send us to our local network.
func Believe(a netip.AddrPort, origin netip.Addr) bool {
	return Usable(a) && (Global(a.Addr()) || !Global(origin))
}

// Append adds an address in the compact form: the IP address and two bytes for
// the port.
func Append(b []byte, a netip.AddrPort) []byte {
	b = append(b, a.Addr().Unmap().AsSlice()...)
	return binary.BigEndian.AppendUint16(b, a.Port())
}

// Parse reads compact addresses. Those of IPv4 have size 6, and those of IPv6
// have 18.
func Parse(b []byte, size int) []netip.AddrPort {
	var list []netip.AddrPort
	for ; len(b) >= size; b = b[size:] {
		ip, _ := netip.AddrFromSlice(b[:size-2])
		list = append(list, netip.AddrPortFrom(ip.Unmap(), binary.BigEndian.Uint16(b[size-2:])))
	}
	return list
}
