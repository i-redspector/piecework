// Package netaddr has what several packages need to know about addresses.
package netaddr

import (
	"encoding/binary"
	"net/netip"
)

var shared = netip.MustParsePrefix("100.64.0.0/10") // between a provider and its customers

// Global tells whether an address is on the internet and not in a local network.
func Global(ip netip.Addr) bool {
	ip = ip.Unmap()
	return ip.IsGlobalUnicast() && !ip.IsPrivate() && !shared.Contains(ip)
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
