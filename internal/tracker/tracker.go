// Package tracker asks trackers for peers, over HTTP (BEP 3, 7 and 23) and UDP
// (BEP 15).
package tracker

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/netaddr"
)

// Event is the reason for an announce.
type Event string

const (
	None      Event = ""
	Started   Event = "started"
	Stopped   Event = "stopped"
	Completed Event = "completed"
)

// Request is what a tracker is told.
type Request struct {
	InfoHash   [20]byte
	PeerID     [20]byte
	Port       int
	Uploaded   int64
	Downloaded int64
	Left       int64
	Event      Event
	Key        uint32 // stays the same when our address changes
	NumWant    int
}

// Response is what it answers.
type Response struct {
	Interval time.Duration
	Peers    []netip.AddrPort
	Origin   netip.Addr // of the tracker
}

const (
	maxResponse = 1 << 20
	timeout     = 45 * time.Second
	userAgent   = "piecework/0.1"
)

// Client sends requests to trackers.
type Client struct {
	// ListenPacket opens a port for UDP.
	ListenPacket func() (net.PacketConn, error)
}

// Announce sends a request to the tracker with the given URL.
func (c *Client) Announce(ctx context.Context, tracker string, r Request) (*Response, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	u, err := url.Parse(tracker)
	if err != nil {
		return nil, err
	}
	switch u.Scheme {
	case "http", "https":
		return announceHTTP(ctx, u, r)
	case "udp":
		return c.announceUDP(ctx, u.Host, r)
	}
	return nil, fmt.Errorf("unknown kind of tracker %q", u.Scheme)
}

// visit follows one HTTP request through its redirects.
type visit struct {
	path   string // of the URL that is being fetched
	origin netip.Addr
}

type visitKey struct{}

var errLocal = errors.New("tracker leads to a local address")

// check is called with each address before a connection. A torrent file can name
// any URL as its tracker, also one of a router or some service that only listens
// on this machine. So on local addresses, only URLs that look like a tracker are
// fetched, and none that a server on the internet redirects to.
func (v *visit) check(address string) error {
	a, err := netip.ParseAddrPort(address)
	if err != nil {
		return err
	}
	ip := a.Addr().Unmap()
	if !netaddr.Global(ip) && (v.origin.IsValid() && netaddr.Global(v.origin) || !strings.HasPrefix(v.path, "/announce")) {
		return errLocal
	}
	v.origin = ip
	return nil
}

var httpClient = &http.Client{
	Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			d := net.Dialer{Timeout: 15 * time.Second, FallbackDelay: -1}
			v := ctx.Value(visitKey{}).(*visit)
			d.ControlContext = func(_ context.Context, _, address string, _ syscall.RawConn) error { return v.check(address) }
			return d.DialContext(ctx, network, addr)
		},
		TLSHandshakeTimeout: 15 * time.Second,
		DisableKeepAlives:   true, // the next request is in half an hour
	},
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) > 5 {
			return errors.New("too many redirects")
		}
		req.Context().Value(visitKey{}).(*visit).path = req.URL.Path
		return nil
	},
}

func announceHTTP(ctx context.Context, u *url.URL, r Request) (*Response, error) {
	q := url.Values{
		"info_hash": {string(r.InfoHash[:])}, "peer_id": {string(r.PeerID[:])},
		"port": {strconv.Itoa(r.Port)}, "uploaded": {strconv.FormatInt(r.Uploaded, 10)},
		"downloaded": {strconv.FormatInt(r.Downloaded, 10)}, "left": {strconv.FormatInt(r.Left, 10)},
		"compact": {"1"}, "numwant": {strconv.Itoa(r.NumWant)}, "key": {fmt.Sprintf("%08x", r.Key)},
	}
	if r.Event != None {
		q.Set("event", string(r.Event))
	}
	// Some trackers want spaces as %20, and some have a query already.
	query := strings.ReplaceAll(q.Encode(), "+", "%20")
	full := *u
	if full.RawQuery != "" {
		query = full.RawQuery + "&" + query
	}
	full.RawQuery = query
	v := &visit{path: u.Path}
	req, err := http.NewRequestWithContext(context.WithValue(ctx, visitKey{}, v), "GET", full.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", userAgent)
	resp, err := httpClient.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err // without the long URL
		}
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxResponse {
		return nil, errors.New("answer is too long")
	}
	d, err := bencode.Decode(b)
	if err != nil || !d.IsDict() {
		return nil, fmt.Errorf("no answer from a tracker, status %s", resp.Status)
	}
	if why := d.Get("failure reason"); why.Exists() {
		return nil, failure(why.String())
	}
	out := &Response{Origin: v.origin}
	if n, _ := d.Get("interval").Int(); n > 0 {
		out.Interval = seconds(n)
	}
	if peers := d.Get("peers"); peers.IsString() {
		out.Peers = netaddr.Parse(peers.Bytes(), 6)
	} else {
		for p := range peers.List() {
			ip, err := netip.ParseAddr(p.Get("ip").String())
			port, _ := p.Get("port").Int()
			if err == nil && port > 0 && port < 1<<16 {
				out.Peers = append(out.Peers, netip.AddrPortFrom(ip.WithZone(""), uint16(port)))
			}
		}
	}
	out.Peers = append(out.Peers, netaddr.Parse(d.Get("peers6").Bytes(), 18)...)
	return out, nil
}

func seconds(n int64) time.Duration { return time.Duration(min(n, 1<<20)) * time.Second }

func failure(why string) error {
	return fmt.Errorf("tracker says %.200q", why)
}

const (
	udpMagic    = 0x41727101980
	udpConnect  = 0
	udpAnnounce = 1
	udpError    = 3
)

func (c *Client) announceUDP(ctx context.Context, host string, r Request) (*Response, error) {
	addr, err := resolve(ctx, host)
	if err != nil {
		return nil, err
	}
	pc, err := c.ListenPacket()
	if err != nil {
		return nil, err
	}
	defer pc.Close()
	defer context.AfterFunc(ctx, func() { pc.SetReadDeadline(time.Unix(1, 0)) })()

	be := binary.BigEndian
	b := be.AppendUint64(nil, udpMagic)
	b = be.AppendUint32(b, udpConnect)
	resp, err := roundTrip(ctx, pc, addr, b, 16)
	if err != nil {
		return nil, err
	}
	b = append([]byte(nil), resp[8:16]...) // the connection ID
	b = be.AppendUint32(b, udpAnnounce)
	b = append(b, r.InfoHash[:]...)
	b = append(b, r.PeerID[:]...)
	b = be.AppendUint64(b, uint64(r.Downloaded))
	b = be.AppendUint64(b, uint64(r.Left))
	b = be.AppendUint64(b, uint64(r.Uploaded))
	b = be.AppendUint32(b, map[Event]uint32{None: 0, Completed: 1, Started: 2, Stopped: 3}[r.Event])
	b = be.AppendUint32(b, 0) // our address is the one that this comes from
	b = be.AppendUint32(b, r.Key)
	b = be.AppendUint32(b, uint32(int32(r.NumWant)))
	b = be.AppendUint16(b, uint16(r.Port))
	if resp, err = roundTrip(ctx, pc, addr, b, 20); err != nil {
		return nil, err
	}
	size := 6
	if addr.Addr().Is6() {
		size = 18
	}
	return &Response{
		Interval: seconds(int64(be.Uint32(resp[8:]))),
		Peers:    netaddr.Parse(resp[20:], size),
		Origin:   addr.Addr(),
	}, nil
}

func resolve(ctx context.Context, host string) (netip.AddrPort, error) {
	if a, err := netip.ParseAddrPort(host); err == nil {
		return a, nil
	}
	name, port, err := net.SplitHostPort(host)
	if err != nil {
		return netip.AddrPort{}, err
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return netip.AddrPort{}, err
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", name)
	if err != nil {
		return netip.AddrPort{}, err
	}
	best := ips[0].Unmap()
	for _, ip := range ips {
		if ip = ip.Unmap(); ip.Is4() {
			best = ip
			break
		}
	}
	return netip.AddrPortFrom(best, uint16(n)), nil
}

// roundTrip sends a request, whose transaction ID it puts in after the first 12
// bytes, until an answer with at least size bytes comes.
func roundTrip(ctx context.Context, pc net.PacketConn, addr netip.AddrPort, req []byte, size int) ([]byte, error) {
	be := binary.BigEndian
	id := rand.Uint32()
	req = append(be.AppendUint32(append([]byte(nil), req[:12]...), id), req[12:]...)
	buf := make([]byte, 64<<10)
	for wait := 15 * time.Second; ; wait *= 2 {
		if _, err := pc.WriteTo(req, net.UDPAddrFromAddrPort(addr)); err != nil {
			return nil, err
		}
		pc.SetReadDeadline(time.Now().Add(wait))
		for {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			n, from, err := pc.ReadFrom(buf)
			if errors.Is(err, os.ErrDeadlineExceeded) {
				break
			}
			if err != nil {
				return nil, err
			}
			// Packets from anyone else, or for an older request, are ignored.
			a := from.(*net.UDPAddr).AddrPort()
			if netip.AddrPortFrom(a.Addr().Unmap(), a.Port()) != addr || n < 8 || be.Uint32(buf[4:]) != id {
				continue
			}
			switch action := be.Uint32(buf); {
			case action == udpError:
				return nil, failure(string(buf[8:n]))
			case action == be.Uint32(req[8:]) && n >= size:
				return buf[:n], nil
			}
		}
	}
}
