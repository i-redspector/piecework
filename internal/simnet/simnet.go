// Package simnet is a network in memory for tests. Hosts have links with a speed
// and a delay, and packets can get lost.
//
// All waiting is done with package time, so in a synctest bubble minutes pass in
// no time, and the results don't depend on the machine.
package simnet

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"sync"
	"syscall"
	"time"
)

// Link is the connection of a host to the network.
type Link struct {
	Up, Down float64       // bytes per second, 0 has no limit
	Delay    time.Duration // to the middle of the network
	Loss     float64       // share of packets that get lost on the way up
	Jitter   time.Duration // packets take up to this much longer and overtake others
	Queue    time.Duration // packets that would wait longer for the link are dropped, 1 s by default
}

// Net is a network.
type Net struct {
	mu    sync.Mutex
	hosts map[netip.Addr]*Host
}

// New returns an empty network.
func New() *Net { return &Net{hosts: map[netip.Addr]*Host{}} }

// Host is a computer in the network.
type Host struct {
	net       *Net
	addr      netip.Addr
	link      Link
	mu        sync.Mutex
	upFree    time.Time // when everything that was sent has left
	downFree  time.Time
	listeners map[int]*listener
	packets   map[int]*packetConn
	nextPort  int
	blockTCP  bool

	lastPacket time.Time // when the last packet arrives

	Sent, Dropped int64 // bytes and packets
}

// Host adds a host.
func (n *Net) Host(addr string, link Link) *Host {
	if link.Queue == 0 {
		link.Queue = time.Second
	}
	h := &Host{net: n, addr: netip.MustParseAddr(addr), link: link,
		listeners: map[int]*listener{}, packets: map[int]*packetConn{}, nextPort: 40000}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.hosts[h.addr] = h
	return h
}

// BlockTCP makes the host refuse streams from others, like a router that only
// lets UDP through.
func (h *Host) BlockTCP() { h.blockTCP = true }

// Addr returns the address of the host.
func (h *Host) Addr() netip.Addr { return h.addr }

func (n *Net) host(a netip.Addr) *Host {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.hosts[a]
}

// take books n bytes on a link and returns when the last one is through.
func take(free *time.Time, start time.Time, n int, rate float64) time.Time {
	if free.Before(start) {
		*free = start
	}
	if rate > 0 {
		*free = free.Add(time.Duration(float64(n) / rate * float64(time.Second)))
	}
	return *free
}

// transfer books n bytes from h to o and returns when they arrive. It returns
// false if the queue is full.
//
// The time on the link of o is booked now and not when the bytes get there. So if
// a slow and a fast host send to the same one, it should have no limit for Down.
// Otherwise the fast one would wait behind the slow one.
func (h *Host) transfer(o *Host, n int, queue time.Duration) (time.Time, bool) {
	now := time.Now()
	h.mu.Lock()
	if queue > 0 && h.upFree.Sub(now) > queue {
		h.Dropped++
		h.mu.Unlock()
		return now, false
	}
	t := take(&h.upFree, now, n, h.link.Up)
	h.Sent += int64(n)
	h.mu.Unlock()
	t = t.Add(h.link.Delay + o.link.Delay)
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.link.Down > 0 {
		t = take(&o.downFree, t, n, o.link.Down)
	}
	return t, true
}

func (h *Host) port() int {
	h.nextPort++
	return h.nextPort
}

// Listen waits for streams. With port 0, it chooses one.
func (h *Host) Listen(port int) (net.Listener, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if port == 0 {
		port = h.port()
	}
	if h.listeners[port] != nil {
		return nil, syscall.EADDRINUSE
	}
	l := &listener{h: h, port: port, conns: make(chan net.Conn, 100), done: make(chan struct{})}
	h.listeners[port] = l
	return l, nil
}

type listener struct {
	h     *Host
	port  int
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *listener) Close() error {
	l.once.Do(func() {
		close(l.done)
		l.h.mu.Lock()
		delete(l.h.listeners, l.port)
		l.h.mu.Unlock()
	})
	return nil
}

func (l *listener) Addr() net.Addr {
	return net.TCPAddrFromAddrPort(netip.AddrPortFrom(l.h.addr, uint16(l.port)))
}

// Dial opens a stream.
func (h *Host) Dial(ctx context.Context, a netip.AddrPort) (net.Conn, error) {
	o := h.net.host(a.Addr())
	wait := 2 * h.link.Delay
	if o != nil {
		wait += 2 * o.link.Delay
	}
	if o == nil || o.blockTCP {
		wait = 2 * time.Minute // nobody answers
	}
	select {
	case <-time.After(wait):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if o == nil {
		return nil, syscall.EHOSTUNREACH
	}
	o.mu.Lock()
	l := o.listeners[int(a.Port())]
	o.mu.Unlock()
	if l == nil {
		return nil, syscall.ECONNREFUSED
	}
	h.mu.Lock()
	local := netip.AddrPortFrom(h.addr, uint16(h.port()))
	h.mu.Unlock()
	there, back := newStream(h, o), newStream(o, h)
	mine := &conn{local: local, remote: a, r: back, w: there}
	theirs := &conn{local: a, remote: local, r: there, w: back}
	select {
	case l.conns <- theirs:
		return mine, nil
	default:
		return nil, syscall.ECONNREFUSED
	}
}

// window is how much of a stream can be on the way.
const window = 256 << 10

// stream is one direction of a connection.
type stream struct {
	from, to *Host
	mu       sync.Mutex
	change   chan struct{} // closed when something changes
	chunks   []chunk
	size     int
	eof      bool // the writer is gone
	broken   bool // the reader is gone
}

type chunk struct {
	b  []byte
	at time.Time
}

func newStream(from, to *Host) *stream {
	return &stream{from: from, to: to, change: make(chan struct{})}
}

func (s *stream) changed() {
	close(s.change)
	s.change = make(chan struct{})
}

// wait is called with mu held and gives it up until something changes, or until
// one of the times.
func (s *stream) wait(until time.Time, d *deadline) error {
	ch := s.change
	s.mu.Unlock()
	defer s.mu.Lock()
	limit, moved := d.get()
	if !limit.IsZero() && !time.Now().Before(limit) {
		return os.ErrDeadlineExceeded
	}
	if until.IsZero() || !limit.IsZero() && limit.Before(until) {
		until = limit
	}
	var timer <-chan time.Time
	if !until.IsZero() {
		t := time.NewTimer(time.Until(until))
		defer t.Stop()
		timer = t.C
	}
	select {
	case <-ch:
	case <-timer:
	case <-moved:
	}
	return nil
}

type deadline struct {
	mu    sync.Mutex
	t     time.Time
	moved chan struct{}
}

func (d *deadline) get() (time.Time, chan struct{}) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.moved == nil {
		d.moved = make(chan struct{})
	}
	return d.t, d.moved
}

func (d *deadline) set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.t = t
	if d.moved != nil {
		close(d.moved)
		d.moved = nil
	}
}

type conn struct {
	local, remote netip.AddrPort
	r, w          *stream
	rd, wd        deadline
	once          sync.Once
}

func (c *conn) Read(b []byte) (int, error) {
	s := c.r
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if s.broken {
			return 0, net.ErrClosed
		}
		var next time.Time
		if len(s.chunks) > 0 {
			ch := &s.chunks[0]
			if !ch.at.After(time.Now()) {
				n := copy(b, ch.b)
				if ch.b = ch.b[n:]; len(ch.b) == 0 {
					s.chunks = s.chunks[1:]
				}
				s.size -= n
				s.changed()
				return n, nil
			}
			next = ch.at
		} else if s.eof {
			return 0, io.EOF
		}
		if err := s.wait(next, &c.rd); err != nil {
			return 0, err
		}
	}
}

func (c *conn) Write(b []byte) (int, error) {
	s := c.w
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for len(b) > 0 {
		if s.eof {
			return total, net.ErrClosed
		}
		if s.broken {
			return total, syscall.ECONNRESET
		}
		if n := min(len(b), 8<<10); s.size+n <= window {
			at, _ := s.from.transfer(s.to, n, 0)
			s.chunks = append(s.chunks, chunk{append([]byte(nil), b[:n]...), at})
			s.size += n
			total += n
			b = b[n:]
			s.changed()
			continue
		}
		if err := s.wait(time.Time{}, &c.wd); err != nil {
			return total, err
		}
	}
	return total, nil
}

func (c *conn) Close() error {
	c.once.Do(func() {
		c.w.mu.Lock()
		c.w.eof = true
		c.w.changed()
		c.w.mu.Unlock()
		c.r.mu.Lock()
		c.r.broken = true
		c.r.changed()
		c.r.mu.Unlock()
	})
	return nil
}

func (c *conn) LocalAddr() net.Addr                { return net.TCPAddrFromAddrPort(c.local) }
func (c *conn) RemoteAddr() net.Addr               { return net.TCPAddrFromAddrPort(c.remote) }
func (c *conn) SetReadDeadline(t time.Time) error  { c.rd.set(t); return nil }
func (c *conn) SetWriteDeadline(t time.Time) error { c.wd.set(t); return nil }
func (c *conn) SetDeadline(t time.Time) error      { c.rd.set(t); c.wd.set(t); return nil }

// ListenPacket opens a port for packets. With port 0, it chooses one.
func (h *Host) ListenPacket(port int) (net.PacketConn, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if port == 0 {
		port = h.port()
	}
	if h.packets[port] != nil {
		return nil, syscall.EADDRINUSE
	}
	c := &packetConn{h: h, port: port, in: make(chan packet, 4096), done: make(chan struct{})}
	h.packets[port] = c
	return c, nil
}

type packet struct {
	b    []byte
	from netip.AddrPort
}

type packetConn struct {
	h    *Host
	port int
	in   chan packet
	done chan struct{}
	once sync.Once
	rd   deadline
}

func (c *packetConn) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		limit, moved := c.rd.get()
		var timer <-chan time.Time
		if !limit.IsZero() {
			if !time.Now().Before(limit) {
				return 0, nil, os.ErrDeadlineExceeded
			}
			t := time.NewTimer(time.Until(limit))
			defer t.Stop()
			timer = t.C
		}
		select {
		case p := <-c.in:
			return copy(b, p.b), net.UDPAddrFromAddrPort(p.from), nil
		case <-c.done:
			return 0, nil, net.ErrClosed
		case <-timer:
		case <-moved:
		}
	}
}

func (c *packetConn) WriteTo(b []byte, to net.Addr) (int, error) {
	select {
	case <-c.done:
		return 0, net.ErrClosed
	default:
	}
	a := to.(*net.UDPAddr).AddrPort()
	a = netip.AddrPortFrom(a.Addr().Unmap(), a.Port())
	o := c.h.net.host(a.Addr())
	if o == nil {
		return len(b), nil
	}
	if len(b) > 1472 {
		return 0, errors.New("packet is too long")
	}
	at, ok := c.h.transfer(o, len(b)+28, c.h.link.Queue)
	if !ok || rand.Float64() < c.h.link.Loss {
		return len(b), nil
	}
	if j := c.h.link.Jitter; j > 0 {
		at = at.Add(rand.N(j))
	} else {
		// Timers for the same time fire in any order, and packets should not
		// overtake each other because of that.
		c.h.mu.Lock()
		if !at.After(c.h.lastPacket) {
			at = c.h.lastPacket.Add(1)
		}
		c.h.lastPacket = at
		c.h.mu.Unlock()
	}
	p := packet{append([]byte(nil), b...), netip.AddrPortFrom(c.h.addr, uint16(c.port))}
	time.AfterFunc(time.Until(at), func() {
		o.mu.Lock()
		pc := o.packets[int(a.Port())]
		o.mu.Unlock()
		if pc != nil {
			select {
			case pc.in <- p:
			default:
			}
		}
	})
	return len(b), nil
}

func (c *packetConn) Close() error {
	c.once.Do(func() {
		close(c.done)
		c.h.mu.Lock()
		delete(c.h.packets, c.port)
		c.h.mu.Unlock()
	})
	return nil
}

func (c *packetConn) LocalAddr() net.Addr {
	return net.UDPAddrFromAddrPort(netip.AddrPortFrom(c.h.addr, uint16(c.port)))
}
func (c *packetConn) SetDeadline(t time.Time) error      { c.rd.set(t); return nil }
func (c *packetConn) SetReadDeadline(t time.Time) error  { c.rd.set(t); return nil }
func (c *packetConn) SetWriteDeadline(t time.Time) error { return nil }
