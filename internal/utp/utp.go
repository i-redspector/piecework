// Package utp is the transport protocol of BEP 29: streams like those of TCP, but
// over UDP and with a congestion control that gets out of the way of others.
//
// TCP sends faster until packets get lost, which means that the queue in front of
// the slowest link is full, and everyone behind it waits. uTP measures how long
// its packets wait in that queue, and slows down when it is more than 100 ms.
//
// All connections share one UDP port. The owner of the port gives each packet to
// Socket.Handle.
package utp

import (
	"context"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net"
	"net/netip"
	"sync"
	"time"
)

// The types of packets.
const (
	stData  = 0
	stFin   = 1
	stState = 2
	stReset = 3
	stSyn   = 4
)

const (
	version   = 1
	headerLen = 20
	extSACK   = 1

	// maxPacket is the size of the largest packet, so that it fits through
	// tunnels, which have a little less than the 1500 bytes of Ethernet.
	maxPacket  = 1402
	maxPayload = maxPacket - headerLen

	maxConns = 1000
	backlog  = 50
)

type header struct {
	typ     byte
	id      uint16
	time    uint32 // in microseconds, when the packet was sent
	diff    uint32 // how long the last packet of the receiver was on its way
	window  uint32
	seq     uint16
	ack     uint16
	sack    []byte
	payload []byte
}

func (h *header) append(b []byte) []byte {
	be := binary.BigEndian
	ext := byte(0)
	if len(h.sack) > 0 {
		ext = extSACK
	}
	b = append(b, h.typ<<4|version, ext)
	b = be.AppendUint16(b, h.id)
	b = be.AppendUint32(b, h.time)
	b = be.AppendUint32(b, h.diff)
	b = be.AppendUint32(b, h.window)
	b = be.AppendUint16(b, h.seq)
	b = be.AppendUint16(b, h.ack)
	if ext != 0 {
		b = append(b, 0, byte(len(h.sack)))
		b = append(b, h.sack...)
	}
	return append(b, h.payload...)
}

func parse(b []byte) (h header, ok bool) {
	if len(b) < headerLen || b[0]&15 != version || b[0]>>4 > stSyn {
		return h, false
	}
	be := binary.BigEndian
	h = header{
		typ: b[0] >> 4, id: be.Uint16(b[2:]), time: be.Uint32(b[4:]), diff: be.Uint32(b[8:]),
		window: be.Uint32(b[12:]), seq: be.Uint16(b[16:]), ack: be.Uint16(b[18:]),
	}
	ext := b[1]
	b = b[headerLen:]
	for ext != 0 {
		if len(b) < 2 || len(b) < 2+int(b[1]) {
			return h, false
		}
		data := b[2 : 2+int(b[1])]
		if ext == extSACK {
			h.sack = data
		}
		ext, b = b[0], b[2+len(data):]
	}
	h.payload = b
	return h, true
}

// micros returns the time for packets.
func micros() uint32 { return uint32(time.Now().UnixMicro()) }

type key struct {
	addr netip.AddrPort
	id   uint16 // in packets that come
}

// Socket has the connections of one UDP port. It is a net.Listener.
type Socket struct {
	send   func(b []byte, to netip.AddrPort)
	local  net.Addr
	accept chan *Conn
	done   chan struct{}

	mu     sync.Mutex
	conns  map[key]*Conn
	closed bool
}

// New returns a Socket that sends its packets with send.
func New(local net.Addr, send func(b []byte, to netip.AddrPort)) *Socket {
	return &Socket{send: send, local: local, accept: make(chan *Conn, backlog), done: make(chan struct{}), conns: map[key]*Conn{}}
}

// Addr returns the local address.
func (s *Socket) Addr() net.Addr { return s.local }

// Accept waits for a connection.
func (s *Socket) Accept() (net.Conn, error) {
	select {
	case c := <-s.accept:
		return c, nil
	case <-s.done:
		return nil, net.ErrClosed
	}
}

// Close ends all connections at once.
func (s *Socket) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.done)
	conns := make([]*Conn, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		c.mu.Lock()
		c.reset()
		c.fail(net.ErrClosed)
		c.mu.Unlock()
	}
	return nil
}

var errBusy = errors.New("utp: too many connections")

// Dial connects to a peer.
func (s *Socket) Dial(ctx context.Context, to netip.AddrPort) (net.Conn, error) {
	s.mu.Lock()
	if s.closed || len(s.conns) >= maxConns {
		s.mu.Unlock()
		return nil, errBusy
	}
	id := uint16(rand.Uint32())
	for s.conns[key{to, id}] != nil {
		id++
	}
	c := newConn(s, to, id, id+1)
	s.conns[key{to, id}] = c
	s.mu.Unlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq, c.accepted = 1, true
	c.queue(stSyn, nil)
	c.schedule()
	stop := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if !c.connected {
			c.fail(ctx.Err())
		}
	})
	defer stop()
	for !c.connected && c.err == nil {
		c.change.Wait()
	}
	if c.err != nil {
		return nil, c.err
	}
	return c, nil
}

func (s *Socket) remove(c *Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.conns, key{c.addr, c.recvID})
}

// Handle handles a packet. It keeps nothing of b.
func (s *Socket) Handle(b []byte, from netip.AddrPort) {
	h, ok := parse(b)
	if !ok {
		return
	}
	s.mu.Lock()
	switch h.typ {
	case stSyn:
		k := key{from, h.id + 1}
		c := s.conns[k]
		if c == nil {
			if s.closed || len(s.conns) >= maxConns {
				s.mu.Unlock()
				return // it will try again
			}
			c = newConn(s, from, h.id+1, h.id)
			c.seq = uint16(rand.Uint32())
			c.recover = c.seq - 1
			c.ack, c.syn = h.seq, h.seq
			c.connected, c.incoming = true, true
			s.conns[k] = c
		}
		s.mu.Unlock()
		c.mu.Lock()
		if c.incoming && h.seq == c.syn && c.err == nil {
			c.window, c.diff = int(min(h.window, 1<<30)), micros()-h.time
			c.sendAck()
			c.schedule()
		}
		c.mu.Unlock()
		return
	case stReset:
		// It can have the ID of either direction.
		var c *Conn
		for _, id := range []uint16{h.id, h.id + 1, h.id - 1} {
			if o := s.conns[key{from, id}]; o != nil && (o.recvID == h.id || o.sendID == h.id) {
				c = o
			}
		}
		s.mu.Unlock()
		if c != nil {
			c.mu.Lock()
			c.fail(errReset)
			c.mu.Unlock()
		}
		return
	}
	c := s.conns[key{from, h.id}]
	closed := s.closed
	s.mu.Unlock()
	if c == nil {
		if !closed {
			r := header{typ: stReset, id: h.id, time: micros(), ack: h.seq, seq: uint16(rand.Uint32())}
			s.send(r.append(nil), from)
		}
		return
	}
	c.handle(&h)
}
