package utp

import (
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"
)

const (
	recvBuffer = 2 << 20
	sendBuffer = 1 << 20

	minTimeout  = 500 * time.Millisecond
	maxTimeout  = 30 * time.Second
	maxTimeouts = 5 // in a row, then the other side is gone
	ackDelay    = 20 * time.Millisecond
	idleTime    = 29 * time.Second // routers forget UDP after 30 s without packets
	acceptTime  = 10 * time.Second // for the first data after opening a connection
)

var errReset = errors.New("utp: connection reset by peer")

// Conn is a connection. It is a net.Conn.
type Conn struct {
	s              *Socket
	addr           netip.AddrPort
	recvID, sendID uint16
	incoming       bool
	syn            uint16 // number of the packet that has opened an incoming connection
	since          time.Time

	mu        sync.Mutex
	change    *sync.Cond
	connected bool
	accepted  bool // is in Socket.accept, or was never meant to be
	closed    bool // Close was called
	err       error

	// Sending. Packets are numbered, and each always has the same bytes.
	seq       uint16 // of the next packet
	out       []*packet
	lost      int    // packets in out that must be sent again
	unsent    []byte // not in packets yet
	finQueued bool
	short     uint16 // the last packet that was not full
	flying    int    // bytes that were sent and are neither acked nor lost
	window    int    // of the receiver
	cc        ledbat
	recover   uint16 // losses up to this packet belong to one event
	sameAcks  int
	rtt       time.Duration
	rttVar    time.Duration
	timeout   time.Duration
	timeouts  int // in a row
	timer     *time.Timer
	timerAt   time.Time
	lastSent  time.Time

	// Receiving.
	ack       uint16 // the last packet that has come in order
	ahead     map[uint16][]byte
	aheadSize int
	far       uint16 // the last packet in ahead
	in        [][]byte
	inSize    int
	fin       bool // the other side has closed, and finSeq is its last packet
	finSeq    uint16
	eof       bool
	diff      uint32
	unacked   int
	ackTimer  *time.Timer
	small     bool // the last window we have sent was too small for a packet

	readLimit, writeLimit limit
}

type packet struct {
	typ     byte
	seq     uint16
	payload []byte
	sent    time.Time
	times   int
	acked   bool
	lost    bool // must be sent again
}

func newConn(s *Socket, addr netip.AddrPort, recvID, sendID uint16) *Conn {
	c := &Conn{
		s: s, addr: addr, recvID: recvID, sendID: sendID,
		window: maxPayload, timeout: time.Second, ahead: map[uint16][]byte{}, lastSent: time.Now(), since: time.Now(),
	}
	c.change = sync.NewCond(&c.mu)
	c.cc.init()
	return c
}

// limit is a deadline for Read or Write.
type limit struct {
	t     time.Time
	timer *time.Timer
}

func (c *Conn) setLimit(l *limit, t time.Time) {
	if l.timer != nil {
		l.timer.Stop()
		l.timer = nil
	}
	l.t = t
	if !t.IsZero() {
		l.timer = time.AfterFunc(time.Until(t), func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.change.Broadcast()
		})
	}
	c.change.Broadcast()
}

func (l *limit) over() bool { return !l.t.IsZero() && !time.Now().Before(l.t) }

func (c *Conn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setLimit(&c.readLimit, t)
	c.setLimit(&c.writeLimit, t)
	return nil
}

func (c *Conn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setLimit(&c.readLimit, t)
	return nil
}

func (c *Conn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setLimit(&c.writeLimit, t)
	return nil
}

func (c *Conn) LocalAddr() net.Addr  { return c.s.local }
func (c *Conn) RemoteAddr() net.Addr { return net.UDPAddrFromAddrPort(c.addr) }

func (c *Conn) Read(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		switch {
		case c.closed:
			return 0, net.ErrClosed
		case c.readLimit.over():
			return 0, os.ErrDeadlineExceeded
		case len(c.in) > 0:
			n := 0
			for len(c.in) > 0 && n < len(b) {
				m := copy(b[n:], c.in[0])
				n += m
				if c.in[0] = c.in[0][m:]; len(c.in[0]) == 0 {
					c.in[0] = nil
					c.in = c.in[1:]
				}
			}
			c.inSize -= n
			if c.small && c.room() >= recvBuffer/4 {
				c.sendAck() // the other side waits for this
			}
			return n, nil
		case c.eof:
			return 0, io.EOF
		case c.err != nil:
			return 0, c.err
		}
		c.change.Wait()
	}
}

func (c *Conn) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for {
		switch {
		case c.closed:
			return n, net.ErrClosed
		case c.err != nil:
			return n, c.err
		case len(b) == 0:
			return n, nil
		case c.writeLimit.over():
			return n, os.ErrDeadlineExceeded
		}
		if room := sendBuffer - len(c.unsent); room > 0 {
			m := min(room, len(b))
			c.unsent = append(c.unsent, b[:m]...)
			b = b[m:]
			n += m
			c.flush()
			continue
		}
		c.change.Wait()
	}
}

// Close sends what is left in the background and then says goodbye.
func (c *Conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	c.in, c.inSize = nil, 0
	c.setLimit(&c.readLimit, time.Time{})
	c.setLimit(&c.writeLimit, time.Time{})
	if c.err == nil {
		c.flush()
	}
	return nil
}

// fail ends the connection.
func (c *Conn) fail(err error) {
	if c.err != nil {
		return
	}
	c.err = err
	c.out, c.unsent, c.ahead = nil, nil, nil
	if c.timer != nil {
		c.timer.Stop()
	}
	if c.ackTimer != nil {
		c.ackTimer.Stop()
	}
	c.change.Broadcast()
	c.s.remove(c)
}

func (c *Conn) reset() {
	if c.err == nil {
		c.transmit(&header{typ: stReset, seq: c.seq})
	}
}

func (c *Conn) room() int { return max(0, recvBuffer-c.inSize) }

// transmit fills in the header and sends a packet.
func (c *Conn) transmit(h *header) {
	h.id = c.sendID
	if h.typ == stSyn {
		h.id = c.recvID
	}
	h.time, h.diff, h.window, h.ack = micros(), c.diff, uint32(c.room()), c.ack
	c.small = c.room() < 2*maxPayload
	c.unacked = 0
	c.lastSent = time.Now()
	c.s.send(h.append(make([]byte, 0, maxPacket)), c.addr)
}

// sendAck tells what has come. The first bit is for the second packet after ack,
// since the first one is known to be missing.
func (c *Conn) sendAck() {
	h := &header{typ: stState, seq: c.seq}
	if len(c.ahead) > 0 {
		n := int(c.far-c.ack) - 1
		h.sack = make([]byte, min((n+31)/32*4, 252))
		for seq := range c.ahead {
			if i := int(seq-c.ack) - 2; i < len(h.sack)*8 {
				h.sack[i/8] |= 1 << (i % 8)
			}
		}
	}
	c.transmit(h)
}

// queue makes a packet with the next number and sends it.
func (c *Conn) queue(typ byte, payload []byte) {
	p := &packet{typ: typ, seq: c.seq, payload: payload}
	c.seq++
	c.out = append(c.out, p)
	c.sendPacket(p)
}

func (c *Conn) sendPacket(p *packet) {
	p.sent = time.Now()
	p.times++
	c.flying += len(p.payload)
	c.transmit(&header{typ: p.typ, seq: p.seq, payload: p.payload})
}

// lose marks a packet that is on the way as lost.
func (c *Conn) lose(p *packet) {
	p.lost = true
	c.lost++
	c.flying -= len(p.payload)
}

// flush sends as much as the windows allow.
func (c *Conn) flush() {
	defer c.schedule()
	limit := min(int(c.cc.window), c.window)
	for i := 0; c.lost > 0; i++ {
		p := c.out[i]
		if !p.lost {
			continue
		}
		if c.flying > 0 && c.flying+len(p.payload) > limit {
			return
		}
		p.lost = false
		c.lost--
		c.sendPacket(p)
	}
	if !c.connected {
		return
	}
	for len(c.unsent) > 0 && len(c.out) < maxAhead {
		n := min(len(c.unsent), maxPayload)
		if c.flying+n > limit && (c.flying > 0 || c.window < n && c.timeouts == 0) {
			return // if the receiver has no room, the timer tries it from time to time
		}
		if n < maxPayload && !c.closed {
			// Only one packet on the way is not full. Until it has arrived, more
			// data for the next one can come.
			if len(c.out) > 0 && int16(c.short-c.out[0].seq) >= 0 {
				return
			}
			c.short = c.seq
		}
		c.queue(stData, append([]byte(nil), c.unsent[:n]...))
		if c.unsent = c.unsent[n:]; len(c.unsent) == 0 {
			c.unsent = nil
		}
		c.change.Broadcast()
	}
	if c.closed && !c.finQueued && len(c.unsent) == 0 {
		c.finQueued = true
		c.queue(stFin, nil)
	}
}

// deadline returns when the timer has something to do.
func (c *Conn) deadline() time.Time {
	switch {
	case !c.accepted:
		return c.since.Add(acceptTime)
	case len(c.out) > 0:
		return c.out[0].sent.Add(c.timeout)
	case len(c.unsent) > 0:
		return c.lastSent.Add(c.timeout)
	}
	return c.lastSent.Add(idleTime)
}

// schedule starts the timer. If it is running for an earlier time, it stays, since
// that is cheaper than changing it with each packet.
func (c *Conn) schedule() {
	if c.err != nil {
		return
	}
	at := c.deadline()
	if !c.timerAt.IsZero() && !at.Before(c.timerAt) {
		return
	}
	c.timerAt = at
	if c.timer == nil {
		c.timer = time.AfterFunc(time.Until(at), c.onTimer)
	} else {
		c.timer.Reset(time.Until(at))
	}
}

func (c *Conn) onTimer() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return
	}
	c.timerAt = time.Time{}
	if time.Now().Before(c.deadline()) {
		c.schedule()
		return
	}
	if !c.accepted {
		c.fail(os.ErrDeadlineExceeded)
		return
	}
	if len(c.out) == 0 && len(c.unsent) == 0 {
		c.sendAck() // so that routers don't forget the connection
		c.schedule()
		return
	}
	if c.timeouts++; c.timeouts > maxTimeouts {
		c.fail(os.ErrDeadlineExceeded)
		return
	}
	c.timeout = min(2*c.timeout, maxTimeout)
	if len(c.out) > 0 {
		if c.window >= maxPayload { // otherwise it only had no room
			c.cc.timedOut()
		}
		c.recover = c.seq - 1
		c.loseAll()
	}
	c.flush()
}

func (c *Conn) loseAll() {
	for _, p := range c.out {
		if !p.acked && !p.lost {
			c.lose(p)
		}
	}
}

// handle handles a packet for this connection.
func (c *Conn) handle(h *header) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return
	}
	if !c.connected {
		if h.typ != stState || h.ack != c.seq-1 {
			return
		}
		// BEP 29 says that this packet takes a number of its own. In practice,
		// the first packet with data has the same one.
		c.connected, c.ack = true, h.seq-1
		c.change.Broadcast()
	}
	// How many of the packets in out are acked.
	n := int(int16(h.ack - (c.seq - uint16(len(c.out)) - 1)))
	if n > len(c.out) {
		return // was never sent
	}
	if !c.accepted {
		// Anyone can send the first packet with a wrong address. But whoever
		// knows our number has got our answer.
		if n != 0 || h.typ != stData {
			return
		}
		select {
		case c.s.accept <- c:
			c.accepted = true
		default:
			return // it will try again
		}
	}
	c.diff = micros() - h.time
	if n >= 0 {
		full := c.window < maxPayload
		if c.window = int(min(h.window, 1<<30)); c.window < maxPayload {
			c.timeouts = 0 // it is there but has no room, which can take long
		} else if full {
			c.loseAll() // what was sent in the meantime was thrown away
		}
		c.acks(h, n)
		if c.finQueued && len(c.out) == 0 {
			c.fail(net.ErrClosed) // all has arrived
			return
		}
	}
	if h.typ == stData || h.typ == stFin {
		c.receive(h)
	}
	c.flush()
}

// acks handles the numbers of packets that have arrived.
func (c *Conn) acks(h *header, n int) {
	now := time.Now()
	flying, bytes := c.flying, 0
	var sample time.Duration
	arrived := func(p *packet) {
		if p.acked || p.times == 0 {
			return
		}
		p.acked = true
		bytes += len(p.payload)
		if p.lost {
			p.lost = false
			c.lost--
		} else {
			c.flying -= len(p.payload)
		}
		if p.times == 1 { // otherwise nobody knows which one has arrived
			sample = now.Sub(p.sent)
		}
	}
	for _, p := range c.out[:n] {
		arrived(p)
	}
	clear(c.out[:n])
	c.out = c.out[n:]
	last := 0
	for i := range len(h.sack) * 8 {
		if h.sack[i/8]&(1<<(i%8)) != 0 && i+1 < len(c.out) {
			arrived(c.out[i+1])
			last = i + 1
		}
	}
	if sample > 0 {
		c.measure(sample)
	}
	if n > 0 || bytes > 0 {
		c.timeouts, c.sameAcks = 0, 0
		c.timeout = c.normalTimeout()
		c.cc.acked(bytes, flying, h.diff, now)
	} else if h.typ == stState && len(c.out) > 0 && c.flying > 0 {
		c.sameAcks++
	}

	// A packet is lost if three that were sent after it have arrived.
	after := 0
	if c.sameAcks == 3 {
		after = 3
	}
	for i := last; i >= 0 && i < len(c.out); i-- {
		p := c.out[i]
		if p.acked {
			after++
			continue
		}
		if after < 3 || p.lost || p.times > 1 && now.Sub(p.sent) < c.rtt+c.rtt/4 {
			continue
		}
		c.lose(p)
		if int16(p.seq-c.recover) > 0 {
			c.cc.lost()
			c.recover = c.seq - 1
		}
	}
}

func (c *Conn) normalTimeout() time.Duration {
	if c.rtt == 0 {
		return time.Second
	}
	return min(max(c.rtt+4*c.rttVar, minTimeout), maxTimeout)
}

func (c *Conn) measure(d time.Duration) {
	if c.rtt == 0 {
		c.rtt, c.rttVar = d, d/2
		return
	}
	c.rttVar += ((c.rtt - d).Abs() - c.rttVar) / 4
	c.rtt += (d - c.rtt) / 8
}

// maxAhead is how many packets after a missing one can be told to the sender.
const maxAhead = 252 * 8

// receive handles a packet with data.
func (c *Conn) receive(h *header) {
	d := int(int16(h.seq - c.ack))
	if d <= 0 || c.ahead[h.seq] != nil || c.fin && int16(h.seq-c.finSeq) > 0 {
		c.sendAck() // the last ack was lost, probably
		return
	}
	size := len(h.payload)
	if d > maxAhead || c.inSize+c.aheadSize+size > recvBuffer+64<<10 {
		c.sendAck()
		return
	}
	if h.typ == stFin {
		c.fin, c.finSeq = true, h.seq
	}
	payload := append(make([]byte, 0, size), h.payload...)
	if d > 1 {
		if len(c.ahead) == 0 || int16(h.seq-c.far) > 0 {
			c.far = h.seq
		}
		c.ahead[h.seq] = payload
		c.aheadSize += size
		c.sendAck()
		return
	}
	gap := len(c.ahead) > 0
	for ok := true; ok; {
		c.ack++
		if len(payload) > 0 && !c.closed {
			c.in = append(c.in, payload)
			c.inSize += len(payload)
		}
		if payload, ok = c.ahead[c.ack+1]; ok {
			delete(c.ahead, c.ack+1)
			c.aheadSize -= len(payload)
		}
	}
	c.eof = c.fin && c.ack == c.finSeq
	c.change.Broadcast()
	if c.unacked++; c.unacked >= 2 || gap || c.eof {
		c.sendAck()
		return
	}
	// Data that we send soon can carry the ack.
	if c.ackTimer == nil {
		c.ackTimer = time.AfterFunc(ackDelay, func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.unacked > 0 && c.err == nil {
				c.sendAck()
			}
		})
	} else {
		c.ackTimer.Reset(ackDelay)
	}
}
