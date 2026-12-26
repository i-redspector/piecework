package utp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/i-redspector/piecework/internal/simnet"
)

func open(t testing.TB, pc net.PacketConn) (*Socket, netip.AddrPort) {
	s := New(pc.LocalAddr(), func(b []byte, to netip.AddrPort) { pc.WriteTo(b, net.UDPAddrFromAddrPort(to)) })
	go func() {
		b := make([]byte, 64<<10)
		for {
			n, from, err := pc.ReadFrom(b)
			if err != nil {
				return
			}
			a := from.(*net.UDPAddr).AddrPort()
			s.Handle(b[:n], netip.AddrPortFrom(a.Addr().Unmap(), a.Port()))
		}
	}()
	t.Cleanup(func() { s.Close(); pc.Close() })
	return s, netip.MustParseAddrPort(pc.LocalAddr().String())
}

// pair returns the sockets of two hosts with the given links.
func pair(t *testing.T, a, b simnet.Link) (s1, s2 *Socket, to netip.AddrPort) {
	t.Cleanup(func() { time.Sleep(time.Hour) })
	n := simnet.New()
	p1, _ := n.Host("10.0.0.1", a).ListenPacket(1)
	p2, _ := n.Host("10.0.0.2", b).ListenPacket(1)
	s1, _ = open(t, p1)
	s2, to = open(t, p2)
	return s1, s2, to
}

func random(n int) []byte {
	b := make([]byte, n)
	rand.NewChaCha8([32]byte{byte(n)}).Read(b)
	return b
}

// exchange sends different data in both directions at the same time.
func exchange(t *testing.T, s1, s2 *Socket, to netip.AddrPort, size int) time.Duration {
	begin := time.Now()
	c1, err := s1.Dial(t.Context(), to)
	for try := 1; err != nil && try < 3; try++ { // all packets of a try can get lost
		c1, err = s1.Dial(t.Context(), to)
	}
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	run := func(c net.Conn, out, in []byte) {
		wg.Go(func() {
			for b := out; len(b) > 0; {
				n := min(1+rand.IntN(50000), len(b))
				if _, err := c.Write(b[:n]); err != nil {
					t.Error("write:", err)
					return
				}
				b = b[n:]
			}
		})
		wg.Go(func() {
			got := make([]byte, len(in))
			if n, err := io.ReadFull(c, got); err != nil || !bytes.Equal(got, in) {
				t.Errorf("read %d of %d bytes, %v", n, len(in), err)
			}
		})
	}
	x, y := random(size), random(size/2)
	run(c1, x, y)
	c2, err := s2.Accept()
	if err != nil {
		t.Fatal(err)
	}
	run(c2, y, x)
	wg.Wait()
	d := time.Since(begin)
	c1.Close()
	if n, err := c2.Read(make([]byte, 1)); err != io.EOF {
		t.Error("at the end:", n, err)
	}
	c2.Close()
	time.Sleep(2 * time.Minute)
	for _, s := range []*Socket{s1, s2} {
		s.mu.Lock()
		if len(s.conns) > 0 {
			t.Error(len(s.conns), "connections are left")
		}
		s.mu.Unlock()
	}
	return d
}

func TestExchange(t *testing.T) {
	ms := time.Millisecond
	for name, tt := range map[string]struct {
		l    simnet.Link
		most time.Duration
	}{
		"perfect":     {simnet.Link{Delay: 5 * ms}, time.Second},
		"slow":        {simnet.Link{Delay: 20 * ms, Up: 100e3, Down: 100e3}, 13 * time.Second},
		"fast":        {simnet.Link{Delay: 20 * ms, Up: 20e6, Down: 20e6}, time.Second},
		"loss":        {simnet.Link{Delay: 5 * ms, Loss: 0.02}, 5 * time.Second},
		"heavy loss":  {simnet.Link{Delay: 5 * ms, Loss: 0.2}, 300 * time.Second},
		"reordering":  {simnet.Link{Delay: 5 * ms, Jitter: 20 * ms}, 10 * time.Second},
		"all":         {simnet.Link{Delay: 5 * ms, Jitter: 20 * ms, Loss: 0.1, Up: 1e6}, 30 * time.Second},
		"short queue": {simnet.Link{Delay: 20 * ms, Up: 1e6, Queue: 20 * ms}, 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			for range 5 {
				synctest.Test(t, func(t *testing.T) {
					s1, s2, to := pair(t, tt.l, tt.l)
					d := exchange(t, s1, s2, to, 1000000)
					t.Log("took", d)
					if d > tt.most {
						t.Error("too slow")
					}
				})
			}
		})
	}
}

// A lost packet is sent again as soon as later ones have arrived, long before the
// timer runs out.
func TestOneLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := simnet.Link{Delay: 10 * time.Millisecond, Up: 1e6, Down: 1e6}
		s1, s2, to := pair(t, l, l)
		send, data := s1.send, 0
		s1.send = func(b []byte, to netip.AddrPort) {
			if b[0]>>4 == stData {
				if data++; data == 5 {
					return
				}
			}
			send(b, to)
		}
		begin := time.Now()
		c, err := s1.Dial(t.Context(), to)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write(random(12000)); err != nil {
			t.Fatal(err)
		}
		other, err := s2.Accept()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(other, make([]byte, 12000)); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(begin); d > 200*time.Millisecond {
			t.Error("took", d)
		}
	})
}

// The reason for uTP: alone, it uses the whole link but keeps the queue short.
// As soon as something else needs the link, it gets out of the way.
func TestYields(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Cleanup(func() { time.Sleep(time.Hour) })
		n := simnet.New()
		link := simnet.Link{Delay: 10 * time.Millisecond, Up: 1e6}
		h1, h2 := n.Host("10.0.0.1", link), n.Host("10.0.0.2", simnet.Link{Delay: 10 * time.Millisecond})
		p1, _ := h1.ListenPacket(1)
		p2, _ := h2.ListenPacket(1)
		s1, _ := open(t, p1)
		s2, to := open(t, p2)
		c, err := s1.Dial(t.Context(), to)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			b := make([]byte, 10000)
			for {
				if _, err := c.Write(b); err != nil {
					return
				}
			}
		}()
		c2, err := s2.Accept()
		if err != nil {
			t.Fatal(err)
		}
		// rate returns how many bytes come per second, and how long a packet
		// needs to get through the link meanwhile.
		rate := func(c net.Conn, d time.Duration) float64 {
			begin, n := time.Now(), 0
			b := make([]byte, 64<<10)
			for time.Since(begin) < d {
				m, err := c.Read(b)
				if err != nil {
					t.Fatal(err)
				}
				n += m
			}
			return float64(n) / d.Seconds()
		}
		ping := func() time.Duration {
			a, _ := h2.ListenPacket(0)
			defer a.Close()
			b, _ := h1.ListenPacket(0)
			defer b.Close()
			begin := time.Now()
			b.WriteTo([]byte("ping"), a.LocalAddr())
			a.ReadFrom(make([]byte, 10))
			return time.Since(begin) - 20*time.Millisecond
		}
		rate(c2, 5*time.Second)
		alone, wait := rate(c2, 20*time.Second), ping()
		t.Logf("alone: %.0f kB/s, others wait %v", alone/1e3, wait)
		if alone < 0.9*link.Up {
			t.Error("does not use the link")
		}
		if wait > 150*time.Millisecond {
			t.Error("queue is too long")
		}

		// Now a stream that keeps 256 kB on the way, like TCP.
		ln, _ := h2.Listen(2)
		defer ln.Close()
		other, err := h1.Dial(t.Context(), netip.MustParseAddrPort("10.0.0.2:2"))
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			b := make([]byte, 10000)
			for {
				if _, err := other.Write(b); err != nil {
					return
				}
			}
		}()
		tcp, _ := ln.Accept()
		var wg sync.WaitGroup
		var with, tcpRate float64
		wg.Go(func() { rate(c2, 20*time.Second); with = rate(c2, 20*time.Second) })
		wg.Go(func() { rate(tcp, 20*time.Second); tcpRate = rate(tcp, 20*time.Second) })
		wg.Wait()
		t.Logf("with another stream: %.0f kB/s, the other has %.0f kB/s", with/1e3, tcpRate/1e3)
		if with > 0.1*link.Up {
			t.Error("does not get out of the way")
		}
		other.Close()
		tcp.Close()
		rate(c2, 10*time.Second)
		if again := rate(c2, 20*time.Second); again < 0.7*link.Up {
			t.Errorf("only %.0f kB/s when it is alone again", again/1e3)
		}
		c.Close()
		c2.Close()
	})
}

func TestDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		link := simnet.Link{Delay: 10 * time.Millisecond}
		s1, s2, to := pair(t, link, link)
		// Nobody there.
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, err := s1.Dial(ctx, netip.MustParseAddrPort("10.0.0.3:1")); !errors.Is(err, context.DeadlineExceeded) {
			t.Error("got", err)
		}
		c, err := s1.Dial(t.Context(), to)
		if err != nil {
			t.Fatal(err)
		}
		// Without data, the other side doesn't see the connection, and forgets it
		// after a while.
		time.Sleep(time.Minute)
		if len(s2.accept) > 0 {
			t.Error("connection without data was accepted")
		}
		c.Write([]byte("x"))
		time.Sleep(time.Second)
		if _, err := c.Read(make([]byte, 1)); err != errReset {
			t.Error("got", err)
		}
		// Deadlines.
		c, _ = s1.Dial(t.Context(), to)
		c.Write([]byte("hello"))
		c2, _ := s2.Accept()
		b := make([]byte, 10)
		if n, err := c2.Read(b); err != nil || string(b[:n]) != "hello" {
			t.Error("got", n, err)
		}
		c2.SetReadDeadline(time.Now().Add(time.Second))
		begin := time.Now()
		if _, err := c2.Read(b); !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(begin) != time.Second {
			t.Error("got", err, "after", time.Since(begin))
		}
		c2.SetReadDeadline(time.Time{})
		// An idle connection stays open.
		time.Sleep(10 * time.Minute)
		c.Write([]byte("again"))
		if n, err := c2.Read(b); err != nil || string(b[:n]) != "again" {
			t.Error("got", n, err)
		}
		// Without the program at the other end, it does not.
		s2.Close()
		time.Sleep(time.Second)
		if _, err := c.Write([]byte("x")); err != errReset {
			t.Error("got", err)
		}
	})
}

// Someone reads very slowly. The sender must wait without using memory and
// without giving up.
func TestSlowReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		link := simnet.Link{Delay: 10 * time.Millisecond}
		s1, s2, to := pair(t, link, link)
		c, err := s1.Dial(t.Context(), to)
		if err != nil {
			t.Fatal(err)
		}
		data := random(5 << 20)
		go func() {
			if _, err := c.Write(data); err != nil {
				t.Error(err)
			}
			c.Close()
		}()
		c2, _ := s2.Accept()
		time.Sleep(10 * time.Minute)
		in := c2.(*Conn)
		in.mu.Lock()
		if n := in.inSize + in.aheadSize; n < recvBuffer*9/10 || n > recvBuffer+128<<10 {
			t.Error(n, "bytes are waiting")
		}
		in.mu.Unlock()
		begin := time.Now()
		got, err := io.ReadAll(c2)
		if err != nil || !bytes.Equal(got, data) {
			t.Errorf("got %d bytes, %v", len(got), err)
		}
		if d := time.Since(begin); d > 5*time.Second {
			t.Error("it took", d, "to go on")
		}
		c2.Close()
	})
}

func TestParse(t *testing.T) {
	h := header{typ: stState, id: 1, time: 2, diff: 3, window: 4, seq: 5, ack: 6, sack: []byte{1, 2, 3, 4}, payload: []byte("x")}
	b := h.append(nil)
	got, ok := parse(b)
	if !ok || fmt.Sprint(got) != fmt.Sprint(h) {
		t.Errorf("got %v, want %v", got, h)
	}
	for n := range b[:len(b)-1] {
		if _, ok := parse(b[:n]); ok {
			t.Error("no error for", n, "bytes")
		}
	}
	// Unknown extensions are skipped.
	b = append([]byte{0x01, 9}, b[2:headerLen]...)
	b = append(b, 1, 2, 0, 0, 0, 1, 0xff, 'p')
	if got, ok := parse(b); !ok || len(got.sack) != 1 || string(got.payload) != "p" {
		t.Errorf("got %v, %v", got, ok)
	}
}

// Random packets must not crash a connection or make it use much memory.
func FuzzHandle(f *testing.F) {
	f.Add(byte(0), uint16(1), uint16(0), []byte("x"), []byte{1, 0, 0, 0}, uint32(5000))
	f.Add(byte(2), uint16(0), uint16(1), []byte(nil), []byte{255, 255, 255, 255}, uint32(0))
	f.Fuzz(func(t *testing.T, typ byte, seq, ack uint16, payload, sack []byte, window uint32) {
		from := netip.MustParseAddrPort("1.2.3.4:5")
		s := New(nil, func([]byte, netip.AddrPort) {})
		defer s.Close()
		syn := header{typ: stSyn, id: 10, seq: 1}
		s.Handle(syn.append(nil), from)
		c := s.conns[key{from, 11}]
		first := header{typ: stData, id: 11, seq: 2, ack: c.seq - 1, window: 50000, payload: []byte("x")}
		s.Handle(first.append(nil), from)
		c.Write(make([]byte, 20*maxPayload))
		base := c.out[0].seq
		for i := range uint16(20) {
			h := header{typ: typ % 5, id: 11, seq: 2 + seq + i, ack: base + ack + i%3, window: window, payload: payload}
			if len(sack) > 0 {
				h.sack = sack[:min(len(sack), 255)]
			}
			s.Handle(h.append(nil), from)
			c.mu.Lock()
			flying, lost := 0, 0
			for _, p := range c.out {
				if p.lost {
					lost++
				} else if !p.acked {
					flying += len(p.payload)
				}
			}
			if c.err == nil && (flying != c.flying || lost != c.lost) {
				t.Fatalf("%d bytes on the way, but counted %d; %d lost, but counted %d", flying, c.flying, lost, c.lost)
			}
			c.mu.Unlock()
		}
	})
}

func BenchmarkLoopback(b *testing.B) {
	p1, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	p2, _ := net.ListenPacket("udp", "127.0.0.1:0")
	for _, p := range []net.PacketConn{p1, p2} {
		p.(*net.UDPConn).SetReadBuffer(4 << 20)
	}
	s1, _ := open(b, p1)
	s2, to := open(b, p2)
	c, err := s1.Dial(b.Context(), to)
	if err != nil {
		b.Fatal(err)
	}
	buf := make([]byte, 1<<20)
	b.SetBytes(int64(len(buf)))
	go func() {
		for range b.N {
			c.Write(buf)
		}
		c.Close()
	}()
	c2, _ := s2.Accept()
	b.ResetTimer()
	n, err := io.Copy(io.Discard, c2)
	if err != nil || n != int64(b.N)<<20 {
		b.Fatal(n, err)
	}
}
