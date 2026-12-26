package wire

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
)

func TestMessages(t *testing.T) {
	msgs := []Message{
		{ID: KeepAlive}, {ID: Choke}, {ID: Unchoke}, {ID: Interested}, {ID: NotInterested},
		{ID: Have, Index: 1<<32 - 1}, {ID: Bitfield, Data: []byte{0xff, 0x80}}, {ID: Bitfield, Data: []byte{}},
		{ID: Request, Index: 1, Begin: 2, Length: 3}, {ID: Piece, Index: 1, Begin: 2, Data: []byte("data")},
		{ID: Piece, Data: make([]byte, BlockSize)}, {ID: Cancel, Index: 4, Begin: 5, Length: 6},
		{ID: Port, Index: 6881}, {ID: Suggest, Index: 7}, {ID: HaveAll}, {ID: HaveNone},
		{ID: Reject, Index: 7, Begin: 8, Length: 9}, {ID: AllowedFast, Index: 3},
		{ID: Extended, Ext: 2, Data: []byte("de")}, {ID: Extended, Data: bytes.Repeat([]byte("x"), 200000)},
	}
	var b []byte
	for i, m := range msgs {
		b = m.Append(b)
		if i%3 == 0 {
			b = append(b, 0, 0, 0, 4, 99, 1, 2, 3) // unknown, must be skipped
		}
	}
	r := NewReader(iotest.HalfReader(bytes.NewReader(b)), 1<<20)
	for _, want := range msgs {
		var m Message
		if err := r.Read(&m); err != nil {
			t.Fatal(err)
		}
		m.buf = nil
		if !reflect.DeepEqual(m, want) {
			t.Errorf("got %.100v, want %.100v", m, want)
		}
	}
	if err := r.Read(new(Message)); err != io.EOF {
		t.Error("at the end:", err)
	}
	// The peer hangs up in the middle of a message.
	for n := range 300 {
		r := NewReader(bytes.NewReader(b[:n]), 1<<20)
		var err error
		for err == nil {
			err = r.Read(new(Message))
		}
		if err != io.EOF && err != io.ErrUnexpectedEOF {
			t.Errorf("after %d bytes: %v", n, err)
		}
	}
}

func TestBadMessages(t *testing.T) {
	for name, s := range map[string]string{
		"huge":                 "\xff\xff\xff\xff\x05",
		"too long":             "\x00\x10\x00\x00\x05",
		"long block":           "\x00\x00\x40\x0a\x07" + strings.Repeat("x", 20000),
		"block without begin":  "\x00\x00\x00\x05\x07\x00\x00\x00\x00",
		"long choke":           "\x00\x00\x00\x02\x00\x00",
		"short have":           "\x00\x00\x00\x04\x04\x00\x00\x00",
		"long request":         "\x00\x00\x00\x0e\x06" + strings.Repeat("x", 13),
		"long port":            "\x00\x00\x00\x05\x09\x00\x00\x00\x00",
		"extended without all": "\x00\x00\x00\x01\x14",
	} {
		r := NewReader(strings.NewReader(s), 1<<19)
		if err := r.Read(new(Message)); !errors.Is(err, ErrProtocol) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestHandshake(t *testing.T) {
	h := Handshake{Extended: true, Fast: true, DHT: true, InfoHash: [20]byte{1}, PeerID: [20]byte{2}}
	b := h.Append(nil)
	if len(b) != HandshakeLen {
		t.Error(len(b), "bytes")
	}
	if got, err := ReadHandshake(bytes.NewReader(b)); err != nil || got != h {
		t.Errorf("got %v, %v", got, err)
	}
	if _, err := ReadHandshake(strings.NewReader("GET / HTTP/1.1\r\nHost: x\r\n")); !errors.Is(err, ErrProtocol) {
		t.Error("got", err)
	}
	if _, err := ReadHandshake(bytes.NewReader(b[:50])); err != io.ErrUnexpectedEOF {
		t.Error("got", err)
	}
}

func TestBits(t *testing.T) {
	b := NewBits(10)
	b.Set(0)
	b.Set(9)
	if !bytes.Equal(b, []byte{0x80, 0x40}) || !b.Has(9) || b.Has(8) || b.Count() != 2 {
		t.Errorf("got %x", []byte(b))
	}
	for _, c := range []struct {
		b    Bits
		n    int
		want bool
	}{{b, 10, true}, {b, 9, false}, {b, 16, true}, {b, 17, false}, {b, 8, false}, {Bits{}, 0, true}, {Bits{0xff}, 8, true}} {
		if got := c.b.Fits(c.n); got != c.want {
			t.Errorf("%x fits %d: %v", []byte(c.b), c.n, got)
		}
	}
}

func FuzzRead(f *testing.F) {
	m := Message{ID: Extended, Ext: 1, Data: []byte("de")}
	f.Add(m.Append([]byte("\x00\x00\x00\x05\x04\x00\x00\x00\x01")))
	m = Message{ID: Piece, Data: []byte("abc")}
	f.Add(m.Append(nil))
	f.Fuzz(func(t *testing.T, b []byte) {
		r := NewReader(bytes.NewReader(b), 1000)
		for {
			var m Message
			if r.Read(&m) != nil {
				return
			}
			if !bytes.Contains(b, m.Append(nil)) {
				t.Fatalf("%v is not in the input", m)
			}
			m.Release()
		}
	})
}
