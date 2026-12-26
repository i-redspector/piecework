package bencode

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestDecode(t *testing.T) {
	for _, s := range []string{
		"i0e", "i-1e", "i9223372036854775807e", "0:", "4:spam", "le", "de",
		"l4:spami3ee", "d3:cow3:moo4:spam4:eggse", "d1:b0:1:a0:e", "lld1:ali1eeeee",
		strings.Repeat("l", MaxDepth) + strings.Repeat("e", MaxDepth),
	} {
		v, err := Decode([]byte(s))
		if err != nil {
			t.Errorf("%s: %v", s, err)
		}
		if string(v.Raw()) != s {
			t.Errorf("%s became %s", s, v.Raw())
		}
	}
	for _, s := range []string{
		"", "i", "ie", "i-e", "i-0e", "i03e", "i+3e", "i 3e", "i3", "i9223372036854775808e",
		"i99999999999999999999999e", "4:spa", "4spam", ":", "-1:a", "04:spam", "00:",
		"99999999999999999999:a", "l", "li1e", "d", "d1:a", "d1:ae", "di1ei2ee", "d1:a0:1:a0:e",
		"e", "x", "i1ei2e", "4:spamx", "l4:spamex",
		strings.Repeat("l", MaxDepth+1) + strings.Repeat("e", MaxDepth+1),
		strings.Repeat("l", 1<<20),
	} {
		if _, err := Decode([]byte(s)); !errors.Is(err, ErrSyntax) {
			t.Errorf("%.40q: got error %v", s, err)
		}
	}
}

func TestAccess(t *testing.T) {
	v, err := Decode([]byte("d4:dictd1:xi7ee3:inti-42e4:listl1:a2:bblee3:str5:helloe"))
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := v.Get("int").Int(); !ok || n != -42 {
		t.Error("int is", n, ok)
	}
	if s := v.Get("str").String(); s != "hello" {
		t.Error("str is", s)
	}
	if n, ok := v.Get("dict").Get("x").Int(); !ok || n != 7 {
		t.Error("dict x is", n, ok)
	}
	var list []string
	for e := range v.Get("list").List() {
		list = append(list, string(e.Raw()))
	}
	if strings.Join(list, " ") != "1:a 2:bb le" {
		t.Error("list is", list)
	}
	// Asking for the wrong thing finds nothing.
	none := v.Get("none")
	if _, ok := none.Int(); ok || none.Exists() || none.Bytes() != nil || none.Get("x").Exists() {
		t.Error("something in", none)
	}
	for range v.Get("str").List() {
		t.Error("string has elements")
	}
	if v.Get("list").Bytes() != nil || v.Get("int").IsString() || !v.Get("list").IsList() || !v.IsDict() {
		t.Error("wrong type")
	}
}

func TestAppend(t *testing.T) {
	b := Append(nil, Dict{
		"b": List{1, int64(-2), "x", []byte("yz")}, "a": Dict{}, "c": Value{[]byte("i5e")}, "d": Value{},
	})
	if want := "d1:ade1:bli1ei-2e1:x2:yze1:ci5ee"; string(b) != want {
		t.Errorf("got %s, want %s", b, want)
	}
}

func TestDecodeAllocatesNothing(t *testing.T) {
	b := []byte("l" + strings.Repeat("d1:ali1e2:xxee", 1000) + "e")
	if n := testing.AllocsPerRun(10, func() { Decode(b) }); n > 0 {
		t.Error(n, "allocations")
	}
}

func FuzzDecode(f *testing.F) {
	f.Add([]byte("d4:dictd1:xi7ee3:inti-42e4:listl1:a2:bblee3:str5:helloe"))
	f.Add([]byte("d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qe"))
	f.Fuzz(func(t *testing.T, b []byte) {
		v, rest, err := DecodePrefix(b)
		if err != nil {
			return
		}
		if !bytes.Equal(append(bytes.Clone(v.Raw()), rest...), b) {
			t.Fatal("bytes are missing")
		}
		// Reading and writing all parts must give the same again.
		if got := copyOf(v); !bytes.Equal(got, v.Raw()) {
			t.Fatalf("%q became %q", v.Raw(), got)
		}
	})
}

// copyOf encodes v again without sorting the keys.
func copyOf(v Value) []byte {
	var b []byte
	if n, ok := v.Int(); ok {
		return Append(nil, n)
	}
	switch {
	case v.IsString():
		return Append(nil, v.Bytes())
	case v.IsList():
		b = append(b, 'l')
		for e := range v.List() {
			b = append(b, copyOf(e)...)
		}
	case v.IsDict():
		b = append(b, 'd')
		for k, e := range v.Dict() {
			b = Append(b, k)
			b = append(b, copyOf(e)...)
		}
	}
	return append(b, 'e')
}
