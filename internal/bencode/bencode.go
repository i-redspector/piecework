// Package bencode reads and writes the encoding of torrent files and of most
// BitTorrent messages.
//
// Decode checks the whole input once and allocates nothing. A Value is just the
// part of the input that holds it, and lists and dictionaries are read again
// from there when someone asks for them. So a small file cannot make the program
// use a lot of memory, and the exact bytes of the info dictionary, which are
// needed for the info hash, are always at hand.
package bencode

import (
	"bytes"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"strconv"
)

// MaxDepth is how deep lists and dictionaries can be nested.
const MaxDepth = 32

// ErrSyntax is wrapped by all errors of Decode and DecodePrefix.
var ErrSyntax = errors.New("invalid bencoding")

// Value is a checked piece of bencoding. The zero Value stands for something
// that isn't there. Its methods can all be called and find nothing.
type Value struct {
	raw []byte
}

// Decode reads a value that fills all of b.
func Decode(b []byte) (Value, error) {
	v, rest, err := DecodePrefix(b)
	if err == nil && len(rest) > 0 {
		return Value{}, fmt.Errorf("%w: more data at %d", ErrSyntax, len(b)-len(rest))
	}
	return v, err
}

// DecodePrefix reads a value at the start of b and returns what follows it.
func DecodePrefix(b []byte) (v Value, rest []byte, err error) {
	n, err := check(b, 0, 0)
	if err != nil {
		return Value{}, nil, err
	}
	return Value{b[:n:n]}, b[n:], nil
}

// check returns the end of the value that starts at b[i].
func check(b []byte, i, depth int) (int, error) {
	if i >= len(b) {
		return 0, fmt.Errorf("%w: ends too early", ErrSyntax)
	}
	switch c := b[i]; {
	case c >= '0' && c <= '9':
		_, end, ok := str(b, i)
		if !ok {
			return 0, fmt.Errorf("%w: bad string at %d", ErrSyntax, i)
		}
		return end, nil
	case c == 'i':
		_, end, ok := integer(b, i)
		if !ok {
			return 0, fmt.Errorf("%w: bad integer at %d", ErrSyntax, i)
		}
		return end, nil
	case c == 'l' || c == 'd':
		if depth == MaxDepth {
			return 0, fmt.Errorf("%w: nested too deep at %d", ErrSyntax, i)
		}
		var prev []byte
		start := i
		for i++; i < len(b) && b[i] != 'e'; {
			if c == 'd' {
				key, end, ok := str(b, i)
				if !ok {
					return 0, fmt.Errorf("%w: bad key at %d", ErrSyntax, i)
				}
				// Keys must be sorted, but some programs get it wrong.
				if prev != nil && bytes.Equal(prev, key) {
					return 0, fmt.Errorf("%w: key %q twice at %d", ErrSyntax, key, i)
				}
				prev, i = key, end
			}
			end, err := check(b, i, depth+1)
			if err != nil {
				return 0, err
			}
			i = end
		}
		if i >= len(b) {
			return 0, fmt.Errorf("%w: no end for the one at %d", ErrSyntax, start)
		}
		return i + 1, nil
	default:
		return 0, fmt.Errorf("%w: unexpected %q at %d", ErrSyntax, c, i)
	}
}

// str reads a string like 4:spam at b[i].
func str(b []byte, i int) (s []byte, end int, ok bool) {
	n, start := 0, i
	for ; i < len(b) && b[i] >= '0' && b[i] <= '9'; i++ {
		if n = n*10 + int(b[i]-'0'); n > len(b) {
			return nil, 0, false
		}
	}
	if i == start || i >= len(b) || b[i] != ':' || b[start] == '0' && i > start+1 || n > len(b)-i-1 {
		return nil, 0, false
	}
	end = i + 1 + n
	return b[i+1 : end : end], end, true
}

// integer reads an integer like i-3e at b[i].
func integer(b []byte, i int) (n int64, end int, ok bool) {
	if i >= len(b) || b[i] != 'i' {
		return 0, 0, false
	}
	i++
	neg := i < len(b) && b[i] == '-'
	if neg {
		i++
	}
	var u uint64
	start := i
	for ; i < len(b) && b[i] >= '0' && b[i] <= '9'; i++ {
		if u > math.MaxInt64/10 {
			return 0, 0, false
		}
		u = u*10 + uint64(b[i]-'0')
	}
	if i == start || i >= len(b) || b[i] != 'e' || u > math.MaxInt64 ||
		b[start] == '0' && (i > start+1 || neg) {
		return 0, 0, false
	}
	n = int64(u)
	if neg {
		n = -n
	}
	return n, i + 1, true
}

// Raw returns the bytes that v was read from.
func (v Value) Raw() []byte { return v.raw }

// Exists tells whether there is a value at all.
func (v Value) Exists() bool { return len(v.raw) > 0 }

// Bytes returns the content of a string, or nil if v is something else.
func (v Value) Bytes() []byte {
	if !v.is('0') {
		return nil
	}
	s, _, _ := str(v.raw, 0)
	return s
}

// String returns the content of a string, or "" if v is something else.
func (v Value) String() string { return string(v.Bytes()) }

// IsString tells whether v is a string.
func (v Value) IsString() bool { return v.is('0') }

// Int returns the value of an integer.
func (v Value) Int() (n int64, ok bool) {
	n, _, ok = integer(v.raw, 0)
	return n, ok
}

// IsList tells whether v is a list.
func (v Value) IsList() bool { return v.is('l') }

// IsDict tells whether v is a dictionary.
func (v Value) IsDict() bool { return v.is('d') }

func (v Value) is(c byte) bool {
	if len(v.raw) == 0 {
		return false
	}
	if c == '0' {
		return v.raw[0] >= '0' && v.raw[0] <= '9'
	}
	return v.raw[0] == c
}

// List iterates over the values in a list. It finds nothing if v is something
// else.
func (v Value) List() iter.Seq[Value] {
	return func(yield func(Value) bool) {
		if !v.is('l') {
			return
		}
		for i := 1; v.raw[i] != 'e'; {
			end := skip(v.raw, i)
			if !yield(Value{v.raw[i:end:end]}) {
				return
			}
			i = end
		}
	}
}

// Dict iterates over the keys and values of a dictionary. It finds nothing if v
// is something else.
func (v Value) Dict() iter.Seq2[string, Value] {
	return func(yield func(string, Value) bool) {
		for key, val := range v.dict() {
			if !yield(string(key), val) {
				return
			}
		}
	}
}

func (v Value) dict() iter.Seq2[[]byte, Value] {
	return func(yield func([]byte, Value) bool) {
		if !v.is('d') {
			return
		}
		for i := 1; v.raw[i] != 'e'; {
			key, start, _ := str(v.raw, i)
			end := skip(v.raw, start)
			if !yield(key, Value{v.raw[start:end:end]}) {
				return
			}
			i = end
		}
	}
}

// Get looks up a key in a dictionary.
func (v Value) Get(key string) Value {
	for k, val := range v.dict() {
		if string(k) == key {
			return val
		}
	}
	return Value{}
}

// skip returns the end of the value at b[i], which has been checked before.
func skip(b []byte, i int) int {
	depth := 0
	for {
		switch b[i] {
		case 'e':
			depth--
			i++
		case 'l', 'd':
			depth++
			i++
		case 'i':
			i += bytes.IndexByte(b[i:], 'e') + 1
		default:
			_, i, _ = str(b, i)
		}
		if depth == 0 {
			return i
		}
	}
}

// Dict is a dictionary for Append, which sorts the keys.
type Dict map[string]any

// List is a list for Append.
type List []any

// Append adds the encoding of v to b. It takes integers, strings, byte slices,
// Dict, List and Value, and panics for all others. An empty Value is left out
// from a Dict.
func Append(b []byte, v any) []byte {
	switch v := v.(type) {
	case int:
		return Append(b, int64(v))
	case int64:
		b = append(b, 'i')
		b = strconv.AppendInt(b, v, 10)
		return append(b, 'e')
	case string:
		b = strconv.AppendInt(b, int64(len(v)), 10)
		b = append(b, ':')
		return append(b, v...)
	case []byte:
		b = strconv.AppendInt(b, int64(len(v)), 10)
		b = append(b, ':')
		return append(b, v...)
	case Value:
		return append(b, v.raw...)
	case List:
		b = append(b, 'l')
		for _, e := range v {
			b = Append(b, e)
		}
		return append(b, 'e')
	case Dict:
		keys := make([]string, 0, len(v))
		for k, e := range v {
			if e, ok := e.(Value); ok && !e.Exists() {
				continue
			}
			keys = append(keys, k)
		}
		slices.Sort(keys)
		b = append(b, 'd')
		for _, k := range keys {
			b = Append(b, k)
			b = Append(b, v[k])
		}
		return append(b, 'e')
	default:
		panic(fmt.Sprintf("bencode: cannot encode %T", v))
	}
}
