package metainfo

import (
	"bytes"
	"crypto/sha1"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
)

type dict = bencode.Dict
type list = bencode.List

// info returns an info dictionary with some keys changed. Nil removes a key.
func info(change dict) []byte {
	d := dict{"name": "x", "piece length": 16, "length": 20, "pieces": strings.Repeat("h", 40)}
	for k, v := range change {
		if d[k] = v; v == nil {
			delete(d, k)
		}
	}
	return bencode.Append(nil, d)
}

func files(paths ...list) dict {
	var l list
	for i, p := range paths {
		n := 0
		if i == 0 {
			n = 20
		}
		l = append(l, dict{"length": n, "path": p})
	}
	return dict{"length": nil, "files": l}
}

func TestParseInfo(t *testing.T) {
	b := info(nil)
	in, err := ParseInfo(b)
	if err != nil {
		t.Fatal(err)
	}
	if in.Hash() != sha1.Sum(b) || in.NumPieces() != 2 || in.PieceSize(0) != 16 || in.PieceSize(1) != 4 {
		t.Errorf("got %+v", in)
	}
	in, err = ParseInfo(info(dict{"length": nil, "files": list{
		dict{"length": 5, "path": list{"a", "b"}},
		dict{"length": 11, "path": list{".pad", "11"}, "attr": "p"},
		dict{"length": 0, "path": list{"link"}, "attr": "l", "symlink path": list{"..", "x"}},
		dict{"length": 4, "path": list{"a", "c"}, "path.utf-8": list{"a", "ç"}},
	}}))
	if err != nil {
		t.Fatal(err)
	}
	want := []File{{"x/a/b", 0, 5, false}, {"", 5, 11, true}, {"x/a/ç", 16, 4, false}}
	if !slices.Equal(in.Files, want) || in.Length != 20 {
		t.Errorf("got %+v", in.Files)
	}
}

func TestBadInfo(t *testing.T) {
	for name, d := range map[string]dict{
		"no name":            {"name": nil},
		"name a number":      {"name": 7},
		"no pieces":          {"pieces": nil},
		"too few hashes":     {"pieces": strings.Repeat("h", 20)},
		"too many hashes":    {"pieces": strings.Repeat("h", 60)},
		"part of a hash":     {"pieces": strings.Repeat("h", 39)},
		"piece length 0":     {"piece length": 0},
		"piece length -16":   {"piece length": -16},
		"piece length large": {"piece length": MaxPieceLength + 1, "pieces": strings.Repeat("h", 20)},
		"length 0":           {"length": 0, "pieces": ""},
		"length -20":         {"length": -20},
		"no length":          {"length": nil},
		"length large":       {"length": int64(1) << 62},
		"no files":           {"length": nil, "files": list{}, "pieces": ""},
		"version 2":          {"length": nil, "pieces": nil, "meta version": 2, "file tree": dict{}},
		"sum overflows": {"length": nil, "files": list{
			dict{"length": int64(1<<63 - 1), "path": list{"a"}}, dict{"length": int64(1<<63 - 1), "path": list{"b"}},
			dict{"length": 22, "path": list{"c"}}}},
		"negative file": {"length": nil, "files": list{
			dict{"length": 40, "path": list{"a"}}, dict{"length": -20, "path": list{"b"}}}},
		"link with data": {"length": nil, "files": list{dict{"length": 20, "path": list{"a"}, "attr": "l"}}},
	} {
		if in, err := ParseInfo(info(d)); err == nil {
			t.Errorf("%s: got %+v", name, in)
		}
	}
	for _, b := range []string{"", "i1e", "de", "le", "d4:infoe"} {
		if _, err := ParseInfo([]byte(b)); err == nil {
			t.Errorf("%s: no error", b)
		}
	}
}

// Paths that could lead out of the directory must never get through.
func TestUnsafePaths(t *testing.T) {
	for _, name := range []string{"", ".", "..", "/", "/etc", "a/b", "../x", "a\x00b", strings.Repeat("x", 256)} {
		if _, err := ParseInfo(info(dict{"name": name})); err == nil {
			t.Errorf("name %q was accepted", name)
		}
		if _, err := ParseInfo(info(files(list{"dir", name}))); err == nil {
			t.Errorf("path %q was accepted", name)
		}
		if _, err := ParseInfo(info(files(list{name, "file"}))); err == nil {
			t.Errorf("directory %q was accepted", name)
		}
	}
	for _, p := range [][]list{
		{{}}, {{1}}, {{"a"}, {"a"}}, {{"a"}, {"a", "b"}}, {{"a", "b"}, {"a!"}, {"a"}}, {{"a", "b", "c"}, {"a", "b"}},
	} {
		if in, err := ParseInfo(info(files(p...))); err == nil {
			t.Errorf("%v was accepted: %v", p, in.Files)
		}
	}
	if _, err := ParseInfo(info(files(list{"a", "b"}, list{"a!"}, list{"a", "c"}, list{"ab"}))); err != nil {
		t.Error(err)
	}
	if runtime.GOOS == "windows" {
		for _, name := range []string{`..\x`, `C:\x`, `\\host\share`, "NUL", "com1.txt", `a\b`} {
			if in, err := ParseInfo(info(dict{"name": name})); err == nil && !filepath.IsLocal(in.Name) {
				t.Errorf("name %q was accepted", name)
			}
		}
	}
	// What would confuse a terminal is replaced.
	in, err := ParseInfo(info(dict{"name": "a\x1b[2Jb\nc\xff\u202etxt.exe"}))
	if err != nil || in.Name != "a_[2Jb_c__txt.exe" {
		t.Errorf("got %q, %v", in.Name, err)
	}
}

func TestParse(t *testing.T) {
	in, _ := ParseInfo(info(nil))
	for _, trackers := range [][][]string{nil, {{"http://a/"}}, {{"http://a/", "udp://b:1"}, {"http://c/"}}} {
		a := &Torrent{Info: in, Trackers: trackers, Comment: "c", CreatedBy: "me", Created: time.Unix(1e9, 0)}
		b, err := Parse(a.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if b.Info.Hash() != in.Hash() || fmt.Sprint(b.Trackers) != fmt.Sprint(a.Trackers) ||
			b.Comment != "c" || b.CreatedBy != "me" || !b.Created.Equal(a.Created) {
			t.Errorf("got %+v, want %+v", b, a)
		}
	}
	b := bencode.Append(nil, dict{"info": dict{}, "nodes": list{}})
	if _, err := Parse(b); err == nil {
		t.Error("no error without info")
	}
	v, _ := bencode.Decode(info(nil))
	b = bencode.Append(nil, dict{"info": v, "nodes": list{list{"::1", 5}, list{"h", 70000}, 3, list{"h", 6}}})
	tor, err := Parse(b)
	if err != nil || fmt.Sprint(tor.Nodes) != "[[::1]:5 h:6]" {
		t.Errorf("nodes are %v, %v", tor.Nodes, err)
	}
}

func TestMagnet(t *testing.T) {
	const hash = "c12fe1c06bba254a9dc9f519b335aa7c1367a88a"
	m, err := ParseMagnet("magnet:?xt=urn:btih:" + hash + "&dn=a+b%20c&tr=http%3A%2F%2Fx%2Fannounce&tr=udp://y:1&x.pe=[::1]:7")
	if err != nil {
		t.Fatal(err)
	}
	if m.Hash.String() != hash || m.Name != "a b c" || len(m.Trackers) != 2 || m.Peers[0] != "[::1]:7" {
		t.Errorf("got %+v", m)
	}
	if again, err := ParseMagnet(m.String()); err != nil || fmt.Sprint(again) != fmt.Sprint(m) {
		t.Errorf("%v became %v, %v", m, again, err)
	}
	// The same hash in base32.
	if m, err := ParseMagnet("magnet:?xt=urn:btih:yex6dqdlxisuvhoj6um3gnnkpqjwpkek"); err != nil || m.Hash.String() != hash {
		t.Errorf("got %v, %v", m, err)
	}
	for _, s := range []string{
		"", "http://x/?xt=urn:btih:" + hash, "magnet:", "magnet:?dn=x", "magnet:?xt=urn:btih:" + hash[1:],
		"magnet:?xt=urn:btih:" + strings.Repeat("0", 32), "magnet:?xt=urn:btih:" + strings.Repeat("x", 40),
		"magnet:?xt=urn:btmh:1220" + strings.Repeat("0", 64),
	} {
		if m, err := ParseMagnet(s); err == nil {
			t.Errorf("%s: got %v", s, m)
		}
	}
}

func TestCreate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "stuff")
	os.MkdirAll(filepath.Join(dir, "sub", "empty"), 0o755)
	var all []byte
	for i, name := range []string{"a", "sub/b", "sub/c", "z"} { // in the order of the torrent
		b := bytes.Repeat([]byte{byte(i + 1)}, []int{30000, 0, 70000, 1}[i])
		all = append(all, b...)
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	in, err := Create(t.Context(), dir, Options{Private: true, PieceLength: 1 << 14})
	if err != nil {
		t.Fatal(err)
	}
	if in.Name != "stuff" || !in.Private || in.Length != 100001 || in.NumPieces() != 7 {
		t.Errorf("got %+v", in)
	}
	want := []File{{"stuff/a", 0, 30000, false}, {"stuff/sub/b", 30000, 0, false},
		{"stuff/sub/c", 30000, 70000, false}, {"stuff/z", 100000, 1, false}}
	if !slices.Equal(in.Files, want) {
		t.Errorf("got %v, want %v", in.Files, want)
	}
	for i := range in.NumPieces() {
		if in.PieceHash(i) != sha1.Sum(all[i<<14:min((i+1)<<14, len(all))]) {
			t.Errorf("wrong hash for piece %d", i)
		}
	}
	in, err = Create(t.Context(), filepath.Join(dir, "a"), Options{})
	if err != nil || in.Name != "a" || in.Length != 30000 || len(in.Files) != 1 {
		t.Errorf("got %+v, %v", in, err)
	}
	for _, l := range []int64{1, 1 << 13, 20000, MaxPieceLength * 2} {
		if _, err := Create(t.Context(), dir, Options{PieceLength: l}); err == nil {
			t.Errorf("piece length %d was accepted", l)
		}
	}
	if _, err := Create(t.Context(), filepath.Join(dir, "sub", "empty"), Options{}); err == nil {
		t.Error("no error for an empty directory")
	}
}

func FuzzParse(f *testing.F) {
	in, _ := ParseInfo(info(files(list{"a", "b"}, list{"c"})))
	f.Add((&Torrent{Info: in, Trackers: [][]string{{"a"}, {"b"}}}).Bytes())
	in, _ = ParseInfo(info(nil))
	f.Add((&Torrent{Info: in}).Bytes())
	f.Fuzz(func(t *testing.T, b []byte) {
		tor, err := Parse(b)
		if err != nil {
			return
		}
		var sum int64
		for _, file := range tor.Info.Files {
			if !file.Pad && !filepath.IsLocal(filepath.FromSlash(file.Path)) {
				t.Fatalf("unsafe path %q", file.Path)
			}
			if file.Offset != sum || file.Length < 0 {
				t.Fatalf("file %+v at %d", file, sum)
			}
			sum += file.Length
		}
		last := tor.Info.NumPieces() - 1
		if n := tor.Info.PieceSize(last); sum != tor.Info.Length || n < 1 || n > tor.Info.PieceLength {
			t.Fatalf("last piece has %d bytes", n)
		}
		if again, err := Parse(tor.Bytes()); err != nil || again.Info.Hash() != tor.Info.Hash() {
			t.Fatalf("cannot read it again: %v", err)
		}
	})
}
