// Package metainfo reads and makes torrent files and magnet links.
package metainfo

import (
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/i-redspector/piecework/internal/bencode"
)

const (
	// MaxLength is the most data a torrent can describe. It is far more than
	// anyone shares, and sums of offsets below it cannot overflow.
	MaxLength = 1 << 50
	// MaxPieceLength is the longest piece. A piece can only be checked as a
	// whole, so long ones make it cheap to waste someone's time.
	MaxPieceLength = 1 << 28
)

// Hash is an SHA-1 hash. The one of the info dictionary identifies a torrent.
type Hash [20]byte

func (h Hash) String() string { return hex.EncodeToString(h[:]) }

// ParseHash reads the 40 hexadecimal digits that String writes.
func ParseHash(s string) (h Hash, err error) {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(h) {
		return h, fmt.Errorf("%q is no info hash", s)
	}
	return Hash(b), nil
}

// Torrent is the content of a torrent file.
type Torrent struct {
	Info *Info
	// Trackers has the addresses in tiers. Those of the next tier are only used
	// if none of the previous one answers.
	Trackers  [][]string
	Nodes     []string // nodes of the DHT, as host:port
	Comment   string
	CreatedBy string
	Created   time.Time
}

// Info describes the shared files.
type Info struct {
	Name        string
	Files       []File
	Length      int64 // of all files together
	PieceLength int64
	Private     bool // peers may come from the trackers only

	hashes []byte
	hash   Hash
	raw    []byte
}

// File is one of the files. All files in the order of the torrent make up the
// data that is cut into pieces.
type File struct {
	Path   string // with slashes, starts with the name of the torrent
	Offset int64  // of its first byte in the data of the torrent
	Length int64
	Pad    bool // only zeros that move the next file to the start of a piece
}

// Hash returns the info hash.
func (in *Info) Hash() Hash { return in.hash }

// Bytes returns the encoded info dictionary.
func (in *Info) Bytes() []byte { return in.raw }

// NumPieces returns how many pieces there are.
func (in *Info) NumPieces() int { return len(in.hashes) / sha1.Size }

// PieceHash returns the hash of piece i.
func (in *Info) PieceHash(i int) Hash { return Hash(in.hashes[i*sha1.Size:]) }

// PieceSize returns the length of piece i. Only the last one can be shorter than
// PieceLength.
func (in *Info) PieceSize(i int) int64 {
	return min(in.PieceLength, in.Length-int64(i)*in.PieceLength)
}

// Parse reads a torrent file.
func Parse(b []byte) (*Torrent, error) {
	v, err := bencode.Decode(b)
	if err != nil {
		return nil, err
	}
	if !v.IsDict() {
		return nil, errors.New("not a torrent file")
	}
	t := &Torrent{Comment: v.Get("comment").String(), CreatedBy: v.Get("created by").String()}
	if t.Info, err = ParseInfo(v.Get("info").Raw()); err != nil {
		return nil, err
	}
	if n, ok := v.Get("creation date").Int(); ok && n > 0 && n < 1<<40 {
		t.Created = time.Unix(n, 0)
	}
	for tier := range v.Get("announce-list").List() {
		var urls []string
		for u := range tier.List() {
			if s := strings.TrimSpace(u.String()); s != "" {
				urls = append(urls, s)
			}
		}
		if len(urls) > 0 {
			t.Trackers = append(t.Trackers, urls)
		}
	}
	if u := v.Get("announce").String(); u != "" && len(t.Trackers) == 0 {
		t.Trackers = [][]string{{u}}
	}
	for node := range v.Get("nodes").List() {
		host, port := "", int64(0)
		for e := range node.List() {
			if n, ok := e.Int(); ok {
				port = n
			} else {
				host = e.String()
			}
		}
		if host != "" && port > 0 && port < 1<<16 {
			t.Nodes = append(t.Nodes, net.JoinHostPort(host, strconv.FormatInt(port, 10)))
		}
	}
	return t, nil
}

// Bytes returns the torrent file.
func (t *Torrent) Bytes() []byte {
	d := bencode.Dict{"info": raw(t.Info.raw)}
	if len(t.Trackers) > 0 {
		d["announce"] = t.Trackers[0][0]
	}
	if len(t.Trackers) > 1 || len(t.Trackers) == 1 && len(t.Trackers[0]) > 1 {
		var list bencode.List
		for _, tier := range t.Trackers {
			var urls bencode.List
			for _, u := range tier {
				urls = append(urls, u)
			}
			list = append(list, urls)
		}
		d["announce-list"] = list
	}
	if t.Comment != "" {
		d["comment"] = t.Comment
	}
	if t.CreatedBy != "" {
		d["created by"] = t.CreatedBy
	}
	if !t.Created.IsZero() {
		d["creation date"] = t.Created.Unix()
	}
	return bencode.Append(nil, d)
}

func raw(b []byte) bencode.Value {
	v, err := bencode.Decode(b)
	if err != nil {
		panic(err) // was read or made by this package
	}
	return v
}

// ParseInfo reads an info dictionary. Everything in it can come from a stranger,
// so what it returns is checked: the sizes fit together, and no path leaves the
// directory of the download.
func ParseInfo(b []byte) (*Info, error) {
	v, err := bencode.Decode(b)
	if err != nil {
		return nil, fmt.Errorf("info dictionary: %w", err)
	}
	if !v.IsDict() {
		return nil, errors.New("no info dictionary")
	}
	in := &Info{hash: sha1.Sum(b), raw: b, hashes: v.Get("pieces").Bytes()}
	if n, ok := v.Get("meta version").Int(); ok && n != 1 && len(in.hashes) == 0 {
		return nil, errors.New("only for version 2 of BitTorrent, which is not supported")
	}
	if in.Name, err = component(first(v, "name.utf-8", "name")); err != nil {
		return nil, fmt.Errorf("name of the torrent: %w", err)
	}
	if n, _ := v.Get("private").Int(); n == 1 {
		in.Private = true
	}
	var ok bool
	if in.PieceLength, ok = v.Get("piece length").Int(); !ok || in.PieceLength < 1 || in.PieceLength > MaxPieceLength {
		return nil, errors.New("bad piece length")
	}
	if files := v.Get("files"); files.Exists() {
		for f := range files.List() {
			if err := in.addFile(f); err != nil {
				return nil, fmt.Errorf("file %d: %w", len(in.Files)+1, err)
			}
		}
	} else {
		n, ok := v.Get("length").Int()
		if !ok || n < 0 || n > MaxLength {
			return nil, errors.New("bad length")
		}
		in.Files = []File{{Path: in.Name, Length: n}}
		in.Length = n
	}
	if in.Length == 0 {
		return nil, errors.New("torrent without data")
	}
	if want := (in.Length-1)/in.PieceLength + 1; int64(len(in.hashes)) != want*sha1.Size {
		return nil, fmt.Errorf("%d bytes of hashes for %d pieces", len(in.hashes), want)
	}
	return in, in.checkPaths()
}

func (in *Info) addFile(v bencode.Value) error {
	attr := v.Get("attr").String()
	f := File{Offset: in.Length, Pad: strings.Contains(attr, "p")}
	n, ok := v.Get("length").Int()
	if strings.Contains(attr, "l") {
		if n != 0 {
			return errors.New("symbolic link with data")
		}
		return nil // links are not made, they could lead anywhere
	}
	if !ok || n < 0 || n > MaxLength-in.Length {
		return errors.New("bad length")
	}
	f.Length = n
	if !f.Pad {
		parts := []string{in.Name}
		for p := range first(v, "path.utf-8", "path").List() {
			c, err := component(p)
			if err != nil {
				return err
			}
			parts = append(parts, c)
		}
		if len(parts) == 1 {
			return errors.New("no path")
		}
		f.Path = path.Join(parts...)
	}
	in.Length += f.Length
	in.Files = append(in.Files, f)
	return nil
}

func first(v bencode.Value, keys ...string) bencode.Value {
	for _, k := range keys {
		if e := v.Get(k); e.Exists() {
			return e
		}
	}
	return bencode.Value{}
}

// component checks one part of a path. Strange but harmless characters are
// replaced, and everything that could lead somewhere else is an error.
func component(v bencode.Value) (string, error) {
	s := v.String()
	if s == "" || s == "." || s == ".." || strings.ContainsAny(s, "/\x00") {
		return "", fmt.Errorf("unsafe path %q", s)
	}
	if len(s) > 255 {
		return "", fmt.Errorf("name with %d bytes is too long", len(s))
	}
	s = strings.Map(func(r rune) rune {
		if r == utf8.RuneError || unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) {
			return '_'
		}
		if runtime.GOOS == "windows" && strings.ContainsRune(`<>:"|?*`, r) {
			return '_'
		}
		return r
	}, s)
	// On Windows, this is about backslashes and names like NUL.
	if !filepath.IsLocal(s) || filepath.Base(s) != s {
		return "", fmt.Errorf("unsafe path %q", s)
	}
	return s, nil
}

// checkPaths finds files with the same path, or one that would have to be a
// directory at the same time.
func (in *Info) checkPaths() error {
	fold := func(s string) string { return s }
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		fold = strings.ToLower
	}
	paths := make([]string, 0, len(in.Files))
	for _, f := range in.Files {
		if !f.Pad {
			// With 0 in place of the slash, a directory is sorted right before
			// what is in it.
			paths = append(paths, strings.ReplaceAll(fold(f.Path), "/", "\x00"))
		}
	}
	slices.Sort(paths)
	for i := 1; i < len(paths); i++ {
		if rest, ok := strings.CutPrefix(paths[i], paths[i-1]); ok && (rest == "" || rest[0] == 0) {
			return fmt.Errorf("path %q is there twice", strings.ReplaceAll(paths[i-1], "\x00", "/"))
		}
	}
	return nil
}
