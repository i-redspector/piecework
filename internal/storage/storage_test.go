package storage

import (
	"bytes"
	"crypto/sha1"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/metainfo"
)

// torrent makes a torrent from random data in files with the given sizes.
// Negative sizes are for padding.
func torrent(t *testing.T, pieceLen int, sizes ...int) (*metainfo.Info, []byte) {
	var files bencode.List
	var data []byte
	rnd := rand.NewChaCha8([32]byte{1})
	for i, n := range sizes {
		f := bencode.Dict{"length": max(n, -n), "path": bencode.List{fmt.Sprint("dir", i%3), fmt.Sprint(i)}}
		b := make([]byte, max(n, -n))
		if n < 0 {
			f["attr"] = "p"
		} else {
			rnd.Read(b)
		}
		data = append(data, b...)
		files = append(files, f)
	}
	var hashes []byte
	for p := range slices.Chunk(data, pieceLen) {
		sum := sha1.Sum(p)
		hashes = append(hashes, sum[:]...)
	}
	info, err := metainfo.ParseInfo(bencode.Append(nil, bencode.Dict{
		"name": "t", "piece length": pieceLen, "files": files, "pieces": hashes}))
	if err != nil {
		t.Fatal(err)
	}
	return info, data
}

func check(t *testing.T, s *Store) []int {
	t.Helper()
	var mu sync.Mutex
	var good []int
	err := s.Check(t.Context(), func(i int, ok bool) {
		mu.Lock()
		defer mu.Unlock()
		if ok {
			good = append(good, i)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(good)
	return good
}

func TestStore(t *testing.T) {
	sizes := []int{0, 100, 0, 1, 27, -72, 500, 0, 0, 3, 1000, 0}
	for range 100 { // more than may be open
		sizes = append(sizes, 7)
	}
	info, data := torrent(t, 100, sizes...)
	dir := filepath.Join(t.TempDir(), "new")
	s, err := Open(dir, info)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if good := check(t, s); len(good) > 0 {
		t.Error("good pieces without files:", good)
	}
	if err := s.Create(); err != nil {
		t.Fatal(err)
	}
	// Parts of random length in random order, from several goroutines.
	var parts [][2]int
	for i := 0; i < len(data); {
		n := min(1+rand.IntN(300), len(data)-i)
		parts = append(parts, [2]int{i, i + n})
		i += n
	}
	rand.Shuffle(len(parts), func(i, j int) { parts[i], parts[j] = parts[j], parts[i] })
	var wg sync.WaitGroup
	for _, p := range parts {
		wg.Go(func() {
			if err := s.WriteAt(data[p[0]:p[1]], int64(p[0])); err != nil {
				t.Error(err)
			}
			b := make([]byte, p[1]-p[0])
			if err := s.ReadAt(b, int64(p[0])); err != nil || !bytes.Equal(b, data[p[0]:p[1]]) {
				t.Error("read something else", err)
			}
		})
	}
	wg.Wait()
	if len(s.open) > maxOpen+len(parts) {
		t.Error(len(s.open), "files are open")
	}
	if err := s.Sync(); err != nil {
		t.Error(err)
	}
	if n := len(check(t, s)); n != info.NumPieces() {
		t.Errorf("%d of %d pieces are good", n, info.NumPieces())
	}
	for _, f := range info.Files {
		b, err := os.ReadFile(filepath.Join(dir, f.Path))
		if f.Pad {
			continue
		}
		if err != nil || !bytes.Equal(b, data[f.Offset:f.Offset+f.Length]) {
			t.Errorf("%s has wrong data, %v", f.Path, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "t", "dir2", "5")); err == nil {
		t.Error("padding is on the disk")
	}

	// One wrong byte, one short file and one missing.
	s.WriteAt([]byte{data[250] + 1}, 250)
	os.Truncate(filepath.Join(dir, "t", "dir1", "10"), 500) // bytes 703 to 1703, now to 1203
	os.Remove(filepath.Join(dir, "t", "dir1", "1"))         // bytes 0 to 100
	s.Close()
	if s, err = Open(dir, info); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	want := []int{1, 3, 4, 5, 6, 7, 8, 9, 10, 11}
	for i := 18; i < info.NumPieces(); i++ {
		want = append(want, i)
	}
	if runtime.GOOS == "windows" {
		return // files that are open cannot be removed
	}
	if good := check(t, s); !slices.Equal(good, want) {
		t.Errorf("good are %v, want %v", good, want)
	}
	for _, off := range []int64{-1, info.Length - 9, 1 << 62} {
		if s.ReadAt(make([]byte, 10), off) == nil || s.WriteAt(make([]byte, 10), off) == nil {
			t.Error("no error at", off)
		}
	}
}

// A symbolic link in the directory must not lead a download out of it.
func TestSymlink(t *testing.T) {
	info, data := torrent(t, 100, 50, 50)
	outside := t.TempDir()
	victim := filepath.Join(outside, "0")
	if err := os.WriteFile(victim, bytes.Repeat([]byte("x"), 50), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, link := range []string{"t", filepath.Join("t", "dir0"), filepath.Join("t", "dir0", "0")} {
		dir := t.TempDir()
		os.MkdirAll(filepath.Dir(filepath.Join(dir, link)), 0o755)
		target := outside
		if filepath.Base(link) == "0" {
			target = victim
		}
		if err := os.Symlink(target, filepath.Join(dir, link)); err != nil {
			t.Skip(err)
		}
		s, err := Open(dir, info)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Create(); err == nil {
			t.Errorf("%s: files were created", link)
		}
		if err := s.WriteAt(data, 0); err == nil {
			t.Errorf("%s: data was written", link)
		}
		s.Close()
	}
	if b, _ := os.ReadFile(victim); !bytes.Equal(b, bytes.Repeat([]byte("x"), 50)) {
		t.Error("file outside has changed")
	}
	if l, _ := os.ReadDir(outside); len(l) != 1 {
		t.Error("new files outside:", l)
	}
}
