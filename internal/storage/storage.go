// Package storage keeps the data of a torrent in its files.
//
// All files are opened through an os.Root for the directory of the download. The
// names in a torrent are checked before, but only os.Root also sees symbolic
// links that lead somewhere else, and it has no gap between check and use.
package storage

import (
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/i-redspector/piecework/metainfo"
)

// maxOpen is how many files of a torrent stay open.
const maxOpen = 64

// Store gives access to the data of a torrent by offset, as if it was one file.
type Store struct {
	info *metainfo.Info
	root *os.Root

	mu     sync.Mutex
	open   map[int]*handle // by the number of the file
	clock  int
	dirty  bool // something was written since the last Sync
	closed bool
}

type handle struct {
	f        *os.File
	writable bool
	refs     int
	used     int
	stale    bool // no longer in Store.open, closed with the last ref
}

// Open returns a Store for files in dir, which is created if it isn't there. No
// file is touched.
func Open(dir string, info *metainfo.Info) (*Store, error) {
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &Store{info: info, root: root, open: map[int]*handle{}}, nil
}

// Close closes all files.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	for i, h := range s.open {
		s.drop(i, h)
	}
	return s.root.Close()
}

// drop forgets a handle and closes it once nobody uses it.
func (s *Store) drop(i int, h *handle) {
	delete(s.open, i)
	h.stale = true
	if h.refs == 0 {
		h.f.Close()
	}
}

func (s *Store) acquire(i int, write bool) (*handle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fs.ErrClosed
	}
	s.dirty = s.dirty || write
	h := s.open[i]
	if h != nil && write && !h.writable {
		s.drop(i, h)
		h = nil
	}
	if h == nil {
		flag := os.O_RDONLY
		if write {
			flag = os.O_RDWR
		}
		f, err := s.root.OpenFile(filepath.FromSlash(s.info.Files[i].Path), flag, 0)
		if err != nil {
			return nil, err
		}
		if len(s.open) >= maxOpen {
			oldest := -1
			for j, o := range s.open {
				if o.refs == 0 && (oldest < 0 || o.used < s.open[oldest].used) {
					oldest = j
				}
			}
			if oldest >= 0 {
				s.drop(oldest, s.open[oldest])
			}
		}
		h = &handle{f: f, writable: write}
		s.open[i] = h
	}
	s.clock++
	h.used = s.clock
	h.refs++
	return h, nil
}

func (s *Store) release(h *handle) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if h.refs--; h.refs == 0 && h.stale {
		h.f.Close()
	}
}

// each calls do for all parts of files that make up b at offset off.
func (s *Store) each(b []byte, off int64, do func(i int, f *metainfo.File, b []byte, off int64) error) error {
	if off < 0 || off+int64(len(b)) > s.info.Length {
		return errors.New("outside of the torrent")
	}
	files := s.info.Files
	// The first file that ends after off. This skips empty files.
	i := sort.Search(len(files), func(i int) bool { return files[i].Offset+files[i].Length > off })
	for ; len(b) > 0; i++ {
		f := &files[i]
		n := min(int64(len(b)), f.Offset+f.Length-off)
		if n == 0 {
			continue
		}
		if err := do(i, f, b[:n], off-f.Offset); err != nil {
			return err
		}
		b, off = b[n:], off+n
	}
	return nil
}

// ReadAt fills b with the data at off.
func (s *Store) ReadAt(b []byte, off int64) error {
	return s.each(b, off, func(i int, f *metainfo.File, b []byte, off int64) error {
		if f.Pad {
			clear(b)
			return nil
		}
		h, err := s.acquire(i, false)
		if err != nil {
			return err
		}
		defer s.release(h)
		if n, err := h.f.ReadAt(b, off); n < len(b) {
			return fmt.Errorf("read %s: %w", f.Path, err)
		}
		return nil
	})
}

// WriteAt writes b at off. The files must have been created.
func (s *Store) WriteAt(b []byte, off int64) error {
	return s.each(b, off, func(i int, f *metainfo.File, b []byte, off int64) error {
		if f.Pad {
			return nil
		}
		h, err := s.acquire(i, true)
		if err != nil {
			return err
		}
		defer s.release(h)
		_, err = h.f.WriteAt(b, off)
		return err
	})
}

// Stat is what the state of a file is compared by.
type Stat struct {
	Size  int64
	Mtime int64 // in nanoseconds, 0 if there is no file
}

// Stat returns the size and time of all files. It fails if there is something
// else in the place of a file.
func (s *Store) Stat() ([]Stat, error) {
	stats := make([]Stat, len(s.info.Files))
	for i, f := range s.info.Files {
		if f.Pad {
			continue
		}
		st, err := s.root.Stat(filepath.FromSlash(f.Path))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !st.Mode().IsRegular() {
			return nil, fmt.Errorf("%s is no regular file", filepath.Join(s.root.Name(), f.Path))
		}
		stats[i] = Stat{st.Size(), st.ModTime().UnixNano()}
	}
	return stats, nil
}

// Create makes all files that are missing, with their full size. File systems
// mostly only use space for what is written later.
func (s *Store) Create() error {
	for _, f := range s.info.Files {
		if f.Pad {
			continue
		}
		name := filepath.FromSlash(f.Path)
		if dir := path.Dir(f.Path); dir != "." {
			if err := s.root.MkdirAll(filepath.FromSlash(dir), 0o777); err != nil {
				return err
			}
		}
		if st, err := s.root.Stat(name); err == nil && st.Mode().IsRegular() && st.Size() == f.Length {
			continue
		}
		file, err := s.root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o666)
		if err != nil {
			return err
		}
		err = file.Truncate(f.Length)
		if err2 := file.Close(); err == nil {
			err = err2
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Sync makes sure that everything written so far is on the disk, and that Stat
// shows its final time.
func (s *Store) Sync() error {
	s.mu.Lock()
	dirty := s.dirty
	s.mu.Unlock()
	if !dirty {
		return nil // so files that can only be read are no problem
	}
	for i, f := range s.info.Files {
		if f.Pad || f.Length == 0 {
			continue
		}
		// Files that were closed in the meantime may also have data in memory
		// only, so all are synced. Without such data it takes no time.
		h, err := s.acquire(i, true)
		if err != nil {
			return err
		}
		err = h.f.Sync()
		s.release(h)
		if err != nil {
			return err
		}
	}
	// Windows may set the time of a file only when it is closed.
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dirty = false
	for i, h := range s.open {
		s.drop(i, h)
	}
	return nil
}

var buffers = sync.Pool{New: func() any { return new([256 << 10]byte) }}

// Verify tells whether piece i has the right data.
func (s *Store) Verify(i int) (bool, error) {
	buf := buffers.Get().(*[256 << 10]byte)
	defer buffers.Put(buf)
	h := sha1.New()
	off := int64(i) * s.info.PieceLength
	for left := s.info.PieceSize(i); left > 0; {
		b := buf[:min(left, int64(len(buf)))]
		if err := s.ReadAt(b, off); err != nil {
			return false, err
		}
		h.Write(b)
		off += int64(len(b))
		left -= int64(len(b))
	}
	return metainfo.Hash(h.Sum(nil)) == s.info.PieceHash(i), nil
}

// Check verifies all pieces and calls result for each, from several goroutines.
// Files that are missing or too short just have no good pieces.
func (s *Store) Check(ctx context.Context, result func(i int, ok bool)) error {
	stats, err := s.Stat()
	if err != nil {
		return err
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= s.info.NumPieces() {
					return
				}
				ok := s.present(i, stats)
				if ok {
					ok, _ = s.Verify(i)
				}
				result(i, ok)
			}
		})
	}
	wg.Wait()
	return ctx.Err()
}

// present tells whether the files are long enough to have piece i.
func (s *Store) present(i int, stats []Stat) bool {
	off, end := int64(i)*s.info.PieceLength, int64(i)*s.info.PieceLength+s.info.PieceSize(i)
	files := s.info.Files
	j := sort.Search(len(files), func(j int) bool { return files[j].Offset+files[j].Length > off })
	for ; j < len(files) && files[j].Offset < end; j++ {
		f := &files[j]
		if !f.Pad && f.Length > 0 && stats[j].Size < min(end-f.Offset, f.Length) {
			return false
		}
	}
	return true
}
