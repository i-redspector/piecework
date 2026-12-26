package metainfo

import (
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/i-redspector/piecework/internal/bencode"
)

// Options are for Create. All of them can be left out.
type Options struct {
	PieceLength int64 // a power of two that is at least 16 KiB
	Private     bool
}

// Create hashes a file, or all files in a directory, and returns the info
// dictionary for it.
func Create(ctx context.Context, name string, o Options) (*Info, error) {
	name, err := filepath.Abs(name)
	if err != nil {
		return nil, err
	}
	st, err := os.Stat(name)
	if err != nil {
		return nil, err
	}
	var paths []string
	var list bencode.List
	var total int64
	add := func(p string, size int64) {
		paths = append(paths, p)
		total += size
		var parts bencode.List
		rel, _ := filepath.Rel(name, p)
		for _, s := range strings.Split(filepath.ToSlash(rel), "/") {
			parts = append(parts, s)
		}
		list = append(list, bencode.Dict{"length": size, "path": parts})
	}
	if st.IsDir() {
		// WalkDir goes through the names in order, so the same files always give
		// the same hash.
		err = filepath.WalkDir(name, func(p string, e fs.DirEntry, err error) error {
			if err != nil || !e.Type().IsRegular() {
				return err
			}
			st, err := e.Info()
			if err == nil {
				add(p, st.Size())
			}
			return err
		})
		if err != nil {
			return nil, err
		}
	} else {
		add(name, st.Size())
	}
	if total == 0 {
		return nil, fmt.Errorf("%s: no data", name)
	}
	if o.PieceLength == 0 {
		o.PieceLength = pieceLength(total)
	}
	if l := o.PieceLength; l < 16<<10 || l > MaxPieceLength || bits.OnesCount64(uint64(l)) != 1 {
		return nil, errors.New("piece length must be a power of two from 16 KiB to 256 MiB")
	}
	hashes, err := hashFiles(ctx, paths, total, o.PieceLength)
	if err != nil {
		return nil, err
	}
	d := bencode.Dict{"name": filepath.Base(name), "piece length": o.PieceLength, "pieces": hashes}
	if st.IsDir() {
		d["files"] = list
	} else {
		d["length"] = total
	}
	if o.Private {
		d["private"] = 1
	}
	return ParseInfo(bencode.Append(nil, d))
}

// pieceLength aims at one to two thousand pieces. With more, the torrent file
// gets big, and with fewer, peers wait longer until they have something to share.
func pieceLength(total int64) int64 {
	l := int64(16 << 10)
	for l < 16<<20 && total/l > 2000 {
		l *= 2
	}
	return l
}

func hashFiles(ctx context.Context, paths []string, total, pieceLen int64) ([]byte, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	n := int((total-1)/pieceLen + 1)
	hashes := make([]byte, n*sha1.Size)

	type job struct {
		i   int
		buf []byte
	}
	workers := runtime.GOMAXPROCS(0)
	jobs, free := make(chan job), make(chan []byte, workers+1)
	for range workers + 1 {
		free <- nil
	}
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for j := range jobs {
				sum := sha1.Sum(j.buf)
				copy(hashes[j.i*sha1.Size:], sum[:])
				free <- j.buf
			}
		})
	}
	r := &reader{paths: paths}
	defer r.close()
	var err error
	for i := 0; i < n && err == nil; i++ {
		buf := <-free
		if buf == nil {
			buf = make([]byte, min(pieceLen, total))
		}
		buf = buf[:min(pieceLen, total-int64(i)*pieceLen)]
		if _, err = io.ReadFull(r, buf); err == nil {
			err = context.Cause(ctx)
		}
		if err == nil {
			jobs <- job{i, buf}
		}
	}
	close(jobs)
	wg.Wait()
	if err == nil {
		if n, _ := r.Read(make([]byte, 1)); n > 0 {
			err = errors.New("a file has grown")
		}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		err = errors.New("a file has shrunk")
	}
	return hashes, err
}

// reader reads files one after the other.
type reader struct {
	paths []string
	f     *os.File
}

func (r *reader) Read(b []byte) (int, error) {
	for {
		if r.f == nil {
			if len(r.paths) == 0 {
				return 0, io.EOF
			}
			f, err := os.Open(r.paths[0])
			if err != nil {
				return 0, err
			}
			r.f, r.paths = f, r.paths[1:]
		}
		n, err := r.f.Read(b)
		if n > 0 || err != io.EOF {
			return n, err
		}
		r.close()
	}
}

func (r *reader) close() {
	if r.f != nil {
		r.f.Close()
		r.f = nil
	}
}
