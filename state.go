package piecework

import (
	"os"
	"path/filepath"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/storage"
	"github.com/i-redspector/piecework/internal/wire"
	"github.com/i-redspector/piecework/metainfo"
)

// state is what is kept about a torrent between two runs of the program.
//
// It is in a directory of its own and not next to the download. There, another
// torrent could have a file with the same name and tell us what we have.
type state struct {
	dir   string
	info  []byte
	have  wire.Bits
	files []storage.Stat
	clean bool // nothing was written after this was saved
}

// ours tells whether the files in dir were made by an earlier run.
func (s *state) ours(dir string) bool { return s != nil && s.dir == dir }

// matches tells whether the files are still as they were when the torrent was
// closed. If not, all pieces have to be checked.
func (s *state) matches(dir string, files []storage.Stat, pieces int) bool {
	if !s.ours(dir) || !s.clean || len(files) != len(s.files) || !s.have.Fits(pieces) {
		return false
	}
	for i := range files {
		if files[i] != s.files[i] {
			return false
		}
	}
	return true
}

func (c *Client) statePath(h metainfo.Hash) string {
	return filepath.Join(c.cfg.StateDir, h.String()+".state")
}

// loadState returns the saved state, or nil if there is none that can be used.
func (c *Client) loadState(h metainfo.Hash) *state {
	if c.cfg.StateDir == "" {
		return nil
	}
	b, err := os.ReadFile(c.statePath(h))
	if err != nil {
		return nil
	}
	v, err := bencode.Decode(b)
	if err != nil {
		return nil
	}
	s := &state{dir: v.Get("dir").String(), info: v.Get("info").Raw(), have: v.Get("have").Bytes()}
	n, _ := v.Get("clean").Int()
	s.clean = n == 1
	for f := range v.Get("files").List() {
		size, _ := f.Get("size").Int()
		mtime, _ := f.Get("mtime").Int()
		s.files = append(s.files, storage.Stat{Size: size, Mtime: mtime})
	}
	return s
}

// saveState writes the state. With clean, the data is synced first, and no more
// can be written afterwards.
func (t *Torrent) saveState(have wire.Bits, clean bool) error {
	if t.c.cfg.StateDir == "" {
		return nil
	}
	err := func() error {
		d := bencode.Dict{"dir": t.c.cfg.Dir, "have": []byte(have), "clean": 0}
		info, err := bencode.Decode(t.info.Bytes())
		if err != nil {
			return err
		}
		d["info"] = info
		if clean {
			if err := t.store.Sync(); err != nil {
				return err
			}
			stats, err := t.store.Stat()
			if err != nil {
				return err
			}
			var files bencode.List
			for _, s := range stats {
				files = append(files, bencode.Dict{"size": s.Size, "mtime": s.Mtime})
			}
			d["files"], d["clean"] = files, 1
		}
		return writeFile(t.c.statePath(t.hash), bencode.Append(nil, d))
	}()
	if err != nil {
		t.log.Error("cannot save the state", "err", err)
	}
	return err
}

// writeFile replaces a file at once, so that there is always a whole one.
func writeFile(name string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(name), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if err2 := f.Close(); err == nil {
		err = err2
	}
	if err == nil {
		err = os.Rename(f.Name(), name)
	}
	return err
}
