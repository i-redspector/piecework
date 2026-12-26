package piecework

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"path/filepath"
	"sync"
	"time"

	"github.com/i-redspector/piecework/internal/storage"
	"github.com/i-redspector/piecework/internal/wire"
	"github.com/i-redspector/piecework/metainfo"
)

// Torrent is a download, or a share once it is complete.
type Torrent struct {
	c      *Client
	hash   metainfo.Hash
	log    *slog.Logger
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup // all goroutines but run

	gotInfo chan struct{} // closed when info is there
	done    chan struct{} // closed when all pieces are there
	stopped chan struct{} // closed when nothing is running any more
	kick    chan struct{} // wakes run before the next tick
	saved   bool          // the state on the disk is the last one, only for run

	// mu guards everything below, and the fields of all peers that say so. It is
	// never held during I/O.
	mu       sync.Mutex
	name     string // until info is there
	trackers [][]string
	info     *metainfo.Info
	store    *storage.Store
	have     wire.Bits // nil until the files have been checked
	nhave    int
	left     int64 // bytes in pieces that are missing
	picker   *picker
	active   map[int]*active
	partial  []*active // those with blocks nobody was asked for
	suspects map[int][]suspect
	verify   chan struct{} // holds a token for each running Verify

	peers      map[*peer]bool
	dialing    int
	candidates map[netip.AddrPort]*candidate
	optimistic *peer
	ticks      int
	checked    int // pieces, while the files are being checked

	down, up meter // data of pieces only
	wasted   int64 // bytes that came twice or were wrong
}

var (
	// ErrClosed is the error of torrents that were closed before they were
	// complete.
	ErrClosed = errors.New("torrent is closed")
	errDone   = errors.New("both sides have everything")
)

func newTorrent(c *Client, hash metainfo.Hash) *Torrent {
	t := &Torrent{
		c: c, hash: hash, log: c.log.With("torrent", hash.String()[:8]),
		gotInfo: make(chan struct{}), done: make(chan struct{}), stopped: make(chan struct{}),
		kick: make(chan struct{}, 1), verify: make(chan struct{}, c.verifiers),
		active: map[int]*active{}, suspects: map[int][]suspect{},
		peers: map[*peer]bool{}, candidates: map[netip.AddrPort]*candidate{},
	}
	t.ctx, t.cancel = context.WithCancelCause(context.Background())
	return t
}

// run is the life of a torrent.
func (t *Torrent) run() {
	defer close(t.stopped)
	t.wg.Go(t.discover)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	gotInfo := t.gotInfo
	t.wake()
	for t.ctx.Err() == nil {
		select {
		case <-t.ctx.Done():
		case <-gotInfo:
			gotInfo = nil
			if err := t.open(); err != nil {
				t.fail(err)
			}
		case <-tick.C:
			t.tick()
		case <-t.kick:
		}
		t.dialMore()
		if t.complete() && !t.saved {
			t.saveState(t.have, true)
			t.saved = true
		}
	}

	t.mu.Lock()
	for p := range t.peers {
		p.close(context.Cause(t.ctx))
	}
	t.mu.Unlock()
	t.wg.Wait()
	if t.store != nil {
		if t.have != nil && !t.saved {
			t.saveState(t.have, true)
		}
		t.store.Close()
	}
}

// fail stops the torrent for good.
func (t *Torrent) fail(err error) {
	t.log.Error("torrent failed", "err", err)
	t.cancel(err)
}

// setInfo is called once, with mu held.
func (t *Torrent) setInfo(info *metainfo.Info) {
	t.info, t.name, t.left = info, info.Name, info.Length
	close(t.gotInfo)
}

// open looks at what is already on the disk and prepares the files.
func (t *Torrent) open() error {
	info := t.info
	store, err := storage.Open(t.c.cfg.Dir, info)
	if err != nil {
		return err
	}
	t.mu.Lock()
	t.store = store
	t.mu.Unlock()
	stats, err := store.Stat()
	if err != nil {
		return err
	}
	saved := t.c.loadState(t.hash)
	n := info.NumPieces()
	have := wire.NewBits(n)
	if saved.matches(t.c.cfg.Dir, stats, n) {
		have = saved.have
	} else {
		for i, f := range info.Files {
			// Without a saved state these files are not from here. If the size is
			// different, they are also not from another client.
			if !saved.ours(t.c.cfg.Dir) && !f.Pad && stats[i].Mtime != 0 && stats[i].Size != f.Length {
				return fmt.Errorf("%s is already there and is something else", filepath.Join(t.c.cfg.Dir, f.Path))
			}
		}
		err := store.Check(t.ctx, func(i int, ok bool) {
			t.mu.Lock()
			defer t.mu.Unlock()
			t.checked++
			if ok {
				have.Set(i)
			}
		})
		if err != nil {
			return err
		}
	}

	t.mu.Lock()
	t.picker = newPicker(n)
	for i := range n {
		if have.Has(i) {
			t.nhave++
			t.left -= info.PieceSize(i)
		} else {
			t.picker.add(i)
		}
	}
	t.mu.Unlock()
	if t.nhave < n && t.c.cfg.SeedOnly {
		return fmt.Errorf("only %d of %d pieces are right", t.nhave, n)
	}
	if t.nhave < n {
		// After this, only a check can tell what is in the files, until the
		// torrent is closed properly.
		if err := t.saveState(have, false); err != nil {
			return err
		}
	}
	if err := store.Create(); err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	t.have = have
	t.log.Info("files are ready", "pieces", n, "have", t.nhave)
	for p := range t.peers {
		p.ready(false)
	}
	if t.nhave == n {
		t.finished()
	}
	return nil
}

// finished is called with mu held when the last piece is there.
func (t *Torrent) finished() {
	close(t.done)
	for p := range t.peers {
		p.updateInterest()
		if p.isSeed() {
			p.close(errDone)
		}
	}
	t.wake()
}

func (t *Torrent) complete() bool {
	select {
	case <-t.done:
		return true
	default:
		return false
	}
}

// tick does what has to be done each second.
func (t *Torrent) tick() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ticks++
	t.down.tick()
	t.up.tick()
	now := time.Now()
	for p := range t.peers {
		p.tick(now)
	}
	if t.info == nil {
		t.fetchInfo()
	}
	if t.have == nil {
		return
	}
	if t.ticks%10 == 0 {
		t.rechoke(t.ticks%30 == 0)
	}
	for p := range t.peers {
		t.fill(p)
	}
}

func (t *Torrent) wake() {
	select {
	case t.kick <- struct{}{}:
	default:
	}
}

// Hash returns the info hash.
func (t *Torrent) Hash() metainfo.Hash { return t.hash }

// Info waits until the info dictionary is there. For a torrent file it always is.
func (t *Torrent) Info(ctx context.Context) (*metainfo.Info, error) {
	select {
	case <-t.gotInfo:
		return t.info, nil
	case <-t.ctx.Done():
		return nil, context.Cause(t.ctx)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Wait returns when all pieces are there, or when the torrent has failed or was
// closed.
func (t *Torrent) Wait(ctx context.Context) error {
	select {
	case <-t.done:
		return nil
	case <-t.ctx.Done():
		return context.Cause(t.ctx)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stopped returns a channel that is closed when the torrent has failed or was
// closed. Then Wait has the reason.
func (t *Torrent) Stopped() <-chan struct{} { return t.stopped }

// Close hangs up on all peers and saves the state.
func (t *Torrent) Close() {
	t.cancel(ErrClosed)
	<-t.stopped
	t.c.forget(t)
}

// AddPeer adds the address of a peer that the user knows.
func (t *Torrent) AddPeer(addr netip.AddrPort) {
	t.mu.Lock()
	t.addCandidate(addr)
	t.mu.Unlock()
	t.wake()
}

// Stats is a snapshot of a torrent.
type Stats struct {
	Name       string
	Length     int64 // 0 as long as there is no info dictionary
	Left       int64
	Pieces     int
	Have       int
	Checked    int // pieces checked so far, while Checking
	Checking   bool
	Peers      int
	Seeds      int
	Downloaded int64 // data of pieces, since the start
	Uploaded   int64
	Wasted     int64   // downloaded for nothing
	DownRate   float64 // bytes per second
	UpRate     float64
}

// Stats returns numbers about the torrent.
func (t *Torrent) Stats() Stats {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := Stats{
		Name: t.name, Left: t.left, Have: t.nhave, Checked: t.checked, Peers: len(t.peers),
		Downloaded: t.down.total, Uploaded: t.up.total, Wasted: t.wasted,
		DownRate: t.down.rate, UpRate: t.up.rate,
	}
	if t.info != nil {
		s.Length, s.Pieces = t.info.Length, t.info.NumPieces()
		s.Checking = t.have == nil
	}
	for p := range t.peers {
		if p.isSeed() {
			s.Seeds++
		}
	}
	return s
}

// PeerStats is a snapshot of a peer.
type PeerStats struct {
	Addr       netip.AddrPort
	Client     string
	Have       int // pieces
	Downloaded int64
	Uploaded   int64
	DownRate   float64
	UpRate     float64
	UTP        bool
	Incoming   bool
}

// Peers returns numbers about all peers.
func (t *Torrent) Peers() []PeerStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	var list []PeerStats
	for p := range t.peers {
		list = append(list, PeerStats{
			Addr: p.addr, Client: p.client, Have: p.nhas, UTP: p.utp, Incoming: p.incoming,
			Downloaded: p.down.total, Uploaded: p.up.total, DownRate: p.down.rate, UpRate: p.up.rate,
		})
	}
	return list
}
