package piecework

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/i-redspector/piecework/internal/bencode"
	"github.com/i-redspector/piecework/internal/netaddr"
	"github.com/i-redspector/piecework/internal/wire"
)

const (
	minDepth     = 4
	maxUploads   = 2 * maxDepth // requests that wait for an answer
	maxOut       = 1 << 20      // bytes of messages that wait to be sent
	maxEarly     = 1 << 20      // bytes of messages that wait for the info
	keepAlive    = 100 * time.Second
	readTimeout  = 150 * time.Second // others send something every two minutes
	writeTimeout = 60 * time.Second
	snubTime     = 30 * time.Second // without a block that was requested
	uselessTime  = 3 * time.Minute  // without interest on both sides

	// batch is how many blocks are read and sent at once.
	batch = 8
)

// The numbers under which others can send us extended messages.
const (
	extMetadata = 1
	extPEX      = 2
)

var (
	errJunk    = errors.New("sends what nobody asked for")
	errSlow    = errors.New("does not read its messages")
	errSnub    = errors.New("does not send what it was asked for")
	errUseless = errors.New("nothing to exchange")
	errBanned  = errors.New("banned")
	errFull    = errors.New("too many peers")
	errSelf    = errors.New("connected to itself")
	errTwice   = errors.New("already connected")
)

// peer is a connection to another client after the handshake.
//
// Two goroutines belong to it: one reads messages and acts on them, and one sends
// what has gathered in out and uploads.
type peer struct {
	t        *Torrent
	conn     net.Conn
	addr     netip.AddrPort
	id       [20]byte
	incoming bool
	utp      bool
	fast     bool // BEP 6
	ext      bool // BEP 10
	since    time.Time
	wakeup   chan struct{} // tells the writer that there is something to do

	// Guarded by Torrent.mu:
	closed bool
	reason error
	listen netip.AddrPort // where it can be reached, if that is known
	client string
	early  []wire.Message // messages that need the info
	nearly int            // bytes in early

	has      wire.Bits // nil until the torrent is ready
	nhas     int
	gotField bool // Bitfield, HaveAll or HaveNone has come
	counted  bool // its pieces are in the numbers of the picker
	wanted   int  // pieces it has and we don't

	amChoking, amInterested     bool
	peerChoking, peerInterested bool

	// requests has the blocks it was asked for. True means that it takes too
	// long, so that others were asked as well, or that it was canceled.
	requests map[wire.Block]bool
	depth    int // how many requests should be on the way
	maxDepth int
	growing  bool // depth is still going up with each block
	snubbed  bool
	hold     time.Time // no requests before this time
	progress time.Time // when the last block came or the first was requested
	rejects  int       // since the last block
	unasked  int
	allowed  map[int]bool // pieces it sends although it is choking us

	uploads  []wire.Block
	out      []byte
	idle     time.Time // when one side was last interested
	age      int       // in seconds
	down, up meter

	metaID   byte // its number for ut_metadata, 0 if it doesn't have that
	metaSize int
	meta     *metaFetch
	noMeta   time.Time // it could not send the info at this time
	metaSent int
	pexID    byte
	pexSent  map[netip.AddrPort]bool
	pexTime  time.Time
	pexNext  time.Time // the next message from it is accepted from this time on
}

// handshakeTime is how long a new connection may take to say what it wants.
const handshakeTime = 15 * time.Second

func (t *Torrent) handshake() *wire.Handshake {
	return &wire.Handshake{Extended: true, Fast: true, DHT: t.c.dht != nil, InfoHash: t.hash, PeerID: t.c.id}
}

// serve runs a connection until it ends. The handshake is done.
func (t *Torrent) serve(conn net.Conn, addr netip.AddrPort, h *wire.Handshake, incoming, utp bool) error {
	p := &peer{
		t: t, conn: conn, addr: addr, id: h.PeerID, incoming: incoming, utp: utp, fast: h.Fast, ext: h.Extended,
		wakeup: make(chan struct{}, 1), client: clientName(h.PeerID), since: time.Now(), idle: time.Now(),
		amChoking: true, peerChoking: true, requests: map[wire.Block]bool{}, allowed: map[int]bool{},
		depth: minDepth, maxDepth: 250, growing: true,
	}
	if !incoming {
		p.listen = addr
	}
	defer conn.Close()
	t.mu.Lock()
	if err := t.admit(p); err != nil {
		t.mu.Unlock()
		return err
	}
	t.wg.Add(1) // under mu and before the end of ctx, so run waits for it
	defer t.wg.Done()
	t.peers[p] = true
	if t.have != nil {
		p.ready(true)
	} else if p.fast {
		p.send(&wire.Message{ID: wire.HaveNone})
	}
	if p.ext {
		p.sendExtHandshake()
	}
	if h.DHT && t.c.dht != nil {
		p.send(&wire.Message{ID: wire.Port, Index: uint32(t.c.port)})
	}
	t.mu.Unlock()

	writer := make(chan struct{})
	go func() {
		defer close(writer)
		p.write()
	}()
	err := p.read()
	t.mu.Lock()
	p.close(err)
	t.remove(p)
	if c := t.candidates[p.listen]; c != nil {
		c.seed = p.isSeed()
	}
	t.mu.Unlock()
	<-writer
	return p.reason
}

// admit decides whether a new connection can stay.
func (t *Torrent) admit(p *peer) error {
	if p.id == t.c.id {
		return errSelf
	}
	if t.ctx.Err() != nil {
		return ErrClosed
	}
	if t.c.banned(p.addr.Addr()) {
		return errBanned
	}
	same := 0
	for q := range t.peers {
		if q.closed {
			continue
		}
		if q.addr.Addr() == p.addr.Addr() {
			same++
			if q.id == p.id {
				// Both sides may have connected to each other at the same time.
				// Both must keep the same connection, so it is the one from the
				// side with the larger ID.
				if q.incoming != p.incoming && p.incoming == (string(p.id[:]) > string(t.c.id[:])) {
					q.close(errTwice)
					continue
				}
				return errTwice
			}
		}
	}
	if len(t.peers) >= t.c.cfg.MaxPeers || same >= maxPerAddr && netaddr.Global(p.addr.Addr()) {
		return errFull
	}
	return nil
}

// maxPerAddr is how many peers can have the same address on the internet. Some
// share one behind a router, but one computer should not take all places.
const maxPerAddr = 4

// remove cleans up behind a peer that is gone.
func (t *Torrent) remove(p *peer) {
	delete(t.peers, p)
	for b, released := range p.requests {
		if !released {
			t.release(p, b)
		}
	}
	clear(p.requests)
	if p.counted {
		p.eachPiece(t.picker.dec)
		p.counted = false
	}
	if t.optimistic == p {
		t.optimistic = nil
	}
	if !p.amChoking && t.have != nil {
		t.rechoke(false)
	}
	for q := range t.peers {
		t.fill(q)
	}
	t.wake()
}

// close hangs up. The goroutine that reads does the rest.
func (p *peer) close(err error) {
	if p.closed {
		return
	}
	p.closed, p.reason = true, err
	p.conn.Close()
	p.wakeWriter()
	p.t.log.Debug("peer is gone", "addr", p.addr, "client", p.client, "reason", err)
}

func (p *peer) wakeWriter() {
	select {
	case p.wakeup <- struct{}{}:
	default:
	}
}

// send puts a message in the queue.
func (p *peer) send(m *wire.Message) {
	if p.closed {
		return
	}
	if len(p.out)+len(m.Data) > maxOut {
		p.close(errSlow)
		return
	}
	p.out = m.Append(p.out)
	p.wakeWriter()
}

// ready is called when the files are ready, or for a new peer if they already
// are. Then fresh is set.
func (p *peer) ready(fresh bool) {
	t := p.t
	n := t.info.NumPieces()
	p.has = wire.NewBits(n)
	switch {
	case !fresh:
		// Only the first message can be a bit field, so it is too late for one.
		for i := range n {
			if t.have.Has(i) {
				p.send(&wire.Message{ID: wire.Have, Index: uint32(i)})
			}
		}
	case p.fast && t.nhave == n:
		p.send(&wire.Message{ID: wire.HaveAll})
	case p.fast && t.nhave == 0:
		p.send(&wire.Message{ID: wire.HaveNone})
	case t.nhave > 0:
		p.send(&wire.Message{ID: wire.Bitfield, Data: t.have})
	}
	early := p.early
	p.early = nil
	for i := range early {
		if err := p.handle(&early[i]); err != nil {
			p.close(err)
			return
		}
	}
}

func (p *peer) read() error {
	t := p.t
	r := wire.NewReader(p.conn, 1<<20)
	var m wire.Message
	for {
		p.conn.SetReadDeadline(time.Now().Add(readTimeout))
		if err := r.Read(&m); err != nil {
			return err
		}
		if m.ID == wire.Piece {
			t.receive(p, &m)
			m.Release()
			t.c.down.wait(t.ctx, wire.BlockSize)
			continue
		}
		t.mu.Lock()
		err := p.handle(&m)
		t.mu.Unlock()
		if err != nil {
			return err
		}
	}
}

func violation(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{wire.ErrProtocol}, args...)...)
}

// handle acts on a message, with Torrent.mu held.
func (p *peer) handle(m *wire.Message) error {
	t := p.t
	if m.ID >= wire.Suggest && m.ID <= wire.AllowedFast && !p.fast {
		return violation("message %d without the fast extension", m.ID)
	}
	n := 0
	if t.have != nil {
		n = t.info.NumPieces()
	}
	switch m.ID {
	case wire.Have, wire.Bitfield, wire.HaveAll, wire.HaveNone, wire.AllowedFast, wire.Suggest:
		if t.have == nil {
			p.early = append(p.early, *m)
			if p.nearly += 64 + len(m.Data); p.nearly > maxEarly {
				return errJunk
			}
			return nil
		}
	case wire.Request, wire.Cancel, wire.Reject:
		if t.have == nil {
			return violation("message %d without pieces", m.ID)
		}
		size := int64(0)
		if int64(m.Index) < int64(n) {
			size = t.info.PieceSize(int(m.Index))
		}
		if m.Length == 0 || m.Length > wire.BlockSize || int64(m.Begin)+int64(m.Length) > size {
			return violation("request for %d bytes at %d in piece %d", m.Length, m.Begin, m.Index)
		}
	}

	switch m.ID {
	case wire.Choke:
		p.peerChoking = true
		if !p.fast {
			// With the fast extension, each request gets an answer. Without it,
			// they are all forgotten.
			for b, released := range p.requests {
				if !released {
					t.release(p, b)
				}
			}
			clear(p.requests)
			t.fillOthers(p)
		}
	case wire.Unchoke:
		p.peerChoking = false
		t.fill(p)
	case wire.Interested:
		p.peerInterested = true
		if t.have != nil && p.amChoking && t.unchoked() < t.c.cfg.UploadSlots {
			p.choke(false)
		}
	case wire.NotInterested:
		p.peerInterested = false
		if !p.amChoking {
			p.choke(true)
			t.rechoke(false)
		}

	case wire.Have:
		if int64(m.Index) >= int64(n) {
			return violation("has piece %d of %d", m.Index, n)
		}
		p.gotPiece(int(m.Index))
		t.fill(p)
	case wire.Bitfield, wire.HaveAll, wire.HaveNone:
		if m.ID == wire.Bitfield && !wire.Bits(m.Data).Fits(n) {
			return violation("bit field with %d bytes for %d pieces", len(m.Data), n)
		}
		if p.gotField || p.nhas > 0 {
			// This should only be the first message, but aria2 sends another bit
			// field in place of many Have messages.
			for i := range n {
				if m.ID == wire.HaveAll || m.ID == wire.Bitfield && wire.Bits(m.Data).Has(i) {
					p.gotPiece(i)
				}
			}
			t.fill(p)
			break
		}
		p.gotField = true
		switch m.ID {
		case wire.Bitfield:
			p.has = m.Data
			p.nhas = p.has.Count()
		case wire.HaveAll:
			for i := range n {
				p.has.Set(i)
			}
			p.nhas = n
		}
		// Peers with all pieces are not counted, because they don't change
		// which piece is rare.
		p.counted = p.nhas < n
		if p.counted {
			p.eachPiece(t.picker.inc)
		}
		p.eachPiece(func(i int) {
			if !t.have.Has(i) {
				p.wanted++
			}
		})
		p.updateInterest()
	case wire.AllowedFast:
		if int64(m.Index) < int64(n) && len(p.allowed) < 100 {
			p.allowed[int(m.Index)] = true
			t.fill(p)
		}

	case wire.Request:
		p.request(m.Block())
	case wire.Cancel:
		if i := slices.Index(p.uploads, m.Block()); i >= 0 {
			p.uploads = slices.Delete(p.uploads, i, i+1)
			p.reject(m.Block())
		}
	case wire.Reject:
		b := m.Block()
		released, asked := p.requests[b]
		if !asked {
			break
		}
		delete(p.requests, b)
		if !released {
			t.release(p, b)
			delete(p.allowed, int(b.Index))
			if p.rejects++; p.rejects > 50 && !p.peerChoking {
				// It says no to everything. Asking again at once would only
				// keep both sides busy.
				p.hold = time.Now().Add(10 * time.Second)
			}
			t.fillOthers(p)
		}
		t.fill(p)

	case wire.Port:
		if t.c.dht != nil && m.Index > 0 && !t.private() {
			t.c.dht.AddNode(t.c.ctx, netip.AddrPortFrom(p.addr.Addr(), uint16(m.Index)))
		}
	case wire.Extended:
		return p.extended(m)
	}
	return nil
}

func (t *Torrent) private() bool { return t.info != nil && t.info.Private }

// fillOthers gives blocks that p won't send to the other peers.
func (t *Torrent) fillOthers(p *peer) {
	for q := range t.peers {
		if q != p {
			t.fill(q)
		}
	}
}

func (p *peer) eachPiece(do func(i int)) {
	for i := range p.t.info.NumPieces() {
		if p.has.Has(i) {
			do(i)
		}
	}
}

func (p *peer) isSeed() bool { return p.has != nil && p.nhas == p.t.info.NumPieces() }

func (p *peer) gotPiece(i int) {
	if p.has.Has(i) {
		return
	}
	p.has.Set(i)
	p.nhas++
	if p.nhas == 1 && !p.gotField {
		p.counted = true
	}
	if p.counted {
		p.t.picker.inc(i)
	}
	if !p.t.have.Has(i) {
		p.wanted++
	}
	p.updateInterest()
}

// updateInterest tells the peer whether it has something for us.
func (p *peer) updateInterest() {
	want := p.wanted > 0
	if want != p.amInterested {
		p.amInterested = want
		if want {
			p.send(&wire.Message{ID: wire.Interested})
		} else {
			p.send(&wire.Message{ID: wire.NotInterested})
		}
	}
	if p.isSeed() && p.t.nhave == p.nhas {
		p.close(errDone)
	}
}

func (p *peer) choke(on bool) {
	if p.amChoking == on {
		return
	}
	p.amChoking = on
	if !on {
		p.send(&wire.Message{ID: wire.Unchoke})
		return
	}
	p.send(&wire.Message{ID: wire.Choke})
	for _, b := range p.uploads {
		p.reject(b)
	}
	p.uploads = p.uploads[:0]
}

func (p *peer) reject(b wire.Block) {
	if p.fast {
		p.send(&wire.Message{ID: wire.Reject, Index: b.Index, Begin: b.Begin, Length: b.Length})
	}
}

// request handles a request for a block.
func (p *peer) request(b wire.Block) {
	if p.amChoking || !p.t.have.Has(int(b.Index)) || len(p.uploads) >= maxUploads {
		p.reject(b)
		return
	}
	p.uploads = append(p.uploads, b)
	p.wakeWriter()
}

// write sends messages and blocks until the peer is closed.
func (p *peer) write() {
	t := p.t
	timer := time.NewTimer(keepAlive)
	defer timer.Stop()
	var buf []byte
	var spare []byte
	n := batch
	if t.c.up != nil {
		n = 1 // to stop sooner after a Choke or Cancel
	}
	for {
		t.mu.Lock()
		if p.closed {
			t.mu.Unlock()
			return
		}
		out := p.out
		p.out = spare[:0]
		blocks := slices.Clone(p.uploads[:min(n, len(p.uploads))])
		p.uploads = slices.Delete(p.uploads, 0, len(blocks))
		t.mu.Unlock()

		if len(out) == 0 && len(blocks) == 0 {
			spare = out
			timer.Reset(keepAlive)
			select {
			case <-p.wakeup:
			case <-timer.C:
				t.mu.Lock()
				p.send(&wire.Message{ID: wire.KeepAlive})
				t.mu.Unlock()
			}
			continue
		}
		buf = append(buf[:0], out...)
		spare = out
		data := 0
		for _, b := range blocks {
			buf = wire.AppendPieceHeader(buf, b)
			buf = slices.Grow(buf, int(b.Length))
			end := len(buf) + int(b.Length)
			if err := t.store.ReadAt(buf[len(buf):end], int64(b.Index)*t.info.PieceLength+int64(b.Begin)); err != nil {
				t.fail(err)
				return
			}
			buf = buf[:end]
			data += int(b.Length)
		}
		if data > 0 {
			t.c.up.wait(t.ctx, len(buf))
		}
		p.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		_, err := p.conn.Write(buf)
		t.mu.Lock()
		if err != nil {
			p.close(err)
		}
		p.up.add(data)
		t.up.add(data)
		t.mu.Unlock()
	}
}

// tick is called each second.
func (p *peer) tick(now time.Time) {
	t := p.t
	before := p.down.now
	p.down.tick()
	p.up.tick()

	// Requests for the next two seconds are on the way, so that the peer always
	// has something to send. With more, others would have to wait for pieces
	// that they could get sooner elsewhere.
	if p.growing && len(p.requests) > 0 && p.down.now < before*1.1 {
		p.growing = false
	}
	if !p.growing && !p.snubbed {
		p.depth = min(p.maxDepth, max(minDepth, int(p.down.now*2/wire.BlockSize)))
	}
	if len(p.requests) > 0 {
		if late := now.Sub(p.progress); late > 4*snubTime {
			p.close(errSnub)
		} else if late > snubTime && !p.snubbed {
			p.snubbed, p.growing, p.depth = true, false, 1
			for b, released := range p.requests {
				if !released {
					t.release(p, b)
					p.requests[b] = true
				}
			}
			t.fillOthers(p)
		}
	}
	if p.amInterested || p.peerInterested {
		p.idle = now
	}
	if p.age++; p.age == 3 {
		// If our first messages come together with the handshake, Transmission
		// 4.0 often doesn't look at them until it gets something else. A seed
		// has nothing else to say, and both sides would wait for each other.
		p.send(&wire.Message{ID: wire.KeepAlive})
	}
	if now.Sub(p.idle) > uselessTime && t.have != nil && len(t.peers) > t.c.cfg.MaxPeers/2 {
		p.close(errUseless)
	}
	if p.pexID != 0 && !t.private() && now.Sub(p.pexTime) > time.Minute {
		p.pexTime = now
		p.sendPEX()
	}
}

// sendExtHandshake tells which extensions we have.
func (p *peer) sendExtHandshake() {
	t := p.t
	m := bencode.Dict{"ut_metadata": extMetadata}
	if !t.private() && !t.c.cfg.NoPEX {
		m["ut_pex"] = extPEX
	}
	d := bencode.Dict{"m": m, "v": Version, "reqq": maxDepth, "yourip": p.addr.Addr().AsSlice()}
	if t.c.port != 0 {
		d["p"] = t.c.port
	}
	if t.info != nil {
		d["metadata_size"] = len(t.info.Bytes())
	}
	p.send(&wire.Message{ID: wire.Extended, Data: bencode.Append(nil, d)})
}

// extended handles the messages of BEP 10.
func (p *peer) extended(m *wire.Message) error {
	switch m.Ext {
	case 0:
		d, err := bencode.Decode(m.Data)
		if err != nil {
			return violation("extended handshake: %w", err)
		}
		id := func(name string, old byte) byte {
			if n, ok := d.Get("m").Get(name).Int(); ok && n >= 0 && n < 256 {
				return byte(n)
			}
			return old
		}
		p.metaID = id("ut_metadata", p.metaID)
		if !p.t.c.cfg.NoPEX {
			p.pexID = id("ut_pex", p.pexID)
		}
		if n, ok := d.Get("metadata_size").Int(); ok && n > 0 && n <= maxInfo {
			p.metaSize = int(n)
		}
		if n, ok := d.Get("reqq").Int(); ok && n > 0 {
			p.maxDepth = int(min(n, maxDepth))
		}
		if n, ok := d.Get("p").Int(); ok && n > 0 && n < 1<<16 && p.incoming {
			p.listen = netip.AddrPortFrom(p.addr.Addr(), uint16(n))
		}
		if v := printable(d.Get("v").String()); v != "" {
			p.client = v
		}
		if p.t.info == nil {
			p.t.fetchInfo()
		}
		return nil
	case extMetadata:
		return p.metadata(m.Data)
	case extPEX:
		return p.gotPEX(m.Data)
	}
	return nil // was not offered, so it can be ignored
}

// printable makes text from a stranger safe for a terminal and a log.
func printable(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < ' ' || r == 0x7f || r >= 0x80 && r < 0xa0 || r == 0xfffd || r >= 0x202a && r <= 0x202e || r >= 0x2066 && r <= 0x2069 {
			return -1
		}
		return r
	}, s)
	if len(s) > 40 {
		s = strings.ToValidUTF8(s[:40], "")
	}
	return s
}

// clientName guesses the program from a peer ID like -TR4050-xxxxxxxxxxxx.
func clientName(id [20]byte) string {
	if id[0] == '-' && id[7] == '-' {
		return printable(string(id[1:7]))
	}
	return "unknown"
}
