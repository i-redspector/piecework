// Package wire reads and writes the messages between peers: BEP 3, the fast
// extension in BEP 6 and the frame for other extensions in BEP 10.
package wire

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"sync"
)

// BlockSize is how much of a piece is asked for at once. Everyone uses 16 KiB,
// and many peers hang up if they are asked for more.
const BlockSize = 16 << 10

// ID is the type of a message.
type ID byte

const (
	Choke         ID = 0
	Unchoke       ID = 1
	Interested    ID = 2
	NotInterested ID = 3
	Have          ID = 4
	Bitfield      ID = 5
	Request       ID = 6
	Piece         ID = 7
	Cancel        ID = 8
	Port          ID = 9
	Suggest       ID = 13
	HaveAll       ID = 14
	HaveNone      ID = 15
	Reject        ID = 16
	AllowedFast   ID = 17
	Extended      ID = 20

	KeepAlive ID = 255 // has no ID on the wire
)

// Message is any message. Which fields are used depends on the ID.
type Message struct {
	ID     ID
	Index  uint32 // piece, or the port for Port
	Begin  uint32
	Length uint32
	Ext    byte   // number of the extended message
	Data   []byte // of Piece, Bitfield and Extended
	buf    *[BlockSize]byte
}

// Block is a part of a piece.
type Block struct {
	Index, Begin, Length uint32
}

// Block returns the part of a piece that the message is about.
func (m *Message) Block() Block {
	if m.ID == Piece {
		return Block{m.Index, m.Begin, uint32(len(m.Data))}
	}
	return Block{m.Index, m.Begin, m.Length}
}

// Append adds the encoding of m to b.
func (m *Message) Append(b []byte) []byte {
	be := binary.BigEndian
	switch m.ID {
	case KeepAlive:
		return append(b, 0, 0, 0, 0)
	case Choke, Unchoke, Interested, NotInterested, HaveAll, HaveNone:
		return append(b, 0, 0, 0, 1, byte(m.ID))
	case Have, Suggest, AllowedFast:
		b = append(b, 0, 0, 0, 5, byte(m.ID))
		return be.AppendUint32(b, m.Index)
	case Request, Cancel, Reject:
		b = append(b, 0, 0, 0, 13, byte(m.ID))
		b = be.AppendUint32(b, m.Index)
		b = be.AppendUint32(b, m.Begin)
		return be.AppendUint32(b, m.Length)
	case Piece:
		b = AppendPieceHeader(b, Block{m.Index, m.Begin, uint32(len(m.Data))})
		return append(b, m.Data...)
	case Bitfield:
		b = be.AppendUint32(b, uint32(1+len(m.Data)))
		b = append(b, byte(m.ID))
		return append(b, m.Data...)
	case Port:
		b = append(b, 0, 0, 0, 3, byte(m.ID))
		return be.AppendUint16(b, uint16(m.Index))
	case Extended:
		b = be.AppendUint32(b, uint32(2+len(m.Data)))
		b = append(b, byte(m.ID), m.Ext)
		return append(b, m.Data...)
	}
	panic(fmt.Sprintf("wire: message %d", m.ID))
}

// PieceHeader is the length of what comes before the data in a Piece message.
const PieceHeader = 13

// AppendPieceHeader adds the part of a Piece message that comes before the data.
func AppendPieceHeader(b []byte, bl Block) []byte {
	b = binary.BigEndian.AppendUint32(b, 9+bl.Length)
	b = append(b, byte(Piece))
	b = binary.BigEndian.AppendUint32(b, bl.Index)
	return binary.BigEndian.AppendUint32(b, bl.Begin)
}

// ErrProtocol is wrapped by the errors for messages that no correct peer sends.
var ErrProtocol = errors.New("protocol violated")

// Reader reads messages from a peer.
type Reader struct {
	r   *bufio.Reader
	max int
	hdr [17]byte
}

// NewReader returns a Reader that accepts messages up to max bytes. Blocks can
// always have BlockSize bytes.
func NewReader(r io.Reader, max int) *Reader {
	return &Reader{r: bufio.NewReaderSize(r, 32<<10), max: max}
}

// SetMax changes the limit, once the number of pieces is known.
func (r *Reader) SetMax(max int) { r.max = max }

var blocks = sync.Pool{New: func() any { return new([BlockSize]byte) }}

// Release gives the memory for the data of a Piece message back.
func (m *Message) Release() {
	if m.buf != nil {
		blocks.Put(m.buf)
		m.buf, m.Data = nil, nil
	}
}

// Read reads the next message. Those with an unknown ID are skipped, as the BEPs
// demand.
func (r *Reader) Read(m *Message) error {
	be := binary.BigEndian
	for {
		*m = Message{}
		if _, err := io.ReadFull(r.r, r.hdr[:4]); err != nil {
			return err
		}
		n := int(be.Uint32(r.hdr[:]))
		if n == 0 {
			m.ID = KeepAlive
			return nil
		}
		if n > max(r.max, BlockSize+9) || n < 0 {
			return fmt.Errorf("%w: message with %d bytes", ErrProtocol, n)
		}
		id, err := r.r.ReadByte()
		if err != nil {
			return unexpected(err)
		}
		m.ID = ID(id)
		n--
		fixed := 0
		switch m.ID {
		case Choke, Unchoke, Interested, NotInterested, HaveAll, HaveNone:
		case Have, Suggest, AllowedFast:
			fixed = 4
		case Request, Cancel, Reject:
			fixed = 12
		case Port:
			fixed = 2
		case Piece:
			if n < 8 || n > 8+BlockSize {
				return fmt.Errorf("%w: block with %d bytes", ErrProtocol, n-8)
			}
			if _, err := io.ReadFull(r.r, r.hdr[:8]); err != nil {
				return unexpected(err)
			}
			m.Index, m.Begin = be.Uint32(r.hdr[:]), be.Uint32(r.hdr[4:])
			m.buf = blocks.Get().(*[BlockSize]byte)
			m.Data = m.buf[:n-8]
			if _, err := io.ReadFull(r.r, m.Data); err != nil {
				m.Release()
				return unexpected(err)
			}
			return nil
		case Bitfield, Extended:
			if m.ID == Extended {
				if n == 0 {
					return fmt.Errorf("%w: empty extended message", ErrProtocol)
				}
				if m.Ext, err = r.r.ReadByte(); err != nil {
					return unexpected(err)
				}
				n--
			}
			m.Data, err = readAll(r.r, n)
			return unexpected(err)
		default:
			if _, err := r.r.Discard(n); err != nil {
				return unexpected(err)
			}
			continue
		}
		if n != fixed {
			return fmt.Errorf("%w: %d bytes in message %d", ErrProtocol, n, m.ID)
		}
		b := r.hdr[:fixed]
		if _, err := io.ReadFull(r.r, b); err != nil {
			return unexpected(err)
		}
		switch fixed {
		case 2:
			m.Index = uint32(be.Uint16(b))
		case 12:
			m.Begin, m.Length = be.Uint32(b[4:]), be.Uint32(b[8:])
			fallthrough
		case 4:
			m.Index = be.Uint32(b)
		}
		return nil
	}
}

// readAll reads n bytes. The memory grows with what really arrives, so that a
// length alone costs nothing.
func readAll(r io.Reader, n int) ([]byte, error) {
	b := make([]byte, 0, min(n, 64<<10))
	for len(b) < n {
		if len(b) == cap(b) {
			b = append(make([]byte, 0, min(n, 2*cap(b))), b...)
		}
		m, err := io.ReadFull(r, b[len(b):cap(b)])
		b = b[:len(b)+m]
		if err != nil {
			return nil, err
		}
	}
	return b, nil
}

func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Handshake is what both sides send first.
type Handshake struct {
	Extended bool // BEP 10
	Fast     bool // BEP 6
	DHT      bool // BEP 5
	InfoHash [20]byte
	PeerID   [20]byte
}

const protocol = "\x13BitTorrent protocol"

// HandshakeLen is the length of a handshake.
const HandshakeLen = 68

// Append adds the encoding of h to b.
func (h *Handshake) Append(b []byte) []byte {
	var flags [8]byte
	if h.Extended {
		flags[5] |= 0x10
	}
	if h.Fast {
		flags[7] |= 0x04
	}
	if h.DHT {
		flags[7] |= 0x01
	}
	b = append(b, protocol...)
	b = append(b, flags[:]...)
	b = append(b, h.InfoHash[:]...)
	return append(b, h.PeerID[:]...)
}

// ReadHandshake reads a handshake.
func ReadHandshake(r io.Reader) (h Handshake, err error) {
	var b [HandshakeLen]byte
	// Other protocols are noticed at the first bytes, without waiting for more.
	if _, err := io.ReadFull(r, b[:20]); err != nil {
		return h, err
	}
	if string(b[:20]) != protocol {
		return h, fmt.Errorf("%w: not a BitTorrent handshake", ErrProtocol)
	}
	if _, err := io.ReadFull(r, b[20:]); err != nil {
		return h, unexpected(err)
	}
	h.Extended = b[25]&0x10 != 0
	h.Fast = b[27]&0x04 != 0
	h.DHT = b[27]&0x01 != 0
	copy(h.InfoHash[:], b[28:])
	copy(h.PeerID[:], b[48:])
	return h, nil
}

// Bits is a bit field with one bit for each piece, the first in the highest bit.
type Bits []byte

// NewBits returns a field for n pieces.
func NewBits(n int) Bits { return make(Bits, (n+7)/8) }

// Has tells whether bit i is set.
func (b Bits) Has(i int) bool { return b[i/8]&(0x80>>(i%8)) != 0 }

// Set sets bit i.
func (b Bits) Set(i int) { b[i/8] |= 0x80 >> (i % 8) }

// Count returns how many bits are set.
func (b Bits) Count() int {
	n := 0
	for _, x := range b {
		n += bits.OnesCount8(x)
	}
	return n
}

// Fits tells whether b is a field for n pieces with no bits set after the last.
func (b Bits) Fits(n int) bool {
	return len(b) == (n+7)/8 && (n%8 == 0 || b[len(b)-1]<<(n%8) == 0)
}
