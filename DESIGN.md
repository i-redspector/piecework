# Design

## Overview

    trackers ─┐
    DHT ──────┼─> addresses ──> connections ──> requests ──> blocks ──> files
    PEX ──────┘                      ^                                    │
                                     └──── Have, uploads <──── checked <──┘

| Package | Content |
|---|---|
| `.` | clients, torrents, peers, choice of pieces, uploads |
| `metainfo` | torrent files and magnet links |
| `internal/bencode` | the encoding of nearly everything |
| `internal/wire` | messages between peers |
| `internal/storage` | the files |
| `internal/tracker` | HTTP and UDP trackers |
| `internal/dht` | the DHT |
| `internal/utp` | streams over UDP |
| `internal/netaddr` | which addresses to believe |
| `internal/simnet` | the network for tests |
| `interop` | tests with other clients |
| `cmd/piecework` | the program |

Good places to start reading are `Torrent.next` and `Torrent.receive` in
`piece.go`, and `peer.handle` in `peer.go`.

A torrent splits its files into pieces, and has a SHA-1 hash for each. Peers ask
each other for blocks of 16 KiB. The hash of the part of the torrent file that
describes the files, the info dictionary, is the name of the torrent everywhere.

## Goroutines and locks

Each peer has one goroutine that reads and one that writes. Each torrent has one
that does what is due every second. They share the state of the torrent, which has
a single mutex.

The other way would be a goroutine that owns the state and gets everything as
messages. But a peer that gets a block has to look at the piece, choose the next
request and maybe cancel others. With a mutex, that is one function to read from
top to bottom.

A single lock is no problem as long as nobody holds it during I/O. Reading,
writing, hashing and sending all happen without it. Messages go into a buffer that
the writer sends later. If a peer doesn't read, its buffer reaches 1 MiB, and it
is disconnected (`TestDeafPeer`).

## Choosing pieces

`Torrent.next` has four rules:

1. **Pieces that were started come first.** Only whole pieces can be checked and
   shared, so ten half pieces are worth less than five whole ones.
2. **The first piece is a random one.** A new peer has nothing to exchange. Rare
   pieces take longer, because few peers can send them.
3. **Then the rarest.** If the last peer with some piece leaves, nobody can
   finish. And whoever has a rare piece has something that others want.
4. **At the end, blocks are requested twice.** When every block was requested
   somewhere, the last ones may be on their way from a very slow peer. Others are
   asked too, and the rest is canceled when one arrives. In `TestSlowPeer`, that
   takes 4 s instead of 31.

The fourth rule costs data that comes twice. So a peer only gets up to 8 of such
requests, and no block is requested from more than 3 peers.

Finding the rarest piece must be fast, since each Have message changes how rare a
piece is. `picker` keeps all pieces in an array, sorted by the number of peers that
have them, and remembers where each group ends. When a number changes by one, the
piece is swapped with the one at the border, and the border moves. Within a group
the order is random. Otherwise all peers would choose the same pieces and have
nothing to exchange.

### How many requests

With one request at a time, the line would be idle until the next one arrives. With
too many, a slow peer holds blocks that others could send sooner. So the requests
on the way cover 2 seconds at the speed of the peer. At first the speed is
unknown, and the number grows with each block, like slow start in TCP.

A peer that has sent nothing for 30 s although it was asked is snubbed: others may
have its blocks, and it gets one request until it wakes up.

## Who gets something

Every 10 s, the peers that send us most can download from us (`rechoke`). That is
the reason to upload at all in BitTorrent. When we have everything, the fastest
ones get the places.

One place goes to a random peer, and changes every 30 s. Without it, new peers
would never get a first piece, and we would never find out who would be faster.
Those that have nothing yet are three times as likely.

The fast extension also allows to tell a new peer some pieces that it may always
download. In the test with 30 peers, that made the seed send the same pieces again
and again instead of new ones, and the download took 54 s instead of 42. So
piecework uses such offers but makes none.

## Wrong data

A hash belongs to a whole piece, but its blocks can come from many peers. If it is
wrong, one of them has lied, and nobody knows who. Banning all would hit honest
ones, and just trying again could fail forever. Two things help:

- The next try takes the whole piece from one peer (`active.alone`). If that is
  wrong too, there is only one who can have done it.
- Hashes of all blocks from the failed try are kept. Once the piece is right, they
  show who has sent something else (`suspect`).

A ban is for the address. Otherwise the liar would just come back.

In `TestManyLiars`, 9 of 12 peers lie, and all are so slow that each piece comes
from many of them. The download is right in the end and no honest peer is banned.

## The disk

Blocks are written to the files as they come. When a piece is complete, it is read
again and checked. It would also be possible to collect the piece in memory and
write it once it is right. But pieces can have many megabytes, and there are many
at a time. This way, the memory doesn't depend on the size of the pieces, and what
is checked is what the files really have. The system still has the data in its cache,
so reading it again costs little.

Files get their full size at the start. Most file systems only use space for what
is written, so this costs nothing and shows early if something is wrong.

### Going on after a stop

The state is a list of pieces, and the size and time of each file. It is saved
when the torrent is closed, after a sync. If all files still have the same size and
time, the list is right. Otherwise all pieces are checked, which needs no trust in
anything.

While a download is running, a state without these numbers is on the disk. So after
a crash everything is checked. That takes a moment, but saving the state all the
time would mean to sync all the time.

The state is not next to the download. There, another torrent could have a file with
that name and tell us that we have everything.

If there is a file with another size and no saved state, it is not ours, and the
torrent stops instead of writing into it. `seed` never changes a file.

## Torrent files from strangers

- **Paths.** Names like `..` or with slashes are errors. All files are opened with
  `os.Root`, which also stops at a symbolic link that leads out of the directory.
  A check of the names cannot see that. Two files with the same path are an error
  too, and so is a file that would have to be a directory.
- **Memory.** Bencoding is only read where it lies (`bencode.Value`). Decoding
  into maps and interfaces would need many times the size of the input. It also keeps
  the exact bytes of the info dictionary. The hash is over those, so writing them
  again from decoded values could change it.
- **Trackers.** A torrent can name any URL, also one of your router. On local
  addresses, only paths that begin with `/announce` are requested, and a server on
  the internet cannot redirect there.
- **Text.** Control characters are replaced, since names and comments are printed on
  a terminal.

## Finding peers

Trackers, the DHT and other peers all give addresses. None of them can be trusted.
Someone could name a victim, and thousands of clients would connect to it, or name
machines in your local network. So a host on the internet cannot lead us to local
ones, and the DHT and other peers cannot lead to ports below 1024 (`addPeers`).

### Magnet links

A magnet link has only the hash. The info dictionary comes from peers in pieces of
16 KiB without hashes of their own. If they came from different peers, one could
spoil it, and it would be unclear who. So up to three peers send all of it, the
first that is complete wins, and the one with a wrong hash is banned.

### DHT

Nodes have IDs of 160 bits, and a hash belongs to the nodes with the nearest IDs,
measured with XOR. Each node knows many others near it and a few far away (`table`),
so every step of a search gets at least one bit closer. `lookup` always has 4
queries on the way and stops when the nearest 8 have answered.

- A node gets a place in the table when it has answered, not when it asks. The
  sender of a UDP packet can be a lie.
- For the same reason, an announce needs a token that was sent to that address
  before.
- An address gets one place in each bucket, so a single machine cannot fill it.
- The ID depends on the IP address (BEP 42). Otherwise anyone could choose an ID
  next to a torrent and answer for it. A node doesn't know its own address, so it
  goes by what most others say.

The first version had a mistake that only a test with several nodes at one address
showed. A node that got a query from an unknown one sent it a ping to see whether it
answers. If neither had room for the other, each ping caused another one, without
end. Now it first looks whether there is room, and asks each address once a
minute (`TestNoPingStorm`).

## uTP

TCP sends faster until packets get lost. That is when the queue in the router is
full, and then everyone in the house waits. uTP measures how long its packets wait
in that queue and slows down at 100 ms (`ledbat`).

The receiver sends back how long each packet was on the way. The clocks of both
sides differ, so this number means nothing alone. But the smallest one of the last
minutes is from a packet that found the queue empty. The difference is the time in
the queue.

`TestYields` has a line with 1 MB/s. Alone, uTP uses 967 kB/s and packets wait
102 ms. When something that behaves like TCP needs the line, uTP goes down to
9 kB/s.

- A packet counts as lost when three later ones have arrived. If packets overtake
  each other a lot, that is wrong too often and makes it slower than necessary.
- An incoming connection only counts when a second packet with the right number
  has come. The first could have a false sender.
- TCP is tried first, since the system is much better at it. uTP follows after an
  error or 2 seconds. Behind some routers only that works.
- The DHT and uTP share a port. Messages of the DHT begin with `d`, and uTP packets
  never do.

## Other clients

The BEPs don't say everything, and some clients do it differently:

- aria2 sends a second bit field when it has got more pieces. By the rules, only
  the first message can be one. piecework takes it as an addition.
- Transmission 4.0 often doesn't look at messages that come together with the
  handshake until something else arrives. If we had nothing more to say, both
  sides waited. A keep-alive after 3 seconds solves it. Without it, 8 of 24 tests
  got stuck, and with it none of 48.
- BEP 29 says that the answer to the first uTP packet takes a number of its own. In
  practice, the first packet with data has the same one.

## Tests

Most errors in such a program need many peers or bad timing. `internal/simnet` is a
network in memory with delays, limits and loss. With `testing/synctest`, the clock
jumps ahead when all goroutines wait. A download that takes minutes is tested in
less than a second, and a slow machine doesn't change the result.

The state of a torrent has many counters, like the blocks nobody was asked for.
They save time but can go wrong without a visible error. `Torrent.check` calculates
all of them again from scratch and compares. It runs during the tests and after
each message of `FuzzPeer`.

A test network that has the same misunderstandings as the client would not notice
them. So `interop` runs Transmission, libtorrent and aria2 and exchanges files with
them.

To see whether the tests notice mistakes, mistakes were put into the code one at a
time. Some of them passed all tests, and the tests for single liars, silent peers,
slow peers and lost packets are from there.
