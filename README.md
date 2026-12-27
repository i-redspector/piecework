# piecework

A BitTorrent client in Go. It downloads and shares files with torrent files and
magnet links, and finds other peers with trackers, the DHT and other peers.

You can use it as a program or as a package. Everything is made from scratch with
the standard library only: the encoding, the peer protocol, the choice of pieces,
the DHT and uTP, a transport protocol over UDP. The point is to see how all of
that works together. For every day, take a client that more people have tested.

## Try it

You need Go 1.26 or newer.

    go build ./cmd/piecework

Share some files of your own, then get them again somewhere else. `create` prints
a magnet link.

    ./piecework create -o photos.torrent photos/
    ./piecework seed -port 6881 photos.torrent .
    ./piecework get -dir copy -peer 127.0.0.1:6881 photos.torrent

`get` also takes a magnet link in quotes. Linux distributions have torrents for
their images, which are good for a first real download. After Ctrl-C, the same
command goes on where it stopped. `-seed` keeps sharing after the download, and
`piecework get -h` lists the other flags. Only share what you are allowed to.

In Go:

```go
torrent, err := metainfo.Parse(b)
c, err := piecework.New(piecework.Config{Dir: "downloads", StateDir: "state"})
defer c.Close()
t, err := c.Add(torrent)
err = t.Wait(ctx)
```

[example_test.go](example_test.go) is a complete program.

## What it does

- Torrents with one or many files, and magnet links.
- Rare pieces first, and the last blocks from several peers, so that nobody has to
  wait for a slow one.
- Uploads go to those that send something back. One place is always for somebody
  new.
- Each piece is checked before it is shared or counts as done. If one is wrong, it
  finds out which peer has lied and bans it.
- After a stop it goes on without checking everything again. If it was killed or
  the files have changed, it checks all of them.
- No path in a torrent leads out of the download directory, also not through
  symbolic links that are already there. A file that is something else is not
  overwritten.
- Limits for the speed, and uTP, which makes room when something else needs the
  line.

| BEP | |
|---|---|
| [3](https://www.bittorrent.org/beps/bep_0003.html) | the protocol, torrent files and HTTP trackers |
| [5](https://www.bittorrent.org/beps/bep_0005.html), [42](https://www.bittorrent.org/beps/bep_0042.html), [43](https://www.bittorrent.org/beps/bep_0043.html) | DHT, IDs that fit the address, read-only nodes |
| [6](https://www.bittorrent.org/beps/bep_0006.html) | fast extension. Allowed pieces are used but not offered |
| [7](https://www.bittorrent.org/beps/bep_0007.html), [23](https://www.bittorrent.org/beps/bep_0023.html) | short lists of peers from trackers, also with IPv6 |
| [9](https://www.bittorrent.org/beps/bep_0009.html), [10](https://www.bittorrent.org/beps/bep_0010.html) | magnet links and extensions |
| [11](https://www.bittorrent.org/beps/bep_0011.html) | addresses from other peers |
| [12](https://www.bittorrent.org/beps/bep_0012.html), [15](https://www.bittorrent.org/beps/bep_0015.html) | several trackers, UDP trackers |
| [27](https://www.bittorrent.org/beps/bep_0027.html) | private torrents |
| [29](https://www.bittorrent.org/beps/bep_0029.html) | uTP |
| [47](https://www.bittorrent.org/beps/bep_0047.html) | padding between files. Symbolic links are left out |

## What it doesn't

- It doesn't hide anything. Connections are not encrypted, and everyone in a swarm
  sees the addresses of the others.
- Behind a router, others can only connect to you if you forward the port. It
  doesn't ask the router (UPnP), but it can still connect to others.
- Torrents that are only for version 2 of the protocol. Those for both versions
  work as version 1.
- You cannot choose single files of a torrent.
- The DHT uses IPv4 only.
- No web seeds, no search for peers in the local network, no proxies.

## Tests

    go test ./...

- Whole swarms run in memory, on a network with delays, limits and lost packets
  whose clock jumps ahead when everyone is waiting. In one test, 30 peers
  download 20 MB from a seed that can send 1 MB/s. They need about 40 s. One after
  the other it would be 10 minutes, and 20 s is the least that is possible.
- Peers lie about the data, promise everything and send nothing, reject every
  request, never read, or break the protocol. In one test, 9 of 12 send wrong
  data, and the download is right in the end.
- 300 nodes form a DHT where 10 % of the packets get lost, and find each other's
  torrents.
- uTP moves data while packets get lost, come in the wrong order or meet full
  queues. When a stream like TCP needs the same line, it goes from 97 % of the
  line down to 1 %.
- With Transmission, libtorrent (the library of qBittorrent and Deluge) and aria2,
  if they are installed: downloads in both directions with files and magnet links,
  and all of them in one swarm. Transmission and libtorrent also with only uTP,
  and with only the DHT.
- After every step of some tests, all counters are compared with what they should
  be. `go test -fuzz FuzzPeer .` sends random messages and does the same.

They pass on Linux with x86-64 and arm64, on macOS with arm64 and on Windows with
x86-64. The tests with other clients run on Linux, and those with aria2 also on
macOS. It was not tested with peers on the internet yet.

## Speed

1 GB in one file from a seed on the same machine, over TCP, with all pieces
checked and written. This measures the program and not a network. It is a virtual
machine with 4 processors (Xeon, 2.3 GHz).

| Seed | Download | |
|---|---|---|
| piecework | piecework | 1.1 to 1.4 s |
| libtorrent 2.0.10 | piecework | 1.5 to 1.6 s |
| piecework | libtorrent 2.0.10 | 3.2 to 3.6 s |
| libtorrent 2.0.10 | libtorrent 2.0.10 | 1.8 to 2.4 s |

libtorrent was used from Python, with uTP and the DHT turned off.
piecework needs about 13 MB of memory for this download. `go test -bench Loopback .`
does a similar measurement.

[DESIGN.md](DESIGN.md) explains how it works and why.

## License

MIT
