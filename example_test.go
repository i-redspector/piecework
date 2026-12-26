package piecework_test

import (
	"context"
	"fmt"
	"log"
	"net/netip"
	"os"
	"path/filepath"

	"github.com/i-redspector/piecework"
	"github.com/i-redspector/piecework/metainfo"
)

// One client shares a file, and another one gets it with a magnet link.
func Example() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)
	from, to := filepath.Join(dir, "from"), filepath.Join(dir, "to")
	os.Mkdir(from, 0o755)
	os.WriteFile(filepath.Join(from, "hello.txt"), []byte("Hello!"), 0o644)

	info, err := metainfo.Create(ctx, filepath.Join(from, "hello.txt"), metainfo.Options{})
	if err != nil {
		log.Fatal(err)
	}
	torrent := &metainfo.Torrent{Info: info}

	seed, err := piecework.New(piecework.Config{Dir: from, SeedOnly: true, NoDHT: true})
	if err != nil {
		log.Fatal(err)
	}
	defer seed.Close()
	if _, err := seed.Add(torrent); err != nil {
		log.Fatal(err)
	}

	c, err := piecework.New(piecework.Config{Dir: to, NoDHT: true})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	t, err := c.AddMagnet(torrent.Magnet())
	if err != nil {
		log.Fatal(err)
	}
	t.AddPeer(netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(seed.Port())))
	if err := t.Wait(ctx); err != nil {
		log.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(to, "hello.txt"))
	fmt.Printf("%s\n", b)
	// Output: Hello!
}
