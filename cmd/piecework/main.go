// Command piecework downloads, shares and makes torrents.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/i-redspector/piecework"
	"github.com/i-redspector/piecework/metainfo"
)

const usage = `piecework is a BitTorrent client.

  piecework get [flags] <torrent file or magnet link>    download, and share meanwhile
  piecework seed [flags] <torrent file> <directory>      share files that are there
  piecework create [flags] <file or directory>           make a torrent file
  piecework show <torrent file or magnet link>           print what is in it

"piecework <command> -h" lists the flags. Only share what you are allowed to.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	commands := map[string]func(context.Context, []string) error{"get": get, "seed": seed, "create": create, "show": show}
	run := commands[os.Args[1]]
	if run == nil {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(ctx, os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "piecework:", err)
		os.Exit(1)
	}
}

// parse reads the flags and checks the number of other arguments.
func parse(f *flag.FlagSet, args []string, names ...string) error {
	f.Usage = func() {
		fmt.Fprintf(f.Output(), "piecework %s [flags] <%s>\n", f.Name(), strings.Join(names, "> <"))
		f.PrintDefaults()
	}
	f.Parse(args)
	if f.NArg() != len(names) {
		f.Usage()
		os.Exit(2)
	}
	return nil
}

// size is a flag like 500K or 2M.
type size int

func (s *size) String() string { return strconv.Itoa(int(*s)) }

func (s *size) Set(v string) error {
	factor := 1
	for i, unit := range []string{"K", "M", "G"} {
		if n, ok := strings.CutSuffix(strings.ToUpper(v), unit); ok {
			v = n
			for range i + 1 {
				factor *= 1000
			}
			break
		}
	}
	n, err := strconv.ParseFloat(v, 64)
	if n *= float64(factor); err != nil || !(n >= 0 && n < math.MaxInt) {
		return errors.New("want a number like 500K or 2M")
	}
	*s = size(n)
	return nil
}

type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

type options struct {
	cfg      piecework.Config
	up, down size
	peers    list
	verbose  bool
}

func (o *options) flags(f *flag.FlagSet) {
	f.IntVar(&o.cfg.Port, "port", 0, "`port` for TCP and UDP, any free one by default")
	f.Var(&o.up, "up", "limit for uploads in `bytes` per second, like 500K")
	f.Var(&o.down, "down", "limit for downloads in `bytes` per second")
	f.IntVar(&o.cfg.MaxPeers, "max-peers", 0, "most connections (default 60)")
	f.BoolVar(&o.cfg.NoDHT, "no-dht", false, "don't use the DHT")
	f.BoolVar(&o.cfg.NoPEX, "no-pex", false, "don't exchange addresses with peers")
	f.BoolVar(&o.cfg.NoUTP, "no-utp", false, "don't use uTP")
	f.Var(&o.peers, "peer", "`address` of a peer to connect to, can be repeated")
	f.BoolVar(&o.verbose, "v", false, "print what happens")
	if dir, err := os.UserCacheDir(); err == nil {
		o.cfg.StateDir = filepath.Join(dir, "piecework")
	}
	f.StringVar(&o.cfg.StateDir, "state", o.cfg.StateDir, "`directory` for what is needed to go on later")
}

// start starts a client and a torrent.
func (o *options) start(source string) (*piecework.Client, *piecework.Torrent, error) {
	o.cfg.UploadLimit, o.cfg.DownloadLimit = int(o.up), int(o.down)
	level := slog.LevelWarn
	if o.verbose {
		level = slog.LevelDebug
	}
	o.cfg.Log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	tor, magnet, err := read(source)
	if err != nil {
		return nil, nil, err
	}
	c, err := piecework.New(o.cfg)
	if err != nil {
		return nil, nil, err
	}
	var t *piecework.Torrent
	if magnet != nil {
		t, err = c.AddMagnet(magnet)
	} else {
		t, err = c.Add(tor)
	}
	if err != nil {
		c.Close()
		return nil, nil, err
	}
	for _, p := range o.peers {
		a, err := netip.ParseAddrPort(p)
		if err != nil {
			c.Close()
			return nil, nil, err
		}
		t.AddPeer(a)
	}
	return c, t, nil
}

// read reads a torrent file or a magnet link.
func read(source string) (*metainfo.Torrent, *metainfo.Magnet, error) {
	if strings.HasPrefix(strings.ToLower(source), "magnet:") {
		m, err := metainfo.ParseMagnet(source)
		return nil, m, err
	}
	f, err := os.Open(source)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	const most = 64 << 20
	b, err := io.ReadAll(io.LimitReader(f, most+1))
	if err != nil {
		return nil, nil, err
	}
	if len(b) > most {
		return nil, nil, fmt.Errorf("%s is too large for a torrent file", source)
	}
	t, err := metainfo.Parse(b)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", source, err)
	}
	return t, nil, nil
}

func get(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("get", flag.ExitOnError)
	var o options
	o.flags(f)
	f.StringVar(&o.cfg.Dir, "dir", ".", "`directory` for the files")
	stay := f.Bool("seed", false, "go on sharing after the download, until Ctrl-C")
	parse(f, args, "torrent file or magnet link")
	c, t, err := o.start(f.Arg(0))
	if err != nil {
		return err
	}
	defer c.Close()
	return watch(ctx, t, *stay)
}

func seed(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("seed", flag.ExitOnError)
	var o options
	o.flags(f)
	parse(f, args, "torrent file", "directory")
	o.cfg.Dir, o.cfg.SeedOnly = f.Arg(1), true
	tor, _, err := read(f.Arg(0))
	if err != nil {
		return err
	}
	if tor == nil {
		return errors.New("needs a torrent file, a magnet link doesn't say what is in the files")
	}
	if _, err := os.Stat(filepath.Join(o.cfg.Dir, tor.Info.Name)); err != nil {
		return err
	}
	c, t, err := o.start(f.Arg(0))
	if err != nil {
		return err
	}
	defer c.Close()
	return watch(ctx, t, true)
}

// watch shows the progress until the download is complete, or forever with stay.
func watch(ctx context.Context, t *piecework.Torrent, stay bool) error {
	st, err := os.Stdout.Stat()
	terminal := err == nil && st.Mode()&os.ModeCharDevice != 0
	every := time.Second
	if !terminal {
		every = 10 * time.Second
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	begin := time.Now()
	done := make(chan error, 1)
	go func() { done <- t.Wait(ctx) }()
	line := func() {
		if terminal {
			fmt.Printf("\r\x1b[K%s", progress(t.Stats()))
		} else {
			fmt.Println(progress(t.Stats()))
		}
	}
	end := func() {
		if terminal {
			fmt.Println()
		}
	}
	for {
		select {
		case <-tick.C:
			line()
		case err := <-done:
			if err != nil {
				end()
				if ctx.Err() != nil {
					fmt.Println("stopped, the same command goes on from here")
					return nil
				}
				return err
			}
			done = nil
			line()
			end()
			s := t.Stats()
			if s.Downloaded > 0 {
				fmt.Printf("%s is complete after %v\n", s.Name, time.Since(begin).Round(time.Second/10))
			} else {
				fmt.Printf("%s is complete\n", s.Name)
			}
			if !stay {
				return nil
			}
			fmt.Println("sharing it until Ctrl-C")
		case <-t.Stopped():
			end()
			return t.Wait(context.Background())
		case <-ctx.Done():
			if done == nil {
				end()
				return nil
			}
		}
	}
}

func progress(s piecework.Stats) string {
	switch {
	case s.Length == 0:
		return fmt.Sprintf("looking for the description of the torrent, %d peers", s.Peers)
	case s.Checking:
		return fmt.Sprintf("checking the files, %d of %d pieces", s.Checked, s.Pieces)
	case s.Left == 0:
		return fmt.Sprintf("100 %%, %d peers, up %s/s, %s sent", s.Peers, human(s.UpRate), human(float64(s.Uploaded)))
	}
	left := ""
	if s.DownRate > 1000 {
		d := time.Duration(float64(s.Left) / s.DownRate * float64(time.Second))
		left = fmt.Sprintf(", %v left", d.Round(time.Second))
	}
	return fmt.Sprintf("%.1f %% of %s, %d peers with %d seeds, down %s/s, up %s/s%s",
		100*float64(s.Length-s.Left)/float64(s.Length), human(float64(s.Length)), s.Peers, s.Seeds,
		human(s.DownRate), human(s.UpRate), left)
}

func human(n float64) string {
	for _, unit := range []string{"B", "kB", "MB", "GB"} {
		if n < 999.5 {
			if n < 10 && unit != "B" {
				return fmt.Sprintf("%.1f %s", n, unit)
			}
			return fmt.Sprintf("%.0f %s", n, unit)
		}
		n /= 1000
	}
	return fmt.Sprintf("%.1f TB", n)
}

func create(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("create", flag.ExitOnError)
	var trackers list
	f.Var(&trackers, "tracker", "`URL` of a tracker, can be repeated")
	out := f.String("o", "", "torrent `file` to write, by default the name with .torrent")
	comment := f.String("comment", "", "`text` for everyone to read")
	private := f.Bool("private", false, "find peers with the trackers only")
	piece := f.Int64("piece", 0, "length of a piece in `KiB`, by default it depends on the size")
	parse(f, args, "file or directory")
	info, err := metainfo.Create(ctx, f.Arg(0), metainfo.Options{PieceLength: *piece << 10, Private: *private})
	if err != nil {
		return err
	}
	t := &metainfo.Torrent{Info: info, Comment: *comment, CreatedBy: piecework.Version, Created: time.Now()}
	for _, u := range trackers {
		t.Trackers = append(t.Trackers, []string{u})
	}
	if *out == "" {
		*out = info.Name + ".torrent"
	}
	file, err := os.OpenFile(*out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return err
	}
	_, err = file.Write(t.Bytes())
	if err2 := file.Close(); err == nil {
		err = err2
	}
	if err != nil {
		return err
	}
	fmt.Printf("%s with %d pieces of %d KiB\n%s\n", *out, info.NumPieces(), info.PieceLength>>10, t.Magnet())
	return nil
}

func show(_ context.Context, args []string) error {
	f := flag.NewFlagSet("show", flag.ExitOnError)
	parse(f, args, "torrent file or magnet link")
	t, m, err := read(f.Arg(0))
	if err != nil {
		return err
	}
	if m != nil {
		fmt.Printf("name       %q\ninfo hash  %s\n", m.Name, m.Hash)
		for _, u := range m.Trackers {
			fmt.Printf("tracker    %q\n", u)
		}
		return nil
	}
	in := t.Info
	fmt.Printf("name       %s\ninfo hash  %s\nsize       %s in %d pieces of %d KiB\n",
		in.Name, in.Hash(), human(float64(in.Length)), in.NumPieces(), in.PieceLength>>10)
	if in.Private {
		fmt.Println("private    yes")
	}
	// Quoted, because these can have anything in them.
	if t.Comment != "" {
		fmt.Printf("comment    %q\n", t.Comment)
	}
	if t.CreatedBy != "" {
		fmt.Printf("made with  %q\n", t.CreatedBy)
	}
	if !t.Created.IsZero() {
		fmt.Printf("made on    %s\n", t.Created.Format(time.DateTime))
	}
	for i, tier := range t.Trackers {
		for _, u := range tier {
			fmt.Printf("tracker %d  %q\n", i+1, u)
		}
	}
	fmt.Printf("magnet     %s\nfiles\n", t.Magnet())
	for _, file := range in.Files {
		if !file.Pad {
			fmt.Printf("  %9s  %s\n", human(float64(file.Length)), file.Path)
		}
	}
	return nil
}
