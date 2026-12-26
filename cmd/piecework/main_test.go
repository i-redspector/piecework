package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The test binary is the program itself if this variable is set.
func TestMain(m *testing.M) {
	if os.Getenv("RUN_PIECEWORK") != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

func program(t *testing.T, args ...string) (*exec.Cmd, *bytes.Buffer) {
	c := exec.CommandContext(t.Context(), os.Args[0], args...)
	c.Env = append(os.Environ(), "RUN_PIECEWORK=1")
	var out bytes.Buffer
	c.Stdout, c.Stderr = &out, &out
	return c, &out
}

func run(t *testing.T, args ...string) string {
	t.Helper()
	c, out := program(t, args...)
	if err := c.Run(); err != nil {
		t.Fatalf("%s: %v\n%s", args[0], err, out)
	}
	return out.String()
}

func TestProgram(t *testing.T) {
	dir := t.TempDir()
	in := func(name string) string { return filepath.Join(dir, name) }
	data := bytes.Repeat([]byte("0123456789"), 100000)
	os.MkdirAll(in("from/stuff"), 0o755)
	os.WriteFile(in("from/stuff/a"), data, 0o644)
	os.WriteFile(in("from/stuff/b"), nil, 0o644)

	out := run(t, "create", "-o", in("x.torrent"), "-tracker", "http://127.0.0.1:1/announce", in("from/stuff"))
	i := strings.Index(out, "magnet:")
	if i < 0 {
		t.Fatal(out)
	}
	magnet := strings.TrimSpace(out[i:])
	if out := run(t, "show", in("x.torrent")); !strings.Contains(out, magnet) || !strings.Contains(out, "1.0 MB") {
		t.Error(out)
	}
	if c, out := program(t, "create", "-o", in("x.torrent"), in("from/stuff")); c.Run() == nil {
		t.Error("the torrent file was replaced", out)
	}

	const port = "28461"
	seed, log := program(t, "seed", "-no-dht", "-port", port, "-state", in("state1"), in("x.torrent"), in("from"))
	if err := seed.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	for name, source := range map[string]string{"file": in("x.torrent"), "magnet": magnet} {
		run(t, "get", "-no-dht", "-state", in("state2"+name), "-dir", in(name), "-peer", "127.0.0.1:"+port, source)
		if got, err := os.ReadFile(in(name + "/stuff/a")); err != nil || !bytes.Equal(got, data) {
			t.Error(name, len(got), err)
		}
		if st, err := os.Stat(in(name + "/stuff/b")); err != nil || st.Size() != 0 {
			t.Error(name, st, err)
		}
	}
	seed.Process.Kill()
	seed.Wait()
	if t.Failed() {
		t.Log(log)
	}

	os.WriteFile(in("from/stuff/a"), data[1:], 0o644)
	if c, out := program(t, "seed", "-no-dht", "-state", in("state1"), in("x.torrent"), in("from")); c.Run() == nil {
		t.Error("shares a file that was changed", out)
	}
}

func TestSize(t *testing.T) {
	for in, want := range map[string]size{"5": 5, "500K": 500e3, "1.5m": 1.5e6, "2G": 2e9} {
		var s size
		if err := s.Set(in); err != nil || s != want {
			t.Error(in, s, err)
		}
	}
	for _, in := range []string{"", "x", "-1", "1KK", "NaN", "Inf", "1e300"} {
		var s size
		if s.Set(in) == nil {
			t.Error(in, s)
		}
	}
}
