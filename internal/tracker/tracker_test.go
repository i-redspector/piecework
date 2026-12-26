package tracker

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/i-redspector/piecework/internal/simnet"
)

var request = Request{InfoHash: [20]byte([]byte("hash +&%/\x00\xff901234567")), PeerID: [20]byte([]byte("-PW0010-123456789012")),
	Port: 6881, Uploaded: 1, Downloaded: 2, Left: 3, Event: Started, Key: 0xabcdef, NumWant: 50}

func TestHTTP(t *testing.T) {
	answer := ""
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		for k, want := range map[string]string{"info_hash": string(request.InfoHash[:]), "peer_id": string(request.PeerID[:]),
			"port": "6881", "uploaded": "1", "downloaded": "2", "left": "3", "compact": "1", "event": "started",
			"numwant": "50", "key": "00abcdef", "pass": "x"} {
			if got := q.Get(k); got != want {
				t.Errorf("%s is %q, want %q", k, got, want)
			}
		}
		if strings.Contains(r.URL.RawQuery, "+") {
			t.Error("plus sign in", r.URL.RawQuery)
		}
		io.WriteString(w, answer)
	}))
	defer s.Close()
	for _, tt := range []struct{ answer, want string }{
		{"d8:intervali1800e5:peers12:\x01\x02\x03\x04\x1a\xe1\x05\x06\x07\x08\x00\x50e", "30m0s [1.2.3.4:6881 5.6.7.8:80]"},
		{"d8:intervali5e5:peersld2:ip7:1.2.3.44:porti7eed2:ip3:::14:porti8eed2:ip1:xeee", "5s [1.2.3.4:7 [::1]:8]"},
		{"d8:intervali99999999999999e5:peers0:6:peers618:" + strings.Repeat("\x20", 17) + "\x01e", "291h16m16s [[2020:2020:2020:2020:2020:2020:2020:2020]:8193]"},
		{"de", "0s []"},
		{"d14:failure reason4:nopee", `tracker says "nope"`},
		{"<html>", "no answer from a tracker, status 200 OK"},
		{"d5:peers" + fmt.Sprint(maxResponse) + ":" + strings.Repeat("x", maxResponse) + "e", "answer is too long"},
	} {
		answer = tt.answer
		r, err := new(Client).Announce(t.Context(), s.URL+"/announce?pass=x", request)
		got := fmt.Sprint(err)
		if err == nil {
			got = fmt.Sprint(r.Interval, " ", r.Peers)
			if !r.Origin.IsLoopback() {
				t.Error("origin is", r.Origin)
			}
		}
		if got != tt.want {
			t.Errorf("%.100q: got %s, want %s", tt.answer, got, tt.want)
		}
	}
}

// A torrent must not be able to make requests to other services on this machine.
func TestLocalServices(t *testing.T) {
	hits := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/announce") && r.URL.Query().Get("to") != "" {
			http.Redirect(w, r, r.URL.Query().Get("to"), http.StatusFound)
			return
		}
		hits++
		io.WriteString(w, "de")
	}))
	defer s.Close()
	for _, u := range []string{"/", "/admin?reboot=1", "/x/announce", "/announce?to=/admin", "/announce?to=file:///etc/passwd"} {
		if _, err := new(Client).Announce(t.Context(), s.URL+u, request); err == nil || hits > 0 {
			t.Errorf("%s was fetched, error %v", u, err)
		}
	}
	if _, err := new(Client).Announce(t.Context(), s.URL+"/announce?to=/announce.php", request); err != nil || hits != 1 {
		t.Error("local tracker:", err)
	}
	v := &visit{path: "/announce"}
	for _, tt := range []struct {
		addr string
		ok   bool
	}{{"192.168.1.1:80", true}, {"8.8.8.8:80", true}, {"[::1]:80", false}, {"10.0.0.1:80", false}, {"[::ffff:127.0.0.1]:80", false}, {"9.9.9.9:80", true}} {
		if err := v.check(tt.addr); (err == nil) != tt.ok {
			t.Errorf("%s: %v", tt.addr, err)
		}
	}
	for _, u := range []string{"ftp://x/", "x", "http://%zz", "udp://x", "udp://127.0.0.1:99999"} {
		if _, err := new(Client).Announce(t.Context(), u, request); err == nil {
			t.Error("no error for", u)
		}
	}
}

// udpServer answers like a tracker. It ignores the first packets.
func udpServer(t *testing.T, pc net.PacketConn, lost int, answer func(req []byte) []byte) {
	be := binary.BigEndian
	b := make([]byte, 2000)
	for {
		n, from, err := pc.ReadFrom(b)
		if err != nil {
			return
		}
		if lost--; lost >= 0 {
			continue
		}
		req := b[:n]
		pc.WriteTo([]byte("junk"), from)
		pc.WriteTo([]byte("\x00\x00\x00\x01wrong transaction ID"), from)
		if n == 16 && be.Uint64(req) == udpMagic && be.Uint32(req[8:]) == udpConnect {
			pc.WriteTo(append(append([]byte{0, 0, 0, 0}, req[12:16]...), "connect!"...), from)
			continue
		}
		if string(req[:8]) != "connect!" || be.Uint32(req[8:]) != udpAnnounce {
			t.Errorf("got %x", req)
			continue
		}
		pc.WriteTo(answer(req), from)
	}
}

func TestUDP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := simnet.New()
		link := simnet.Link{Delay: 10 * time.Millisecond}
		server, client := n.Host("10.0.0.1", link), n.Host("10.0.0.2", link)
		c := &Client{ListenPacket: func() (net.PacketConn, error) { return client.ListenPacket(0) }}
		run := func(lost int, answer func(req []byte) []byte) (*Response, error) {
			pc, err := server.ListenPacket(80)
			if err != nil {
				t.Fatal(err)
			}
			go udpServer(t, pc, lost, answer)
			defer time.Sleep(time.Second)
			defer pc.Close()
			return c.Announce(t.Context(), "udp://10.0.0.1:80/announce", request)
		}
		ok := func(req []byte) []byte {
			want := "hash +&%/\x00\xff901234567-PW0010-123456789012" + "\x00\x00\x00\x00\x00\x00\x00\x02" +
				"\x00\x00\x00\x00\x00\x00\x00\x03" + "\x00\x00\x00\x00\x00\x00\x00\x01" + "\x00\x00\x00\x02" +
				"\x00\x00\x00\x00" + "\x00\xab\xcd\xef" + "\x00\x00\x00\x32" + "\x1a\xe1"
			if string(req[16:]) != want {
				t.Errorf("got  %x\nwant %x", req[16:], want)
			}
			return append(append([]byte{0, 0, 0, 1}, req[12:16]...), "\x00\x00\x07\x08\x00\x00\x00\x01\x00\x00\x00\x02\x01\x02\x03\x04\x1a\xe1xx"...)
		}
		begin := time.Now()
		r, err := run(1, ok)
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprint(r.Interval, r.Peers, r.Origin); got != "30m0s [1.2.3.4:6881] 10.0.0.1" {
			t.Error("got", got)
		}
		if d := time.Since(begin); d < 15*time.Second || d > 20*time.Second {
			t.Error("with one lost packet, it took", d)
		}
		if _, err := run(0, func(req []byte) []byte {
			return append(append([]byte{0, 0, 0, 3}, req[12:16]...), "go away"...)
		}); err == nil || !strings.Contains(err.Error(), "go away") {
			t.Error("got", err)
		}
		begin = time.Now()
		if _, err := run(100, ok); err != context.DeadlineExceeded || time.Since(begin) > timeout+time.Second {
			t.Error("without an answer:", err, time.Since(begin))
		}
	})
	if a, err := resolve(t.Context(), "localhost:5"); err != nil || a.Port() != 5 || !a.Addr().IsLoopback() {
		t.Error("localhost is", a, err)
	}
}
