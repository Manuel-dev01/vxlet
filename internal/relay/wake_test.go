package relay

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
)

// The target learns the client and the port, and then gets the client's bytes as they are.
func TestAnnounce(t *testing.T) {
	noLeaks(t)
	one, other := listen(t), listen(t)
	r := &Relay{Announce: true, Target: target(t, func(c *net.TCPConn) {
		in := bufio.NewReader(c)
		from, to, err := ReadHeader(in)
		if err != nil {
			t.Error(err)
			return
		}
		fmt.Fprintf(c, "%s %d\n", from, to.Port())
		io.Copy(c, in)
	})}
	startOn(t, r, Join(one, other))
	for _, ln := range []net.Listener{one, other} {
		c := dial(t, ln.Addr().String())
		want := fmt.Sprintf("%s %d\n", c.LocalAddr(), ln.Addr().(*net.TCPAddr).Port)
		if err := roundTripWant(c, "hello", want+"hello"); err != nil {
			t.Error(err)
		}
		c.Close()
	}
}

func roundTripWant(c net.Conn, text, want string) error {
	if _, err := io.WriteString(c, text); err != nil {
		return err
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(c, got); err != nil || string(got) != want {
		return fmt.Errorf("got %q, %v; want %q", got, err, want)
	}
	return nil
}

// One limit holds for all the ports together.
func TestJoinedLimit(t *testing.T) {
	noLeaks(t)
	one, other := listen(t), listen(t)
	startOn(t, &Relay{Target: target(t, echo), MaxConns: 1}, Join(one, other))
	first := dial(t, one.Addr().String())
	if err := roundTrip(first, "hello"); err != nil {
		t.Fatal(err)
	}
	second := dial(t, other.Addr().String())
	if _, err := io.ReadAll(second); err == nil && roundTrip(second, "hello") == nil {
		t.Error("a connection over the limit was served")
	}
}

func TestReadHeader(t *testing.T) {
	for _, c := range []struct {
		text string
		port uint16
	}{
		{"PROXY TCP4 10.64.0.7 10.64.255.250 40000 20017\r\nGET /", 20017},
		{"PROXY TCP4 10.64.0.7 10.64.255.250 40000 20017\n", 0},
		{"PROXY TCP4 10.64.0.7 10.64.255.250 40000\r\n", 0},
		{"PROXY TCP4 ten 10.64.255.250 40000 20017\r\n", 0},
		{"PROXY UNKNOWN\r\n", 0},
		{"GET / HTTP/1.1\r\n", 0},
		{strings.Repeat("x", 500), 0},
		{"PROXY", 0},
	} {
		in := bufio.NewReader(strings.NewReader(c.text))
		from, to, err := ReadHeader(in)
		if to.Port() != c.port || (err == nil) != (c.port != 0) {
			t.Errorf("%q gives %s, %v", c.text, to, err)
		}
		if err == nil {
			if from != netip.MustParseAddrPort("10.64.0.7:40000") {
				t.Errorf("from %s", from)
			}
			if rest, _ := io.ReadAll(in); string(rest) != "GET /" {
				t.Errorf("%q is left", rest)
			}
		}
	}
}

func TestParsePortRange(t *testing.T) {
	for text, want := range map[string]PortRange{
		"": {}, "20000-20511": {20000, 20511}, "20000": {}, "20001-20000": {}, "0-5": {}, "1-70000": {}, "a-b": {}, "20000-20511-3": {},
	} {
		got, err := ParsePortRange(text)
		if got != want || (err == nil) != (text == "" || want != PortRange{}) {
			t.Errorf("%q gives %v, %v", text, got, err)
		}
	}
	r := PortRange{20000, 20001}
	if r.Has(19999) || !r.Has(20000) || !r.Has(20001) || r.Has(20002) || (PortRange{}).Has(0) {
		t.Error("the ends of a range are wrong")
	}
}
